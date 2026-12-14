//! 心拍数の受信と OSC 送信を行う非同期タスク。

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use tokio::{runtime::Handle, task::JoinHandle, time::MissedTickBehavior};
use tokio_util::sync::CancellationToken;

use crate::{
    config::OscConfig,
    hrmonitor::{self, Sample, StateHandle},
    osc::OscSender,
    source::{Connector, Error, HeartRateSource},
};

/// 途中で起動した VRChat やアバター変更にも反映されるよう定期的に再送する。
const RESEND_INTERVAL: Duration = Duration::from_secs(1);
/// この時間受信がなければ心拍計が未接続とみなす。
const STALE_AFTER: Duration = Duration::from_secs(30);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, PartialEq)]
pub enum State {
    Connecting,
    Connected,
    Retrying(String),
    Failed(String),
}

#[derive(Clone, Debug)]
pub struct Status {
    pub state: State,
    pub bpm: Option<u16>,
    pub osc_error: Option<String>,
    /// HRMonitor へ送信していなければ `None`。
    pub hrmonitor: Option<hrmonitor::State>,
}

pub struct Worker {
    stop: CancellationToken,
    status: Arc<Mutex<Status>>,
    osc: Arc<Mutex<OscConfig>>,
    hrmonitor: Option<StateHandle>,
    task: JoinHandle<()>,
}

impl Worker {
    /// `hrmonitor` を渡すと、受信した心拍数をそのつど HRMonitor にも送る。
    pub fn start(
        runtime: &Handle,
        connect: Connector,
        osc: OscConfig,
        hrmonitor: Option<hrmonitor::Sender>,
        notify: impl Fn() + Send + Sync + 'static,
    ) -> Result<Self, String> {
        let sender = OscSender::new().map_err(|e| format!("UDP ソケットを開けません: {e}"))?;
        let stop = CancellationToken::new();
        let status = Arc::new(Mutex::new(Status {
            state: State::Connecting,
            bpm: None,
            osc_error: None,
            hrmonitor: None,
        }));
        let hrmonitor_state = hrmonitor.as_ref().map(hrmonitor::Sender::state_handle);
        let osc = Arc::new(Mutex::new(osc));
        let runner = Runner {
            connect,
            sender,
            stop: stop.clone(),
            status: status.clone(),
            osc: osc.clone(),
            hrmonitor,
            notify,
        };
        Ok(Self {
            stop,
            status,
            osc,
            hrmonitor: hrmonitor_state,
            task: runtime.spawn(runner.run()),
        })
    }

    pub fn status(&self) -> Status {
        let mut status = lock(&self.status).clone();
        status.hrmonitor = self.hrmonitor.as_ref().map(StateHandle::get);
        status
    }

    /// 接続したまま送信先を変更する。
    pub fn set_osc(&self, config: OscConfig) {
        *lock(&self.osc) = config;
    }

    /// 接続中・再接続待ちでもすぐに止まる。止まる前に心拍数なし (0) を送る。
    pub fn request_stop(&self) {
        self.stop.cancel();
    }

    #[cfg(test)]
    pub fn is_finished(&self) -> bool {
        self.task.is_finished()
    }

    /// 停止を要求し、終了を待つ。
    pub async fn stop(self) {
        self.stop.cancel();
        let _ = self.task.await;
    }
}

struct Runner<F> {
    connect: Connector,
    sender: OscSender,
    stop: CancellationToken,
    status: Arc<Mutex<Status>>,
    osc: Arc<Mutex<OscConfig>>,
    /// タスクの終了とともに drop され、送信タスクは残りを送ってから終わる。
    hrmonitor: Option<hrmonitor::Sender>,
    notify: F,
}

impl<F: Fn()> Runner<F> {
    async fn run(self) {
        let mut backoff = Duration::from_secs(1);
        while !self.stop.is_cancelled() {
            self.set_state(State::Connecting);
            let mut received = false;
            let result = self.session(&mut received).await;
            // 正常終了・切断のどちらでも、アバター側を心拍数なしに戻す。
            // 未受信なら戻す必要がなく、停止後に始まった別ワーカーの値も上書きしない。
            if received {
                self.publish(None);
            }
            match result {
                Ok(()) => break,
                Err(Error::Fatal(reason)) => {
                    self.set_state(State::Failed(reason));
                    return;
                }
                Err(Error::Retry(reason)) => {
                    if received {
                        backoff = Duration::from_secs(1);
                    }
                    self.set_state(State::Retrying(format!(
                        "{reason}（{}秒後に再接続）",
                        backoff.as_secs()
                    )));
                    tokio::select! {
                        () = tokio::time::sleep(backoff) => {}
                        () = self.stop.cancelled() => break,
                    }
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }

    /// 停止を要求されたら `Ok`。
    async fn session(&self, received: &mut bool) -> Result<(), Error> {
        let mut source = tokio::select! {
            source = (self.connect)() => source?,
            () = self.stop.cancelled() => return Ok(()),
        };
        self.set_state(State::Connected);
        let result = self.receive(source.as_mut(), received).await;
        source.close().await;
        result
    }

    async fn receive(
        &self,
        source: &mut dyn HeartRateSource,
        received: &mut bool,
    ) -> Result<(), Error> {
        let mut latest: Option<(u16, Instant)> = None;
        let mut resend = tokio::time::interval(RESEND_INTERVAL);
        resend.set_missed_tick_behavior(MissedTickBehavior::Delay);
        resend.reset();
        loop {
            tokio::select! {
                () = self.stop.cancelled() => return Ok(()),
                bpm = source.next() => {
                    let bpm = bpm?;
                    *received = true;
                    latest = Some((bpm, Instant::now()));
                    // 再送分ではなく、受信した値だけを受信時刻付きで送る。
                    if let Some(sender) = &self.hrmonitor {
                        sender.send(Sample::now(bpm));
                    }
                    self.publish(Some(bpm));
                    resend.reset();
                }
                _ = resend.tick() => {
                    latest = latest.filter(|(_, at)| at.elapsed() < STALE_AFTER);
                    self.publish(latest.map(|(bpm, _)| bpm));
                }
            }
        }
    }

    fn publish(&self, bpm: Option<u16>) {
        let config = lock(&self.osc).clone();
        let error = self.sender.send(&config, bpm).err();
        let mut status = lock(&self.status);
        status.bpm = bpm;
        status.osc_error = error;
        drop(status);
        (self.notify)();
    }

    fn set_state(&self, state: State) {
        lock(&self.status).state = state;
        (self.notify)();
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pulsoid;
    use futures_util::future::BoxFuture;
    use rosc::{OscPacket, OscType};
    use std::{
        net::{TcpListener, UdpSocket},
        thread,
    };
    use tokio::runtime::Runtime;
    use tokio_tungstenite::tungstenite::{self, Message};

    fn wait_until(mut f: impl FnMut() -> bool) {
        let end = Instant::now() + Duration::from_secs(8);
        while !f() {
            assert!(Instant::now() < end, "timed out");
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn expect(socket: &UdpSocket, want: OscType) {
        let mut buf = [0; 1024];
        wait_until(|| {
            let Ok(n) = socket.recv(&mut buf) else {
                return false;
            };
            matches!(rosc::decoder::decode_udp(&buf[..n]).unwrap().1,
                OscPacket::Message(m) if m.args[0] == want)
        });
    }

    /// 受信→複数ポート送信→切断→再接続→送信先変更→停止を通しで確認する。
    #[test]
    fn end_to_end() {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("ws://{}/", server.local_addr().unwrap());
        thread::spawn(move || {
            for bpm in [85, 90] {
                let mut ws = tungstenite::accept(server.accept().unwrap().0).unwrap();
                // 読み取りタイムアウトを跨いでも受信できること。
                thread::sleep(Duration::from_millis(500));
                let text = format!(r#"{{"type":"heart_rate","heartRate":{{"bpm":{bpm}}}}}"#);
                ws.send(Message::text(text)).unwrap();
                if bpm == 90 {
                    while ws.read().is_ok() {}
                }
            }
        });

        let sockets = [(); 3].map(|()| {
            let s = UdpSocket::bind("127.0.0.1:0").unwrap();
            s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            s
        });
        let ports: Vec<u16> = sockets
            .iter()
            .map(|s| s.local_addr().unwrap().port())
            .collect();
        let mut osc = OscConfig {
            ports: ports[..2].to_vec(),
            ..Default::default()
        };
        let connect: Connector = Box::new(move || {
            let url = url.clone();
            Box::pin(async move {
                let client = pulsoid::Client::connect(&url, "t").await?;
                Ok(Box::new(client) as Box<dyn HeartRateSource>)
            })
        });
        let rt = Runtime::new().unwrap();
        let worker = Worker::start(rt.handle(), connect, osc.clone(), None, || {}).unwrap();

        for s in &sockets[..2] {
            expect(s, OscType::Int(85));
            expect(s, OscType::Int(0));
            expect(s, OscType::Int(90));
        }
        wait_until(|| worker.status().bpm == Some(90));
        assert_eq!(worker.status().state, State::Connected);

        osc.ports.push(ports[2]);
        worker.set_osc(osc);
        expect(&sockets[2], OscType::Int(90));

        worker.request_stop();
        expect(&sockets[2], OscType::Int(0));
        wait_until(|| worker.is_finished());
    }

    /// 決まった値を順に返し、その後は何も返さない取得元。
    struct Fake(Vec<u16>);

    impl HeartRateSource for Fake {
        fn next(&mut self) -> BoxFuture<'_, Result<u16, Error>> {
            Box::pin(async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                if self.0.is_empty() {
                    std::future::pending().await
                } else {
                    Ok(self.0.remove(0))
                }
            })
        }

        fn close(self: Box<Self>) -> BoxFuture<'static, ()> {
            Box::pin(async {})
        }
    }

    fn fake(values: Vec<u16>) -> Connector {
        Box::new(move || {
            let values = values.clone();
            Box::pin(async move { Ok(Box::new(Fake(values)) as Box<dyn HeartRateSource>) })
        })
    }

    /// 受信した値だけを受信時刻付きで 1 件ずつ送り、定期的な OSC 再送分は送らない。
    #[test]
    fn sends_received_values_to_hrmonitor() {
        let (host, rx) = hrmonitor::tests::json_server(vec![200, 200]);
        let rt = Runtime::new().unwrap();
        let sender = hrmonitor::Sender::start(rt.handle(), &host, "hrm_t", || {});
        let worker = Worker::start(
            rt.handle(),
            fake(vec![70, 75]),
            OscConfig::default(),
            Some(sender),
            || {},
        )
        .unwrap();
        for want in [70, 75] {
            let body = rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let samples = body["samples"].as_array().unwrap();
            assert_eq!(samples.len(), 1);
            assert_eq!(samples[0]["bpm"], want);
            assert!(samples[0]["recorded_at"].as_u64().unwrap() > 1_700_000_000);
        }
        wait_until(|| worker.status().hrmonitor == Some(hrmonitor::State::Ok));
        // OSC の再送 (1 秒ごと) が HRMonitor に送られないこと。
        assert!(rx.recv_timeout(Duration::from_millis(1500)).is_err());
        worker.request_stop();
        wait_until(|| worker.is_finished());
    }

    /// 接続中 (応答待ち) でも停止要求ですぐに止まる。
    #[test]
    fn stops_immediately_while_connecting() {
        let connect: Connector = Box::new(|| Box::pin(std::future::pending()));
        let rt = Runtime::new().unwrap();
        let worker =
            Worker::start(rt.handle(), connect, OscConfig::default(), None, || {}).unwrap();
        thread::sleep(Duration::from_millis(100));
        assert_eq!(worker.status().state, State::Connecting);
        let start = Instant::now();
        rt.block_on(worker.stop());
        assert!(start.elapsed() < Duration::from_millis(500));
    }
}
