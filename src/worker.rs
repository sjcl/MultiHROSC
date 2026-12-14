//! 心拍数の受信と OSC 送信を行うバックグラウンドスレッド。

use std::{
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use crate::{
    config::OscConfig,
    osc::OscSender,
    source::{Connector, Error},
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
}

pub struct Worker {
    stop: Arc<AtomicBool>,
    status: Arc<Mutex<Status>>,
    osc: Arc<Mutex<OscConfig>>,
    thread: JoinHandle<()>,
}

impl Worker {
    pub fn start(
        connect: Connector,
        osc: OscConfig,
        notify: impl Fn() + Send + 'static,
    ) -> Result<Self, String> {
        let sender = OscSender::new().map_err(|e| format!("UDP ソケットを開けません: {e}"))?;
        let stop = Arc::new(AtomicBool::new(false));
        let status = Arc::new(Mutex::new(Status {
            state: State::Connecting,
            bpm: None,
            osc_error: None,
        }));
        let osc = Arc::new(Mutex::new(osc));
        let runner = Runner {
            connect,
            sender,
            stop: stop.clone(),
            status: status.clone(),
            osc: osc.clone(),
            notify,
        };
        Ok(Self {
            stop,
            status,
            osc,
            thread: thread::spawn(move || runner.run()),
        })
    }

    pub fn status(&self) -> Status {
        lock(&self.status).clone()
    }

    /// 接続したまま送信先を変更する。
    pub fn set_osc(&self, config: OscConfig) {
        *lock(&self.osc) = config;
    }

    pub fn request_stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }

    pub fn is_finished(&self) -> bool {
        self.thread.is_finished()
    }
}

struct Runner<F> {
    connect: Connector,
    sender: OscSender,
    stop: Arc<AtomicBool>,
    status: Arc<Mutex<Status>>,
    osc: Arc<Mutex<OscConfig>>,
    notify: F,
}

impl<F: Fn()> Runner<F> {
    fn run(&self) {
        let mut backoff = Duration::from_secs(1);
        while !self.stopped() {
            self.set_state(State::Connecting);
            let mut received = false;
            let result = self.session(&mut received);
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
                    self.wait(backoff);
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }

    fn session(&self, received: &mut bool) -> Result<(), Error> {
        let mut source = (self.connect)()?;
        self.set_state(State::Connected);

        let mut latest: Option<(u16, Instant)> = None;
        let mut last_sent = Instant::now();
        while !self.stopped() {
            let new = source.poll()?;
            if let Some(bpm) = new {
                *received = true;
                latest = Some((bpm, Instant::now()));
            }
            if new.is_some() || last_sent.elapsed() >= RESEND_INTERVAL {
                latest = latest.filter(|(_, at)| at.elapsed() < STALE_AFTER);
                self.publish(latest.map(|(bpm, _)| bpm));
                last_sent = Instant::now();
            }
        }
        Ok(())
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

    fn stopped(&self) -> bool {
        self.stop.load(Ordering::Relaxed)
    }

    fn wait(&self, duration: Duration) {
        let until = Instant::now() + duration;
        while !self.stopped() && Instant::now() < until {
            thread::sleep(Duration::from_millis(100));
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{pulsoid, source::HeartRateSource};
    use rosc::{OscPacket, OscType};
    use std::net::{TcpListener, UdpSocket};
    use tungstenite::Message;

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
            Ok(Box::new(pulsoid::Client::connect(&url, "t")?) as Box<dyn HeartRateSource>)
        });
        let worker = Worker::start(connect, osc.clone(), || {}).unwrap();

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
}
