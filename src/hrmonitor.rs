//! HRMonitor の ingest API (`POST /api/ingest/heart-rates`) への心拍数の送信。
//!
//! 受信した値は 1 件ずつ、受信時刻を付けてすぐに送る。送信は専用タスクで行い、
//! 心拍数の受信と OSC 送信を待たせない。送信に失敗した値は保持して再送するので、
//! 一時的な障害のあとも受信時刻どおりに履歴が埋まる (サーバー側で冪等)。

use std::{
    collections::VecDeque,
    error::Error as _,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde::Serialize;
use tokio::{
    runtime::Handle,
    sync::mpsc::{self, UnboundedReceiver, UnboundedSender, error::TryRecvError},
    task::JoinHandle,
};

pub const DEFAULT_HOST: &str = "hr.sjcl.me";
const PATH: &str = "/api/ingest/heart-rates";
const USER_AGENT: &str = concat!("MultiHROSC/", env!("CARGO_PKG_VERSION"));

/// サーバーが 1 リクエストで受け付ける件数の上限。
const MAX_BATCH: usize = 60;
/// サーバーが受け付ける範囲。範囲外が 1 件でもあるとバッチ全体が拒否されるため、送る前に除く。
const BPM_RANGE: std::ops::RangeInclusive<u16> = 20..=250;
/// サーバーは 24 時間より古いサンプルを拒否する。余裕を持たせて手前で捨てる。
const MAX_AGE_SECS: u64 = 24 * 60 * 60 - 60;
/// 長時間送れないときに保持する上限 (約 3 時間分)。超えたら古いものから捨てる。
const MAX_PENDING: usize = 10_800;
const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct Sample {
    pub bpm: u16,
    /// Unix 秒。
    pub recorded_at: u64,
}

impl Sample {
    pub fn now(bpm: u16) -> Self {
        Self {
            bpm,
            recorded_at: unix_now(),
        }
    }
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

#[derive(Clone, Debug, Default, PartialEq)]
pub enum State {
    /// まだ 1 件も送っていない。
    #[default]
    Idle,
    Ok,
    /// 再送待ち。
    Retrying(String),
    /// トークン不正など、再試行しても直らないもの。送信を止めている。
    Failed(String),
}

#[derive(Clone)]
pub struct StateHandle(Arc<Mutex<State>>);

impl StateHandle {
    pub fn get(&self) -> State {
        lock(&self.0).clone()
    }
}

/// `host` から送信先 URL を作る。スキーム省略時は https。
pub fn url(host: &str) -> String {
    let host = host.trim().trim_end_matches('/');
    let host = if host.is_empty() { DEFAULT_HOST } else { host };
    if host.contains("://") {
        format!("{host}{PATH}")
    } else {
        format!("https://{host}{PATH}")
    }
}

/// 送信タスクへの入口。drop すると、残りを送り切るか諦めた時点でタスクが終了する。
pub struct Sender {
    tx: UnboundedSender<Sample>,
    state: Arc<Mutex<State>>,
    /// アプリの終了時は送信を待たないので、テストでのみ使う。
    #[cfg_attr(not(test), expect(dead_code))]
    task: JoinHandle<()>,
}

impl Sender {
    pub fn start(
        runtime: &Handle,
        host: &str,
        token: &str,
        notify: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        let state = Arc::new(Mutex::new(State::Idle));
        let runner = Runner {
            client: client(),
            url: url(host),
            auth: format!("Bearer {}", token.trim()),
            rx,
            pending: VecDeque::new(),
            state: state.clone(),
            notify,
        };
        Self {
            tx,
            state,
            task: runtime.spawn(runner.run()),
        }
    }

    pub fn send(&self, sample: Sample) {
        // 送信を止めた後はタスクが終了しているので、捨てるだけになる。
        let _ = self.tx.send(sample);
    }

    /// 送信タスクの状態を、`Sender` を手放した後も読めるようにする。
    pub fn state_handle(&self) -> StateHandle {
        StateHandle(self.state.clone())
    }

    #[cfg(test)]
    pub async fn finish(self) {
        drop(self.tx);
        self.task.await.unwrap();
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(TIMEOUT)
        .user_agent(USER_AGENT)
        .build()
        // TLS バックエンドの初期化に失敗したときだけ。送信時のエラーとして表示する。
        .unwrap_or_default()
}

enum Error {
    Fatal(String),
    /// このバッチは受け付けられない。捨てて次へ進む。
    Rejected(String),
    Retry(String),
}

struct Runner<F> {
    client: reqwest::Client,
    url: String,
    auth: String,
    rx: UnboundedReceiver<Sample>,
    pending: VecDeque<Sample>,
    state: Arc<Mutex<State>>,
    notify: F,
}

impl<F: Fn()> Runner<F> {
    async fn run(mut self) {
        let mut backoff = Duration::from_secs(1);
        // 送信元が終了したら、残りを 1 回だけ送って終わる。
        let mut closing = false;
        loop {
            if self.pending.is_empty() {
                if closing {
                    return;
                }
                match self.rx.recv().await {
                    Some(sample) => self.push(sample),
                    None => return,
                }
            }
            closing |= self.drain();
            self.prune();
            if self.pending.is_empty() {
                continue;
            }

            let n = self.pending.len().min(MAX_BATCH);
            let batch: Vec<Sample> = self.pending.iter().take(n).copied().collect();
            match self.post(&batch).await {
                Ok(()) => {
                    self.pending.drain(..n);
                    backoff = Duration::from_secs(1);
                    self.set_state(State::Ok);
                }
                Err(Error::Rejected(reason)) => {
                    self.pending.drain(..n);
                    self.set_state(State::Retrying(reason));
                }
                Err(Error::Fatal(reason)) => {
                    self.set_state(State::Failed(reason));
                    return;
                }
                Err(Error::Retry(reason)) => {
                    if closing {
                        self.set_state(State::Retrying(reason));
                        return;
                    }
                    self.set_state(State::Retrying(format!(
                        "{reason}（{}秒後に再送）",
                        backoff.as_secs()
                    )));
                    closing = self.wait(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }

    fn push(&mut self, sample: Sample) {
        if BPM_RANGE.contains(&sample.bpm) {
            self.pending.push_back(sample);
        }
        while self.pending.len() > MAX_PENDING {
            self.pending.pop_front();
        }
    }

    /// 届いている分をすべて取り込む。送信元が終了していれば true。
    fn drain(&mut self) -> bool {
        loop {
            match self.rx.try_recv() {
                Ok(sample) => self.push(sample),
                Err(TryRecvError::Empty) => return false,
                Err(TryRecvError::Disconnected) => return true,
            }
        }
    }

    /// 待つ間に届いた分も取り込む。送信元が終了していれば true。
    async fn wait(&mut self, duration: Duration) -> bool {
        let until = tokio::time::sleep(duration);
        tokio::pin!(until);
        loop {
            tokio::select! {
                () = &mut until => return false,
                sample = self.rx.recv() => match sample {
                    Some(sample) => self.push(sample),
                    None => return true,
                },
            }
        }
    }

    fn prune(&mut self) {
        let oldest = unix_now().saturating_sub(MAX_AGE_SECS);
        self.pending.retain(|s| s.recorded_at >= oldest);
    }

    async fn post(&self, samples: &[Sample]) -> Result<(), Error> {
        #[derive(Serialize)]
        struct Body<'a> {
            samples: &'a [Sample],
        }
        let response = self
            .client
            .post(&self.url)
            .header(reqwest::header::AUTHORIZATION, &self.auth)
            .json(&Body { samples })
            .send()
            .await
            .map_err(|e| {
                if e.is_builder() {
                    Error::Fatal(format!("送信先のホストが不正です: {}", describe(&e)))
                } else {
                    Error::Retry(format!("送信できません: {}", describe(&e)))
                }
            })?;
        match response.status().as_u16() {
            200..=299 => Ok(()),
            401 => Err(Error::Fatal(
                "HRMonitor のトークンが無効・失効・期限切れです (401)".into(),
            )),
            404 => Err(Error::Fatal(
                "送信先が見つかりません。ホストを確認してください (404)".into(),
            )),
            status @ (400 | 413 | 422) => Err(Error::Rejected(format!(
                "サーバーが心拍データを受け付けませんでした ({status})"
            ))),
            status => Err(Error::Retry(format!("サーバーエラー ({status})"))),
        }
    }

    fn set_state(&self, state: State) {
        let mut current = lock(&self.state);
        if *current != state {
            *current = state;
            drop(current);
            (self.notify)();
        }
    }
}

/// reqwest のエラーは外側の説明が短いので、原因までつなげて表示する。
fn describe(e: &reqwest::Error) -> String {
    let mut text = e.to_string();
    let mut source = e.source();
    while let Some(s) = source {
        text.push_str(&format!(": {s}"));
        source = s.source();
    }
    text
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
        sync::mpsc::{self, Receiver},
        thread,
    };

    #[test]
    fn builds_url_from_host() {
        let want = "https://hr.sjcl.me/api/ingest/heart-rates";
        assert_eq!(url(""), want);
        assert_eq!(url(" hr.sjcl.me/ "), want);
        assert_eq!(url(DEFAULT_HOST), want);
        assert_eq!(
            url("http://127.0.0.1:3001"),
            "http://127.0.0.1:3001/api/ingest/heart-rates"
        );
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Runtime::new().unwrap()
    }

    struct Request {
        line: String,
        headers: String,
        body: serde_json::Value,
    }

    /// `statuses` の順に応答し、受け取ったリクエストの本文を送るサーバー。
    pub fn json_server(statuses: Vec<u16>) -> (String, Receiver<serde_json::Value>) {
        let (host, rx) = server(statuses);
        let (tx, json) = mpsc::channel();
        thread::spawn(move || {
            while let Ok(r) = rx.recv() {
                if tx.send(r.body).is_err() {
                    break;
                }
            }
        });
        (host, json)
    }

    /// `statuses` の順に応答し、受け取ったリクエストを送るサーバー。
    fn server(statuses: Vec<u16>) -> (String, Receiver<Request>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let host = format!("http://{}", listener.local_addr().unwrap());
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            for status in statuses {
                let (stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream);
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let mut headers = String::new();
                let mut length = 0;
                loop {
                    let mut h = String::new();
                    reader.read_line(&mut h).unwrap();
                    if h == "\r\n" {
                        break;
                    }
                    if let Some(v) = h.to_lowercase().strip_prefix("content-length:") {
                        length = v.trim().parse().unwrap();
                    }
                    headers.push_str(&h.to_lowercase());
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let mut stream = reader.into_inner();
                write!(
                    stream,
                    "HTTP/1.1 {status} X\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
                )
                .unwrap();
                tx.send(Request {
                    line,
                    headers,
                    body: serde_json::from_slice(&body).unwrap(),
                })
                .unwrap();
            }
        });
        (host, rx)
    }

    fn recv(rx: &Receiver<Request>) -> Request {
        rx.recv_timeout(Duration::from_secs(5)).unwrap()
    }

    #[test]
    fn sends_each_sample_with_timestamp_and_token() {
        let (host, rx) = server(vec![200, 200]);
        let rt = runtime();
        let sender = Sender::start(rt.handle(), &host, " hrm_token ", || {});
        let before = unix_now();
        sender.send(Sample::now(72));
        let request = recv(&rx);
        assert_eq!(request.line, "POST /api/ingest/heart-rates HTTP/1.1\r\n");
        assert!(
            request
                .headers
                .contains("authorization: bearer hrm_token\r\n"),
            "{}",
            request.headers
        );
        assert!(request.headers.contains("content-type: application/json"));
        let samples = request.body["samples"].as_array().unwrap();
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0]["bpm"], 72);
        let at = samples[0]["recorded_at"].as_u64().unwrap();
        assert!((before..=unix_now()).contains(&at));

        sender.send(Sample {
            bpm: 80,
            recorded_at: 1_800_000_000,
        });
        assert_eq!(
            recv(&rx).body,
            serde_json::json!({"samples": [{"bpm": 80, "recorded_at": 1_800_000_000u64}]})
        );
        assert_eq!(sender.state_handle().get(), State::Ok);
        rt.block_on(sender.finish());
    }

    #[test]
    fn failed_samples_are_resent_together_and_out_of_range_dropped() {
        let (host, rx) = server(vec![503, 200]);
        let rt = runtime();
        let sender = Sender::start(rt.handle(), &host, "hrm_t", || {});
        let now = unix_now();
        sender.send(Sample {
            bpm: 70,
            recorded_at: now,
        });
        assert_eq!(recv(&rx).body["samples"].as_array().unwrap().len(), 1);
        // 再送待ちの間に届いた分は、まとめて受信順に送る。
        for (bpm, at) in [(10, now + 1), (71, now + 1), (72, now + 2)] {
            sender.send(Sample {
                bpm,
                recorded_at: at,
            });
        }
        let body = recv(&rx).body;
        let bpms: Vec<u64> = body["samples"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["bpm"].as_u64().unwrap())
            .collect();
        assert_eq!(bpms, [70, 71, 72]);
        rt.block_on(sender.finish());
    }

    #[test]
    fn unauthorized_stops_sending() {
        let (host, rx) = server(vec![401]);
        let rt = runtime();
        let sender = Sender::start(rt.handle(), &host, "hrm_bad", || {});
        sender.send(Sample::now(70));
        recv(&rx);
        let end = std::time::Instant::now() + Duration::from_secs(5);
        while !matches!(sender.state_handle().get(), State::Failed(_)) {
            assert!(std::time::Instant::now() < end);
            thread::sleep(Duration::from_millis(10));
        }
        sender.send(Sample::now(71));
        rt.block_on(sender.finish());
    }
}
