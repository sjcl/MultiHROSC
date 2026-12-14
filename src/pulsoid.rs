//! Pulsoid WebSocket (v2) クライアント。

use std::time::Duration;

use futures_util::{SinkExt, StreamExt, future::BoxFuture};
use serde::Deserialize;
use tokio::{
    net::TcpStream,
    time::{Instant, sleep_until, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{
        Error as WsError, Message,
        client::IntoClientRequest,
        handshake::client::Request,
        http::{HeaderValue, Uri, header},
    },
};

use crate::source::{Error, HeartRateSource};

pub const URL: &str = "wss://dev.pulsoid.net/api/v2/data/real_time";

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
const PING_AFTER: Duration = Duration::from_secs(30);
const DEAD_AFTER: Duration = Duration::from_secs(60);

pub struct Client {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    last_received: Instant,
    pinged: bool,
}

impl Client {
    pub async fn connect(url: &str, token: &str) -> Result<Self, Error> {
        let request = request(url, token)?;
        let ws = timeout(CONNECT_TIMEOUT, async {
            let stream = connect_tcp(request.uri()).await?;
            let (ws, _) =
                tokio_tungstenite::client_async_tls_with_config(request, stream, None, None)
                    .await
                    .map_err(handshake_error)?;
            Ok::<_, Error>(ws)
        })
        .await
        .map_err(|_| Error::Retry("接続がタイムアウトしました".into()))??;
        Ok(Self {
            ws,
            last_received: Instant::now(),
            pinged: false,
        })
    }

    async fn receive(&mut self) -> Result<u16, Error> {
        let disconnected = |e: WsError| Error::Retry(format!("切断されました: {e}"));
        loop {
            // 無通信のまま切れた接続を検出する。
            let idle_until = self.last_received + if self.pinged { DEAD_AFTER } else { PING_AFTER };
            tokio::select! {
                message = self.ws.next() => {
                    let message = message
                        .ok_or_else(|| Error::Retry("サーバーが接続を閉じました".into()))?
                        .map_err(disconnected)?;
                    self.last_received = Instant::now();
                    self.pinged = false;
                    match message {
                        Message::Text(text) => {
                            if let Some(bpm) = parse(&text) {
                                return Ok(bpm);
                            }
                        }
                        Message::Close(_) => {
                            return Err(Error::Retry("サーバーが接続を閉じました".into()));
                        }
                        _ => {}
                    }
                }
                () = sleep_until(idle_until) => {
                    if self.pinged {
                        return Err(Error::Retry("サーバーからの応答がありません".into()));
                    }
                    self.pinged = true;
                    self.ws
                        .send(Message::Ping(Default::default()))
                        .await
                        .map_err(disconnected)?;
                }
            }
        }
    }
}

impl HeartRateSource for Client {
    fn next(&mut self) -> BoxFuture<'_, Result<u16, Error>> {
        Box::pin(self.receive())
    }

    fn close(mut self: Box<Self>) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            let _ = timeout(CLOSE_TIMEOUT, self.ws.close(None)).await;
        })
    }
}

/// User-Agent は付けない（tungstenite も自動では付与しない）。
fn request(url: &str, token: &str) -> Result<Request, Error> {
    let mut request = url
        .into_client_request()
        .map_err(|e| Error::Fatal(format!("URL が不正です: {e}")))?;
    let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
        .map_err(|_| Error::Fatal("トークンに使用できない文字が含まれています".into()))?;
    value.set_sensitive(true);
    request.headers_mut().insert(header::AUTHORIZATION, value);
    Ok(request)
}

async fn connect_tcp(uri: &Uri) -> Result<TcpStream, Error> {
    let host = uri
        .host()
        .ok_or_else(|| Error::Fatal("URL が不正です".into()))?;
    let default_port = if uri.scheme_str() == Some("wss") {
        443
    } else {
        80
    };
    let port = uri.port_u16().unwrap_or(default_port);
    TcpStream::connect((host, port))
        .await
        .map_err(|e| Error::Retry(format!("接続できません: {e}")))
}

fn handshake_error(e: WsError) -> Error {
    let WsError::Http(response) = &e else {
        return Error::Retry(format!("接続できません: {e}"));
    };
    match response.status().as_u16() {
        401 => Error::Fatal("トークンが無効または期限切れです (401)".into()),
        status @ (400 | 403) => Error::Fatal(format!(
            "接続を拒否されました。トークンの形式と data:heart_rate:read 権限を確認してください ({status})"
        )),
        status => Error::Retry(format!("サーバーエラー ({status})")),
    }
}

fn parse(text: &str) -> Option<u16> {
    #[derive(Deserialize)]
    struct Event {
        #[serde(rename = "heartRate")]
        heart_rate: Option<HeartRate>,
    }
    #[derive(Deserialize)]
    struct HeartRate {
        bpm: u16,
    }
    let event: Event = serde_json::from_str(text).ok()?;
    event.heart_rate.map(|h| h.bpm).filter(|&bpm| bpm > 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::TcpListener,
        thread,
    };

    fn block_on<T>(f: impl Future<Output = T>) -> T {
        tokio::runtime::Runtime::new().unwrap().block_on(f)
    }

    /// 受信したリクエストヘッダーをそのまま読み取り、`response` を返すサーバー。
    fn raw_server(response: &'static str) -> (String, thread::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "ws://{}/api/v2/data/real_time",
            listener.local_addr().unwrap()
        );
        let handle = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut head = Vec::new();
            let mut byte = [0];
            while !head.ends_with(b"\r\n\r\n") {
                s.read_exact(&mut byte).unwrap();
                head.push(byte[0]);
            }
            s.write_all(response.as_bytes()).unwrap();
            String::from_utf8(head).unwrap()
        });
        (url, handle)
    }

    #[test]
    fn raw_request_has_token_but_no_user_agent() {
        let (url, server) = raw_server("HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n");
        assert!(matches!(
            block_on(Client::connect(&url, "secret")),
            Err(Error::Fatal(_))
        ));
        let head = server.join().unwrap().to_lowercase();
        assert!(head.contains("authorization: bearer secret\r\n"), "{head}");
        assert!(!head.contains("user-agent"), "{head}");
    }

    #[test]
    fn server_errors_are_retried() {
        let (url, server) =
            raw_server("HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n");
        assert!(matches!(
            block_on(Client::connect(&url, "t")),
            Err(Error::Retry(_))
        ));
        server.join().unwrap();
    }

    /// 実サーバーへ無効なトークンで接続し、TLS と 401 の扱いを確認する。
    #[test]
    #[ignore = "ネットワーク接続が必要"]
    fn live_server_rejects_invalid_token() {
        match block_on(Client::connect(URL, "invalid")) {
            Err(Error::Fatal(e)) => println!("{e}"),
            Err(Error::Retry(e)) => panic!("{e}"),
            Ok(_) => panic!("unexpectedly connected"),
        }
    }

    #[test]
    fn parses_v2_events() {
        let ok =
            r#"{"type":"heart_rate","timestamp":"2026-10-17T12:00:00Z","heartRate":{"bpm":85}}"#;
        assert_eq!(parse(ok), Some(85));
        assert_eq!(
            parse(r#"{"type":"battery_level","batteryLevel":{"percent":67}}"#),
            None
        );
        assert_eq!(parse("garbage"), None);
    }
}
