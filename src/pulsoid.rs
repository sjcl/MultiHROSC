//! Pulsoid WebSocket (v2) クライアント。

use std::{
    io,
    net::{TcpStream, ToSocketAddrs},
    time::{Duration, Instant},
};

use serde::Deserialize;
use tungstenite::{
    Error as WsError, HandshakeError, Message, WebSocket,
    client::IntoClientRequest,
    handshake::client::Request,
    http::{HeaderValue, Uri, header},
    stream::MaybeTlsStream,
};

pub const URL: &str = "wss://dev.pulsoid.net/api/v2/data/real_time";

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const POLL_INTERVAL: Duration = Duration::from_millis(200);
const PING_AFTER: Duration = Duration::from_secs(30);
const DEAD_AFTER: Duration = Duration::from_secs(60);

#[derive(Debug)]
pub enum Error {
    /// トークン不正など、再試行しても直らないもの。
    Fatal(String),
    Retry(String),
}

pub struct Client {
    ws: WebSocket<MaybeTlsStream<TcpStream>>,
    last_received: Instant,
    pinged: bool,
}

impl Client {
    pub fn connect(url: &str, token: &str) -> Result<Self, Error> {
        let request = request(url, token)?;
        let stream = connect_tcp(request.uri())?;

        let (mut ws, _) = tungstenite::client_tls(request, stream).map_err(|e| match e {
            HandshakeError::Failure(e) => handshake_error(e),
            HandshakeError::Interrupted(_) => Error::Retry("接続がタイムアウトしました".into()),
        })?;
        match ws.get_mut() {
            MaybeTlsStream::Plain(s) => s.set_read_timeout(Some(POLL_INTERVAL)),
            MaybeTlsStream::NativeTls(s) => s.get_ref().set_read_timeout(Some(POLL_INTERVAL)),
            _ => Ok(()),
        }
        .map_err(io_error)?;

        Ok(Self {
            ws,
            last_received: Instant::now(),
            pinged: false,
        })
    }

    /// 最大 `POLL_INTERVAL` 待ち、心拍数を受信していれば返す。
    pub fn poll(&mut self) -> Result<Option<u16>, Error> {
        match self.ws.read() {
            Ok(message) => {
                self.last_received = Instant::now();
                self.pinged = false;
                match message {
                    Message::Text(text) => return Ok(parse(&text)),
                    Message::Close(_) => {
                        return Err(Error::Retry("サーバーが接続を閉じました".into()));
                    }
                    _ => {}
                }
            }
            Err(WsError::Io(e))
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) => {}
            Err(e) => return Err(Error::Retry(format!("切断されました: {e}"))),
        }

        // 無通信のまま切れた接続を検出する。
        let idle = self.last_received.elapsed();
        if idle >= DEAD_AFTER {
            return Err(Error::Retry("サーバーからの応答がありません".into()));
        }
        if idle >= PING_AFTER && !self.pinged {
            self.ws
                .send(Message::Ping(Default::default()))
                .map_err(|e| Error::Retry(format!("切断されました: {e}")))?;
            self.pinged = true;
        }
        Ok(None)
    }

    pub fn close(mut self) {
        let _ = self.ws.close(None);
        let _ = self.ws.flush();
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

fn connect_tcp(uri: &Uri) -> Result<TcpStream, Error> {
    let host = uri
        .host()
        .ok_or_else(|| Error::Fatal("URL が不正です".into()))?;
    let default_port = if uri.scheme_str() == Some("wss") {
        443
    } else {
        80
    };
    let port = uri.port_u16().unwrap_or(default_port);

    let mut last = io::Error::other("アドレスが見つかりません");
    for addr in (host, port).to_socket_addrs().map_err(io_error)? {
        match TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT) {
            Ok(stream) => {
                // ハンドシェイク中のタイムアウト。完了後に読み取り側は短くする。
                stream
                    .set_read_timeout(Some(CONNECT_TIMEOUT))
                    .and_then(|()| stream.set_write_timeout(Some(CONNECT_TIMEOUT)))
                    .map_err(io_error)?;
                return Ok(stream);
            }
            Err(e) => last = e,
        }
    }
    Err(io_error(last))
}

fn io_error(e: io::Error) -> Error {
    Error::Retry(format!("接続できません: {e}"))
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
            Client::connect(&url, "secret"),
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
        assert!(matches!(Client::connect(&url, "t"), Err(Error::Retry(_))));
        server.join().unwrap();
    }

    /// 実サーバーへ無効なトークンで接続し、TLS と 401 の扱いを確認する。
    #[test]
    #[ignore = "ネットワーク接続が必要"]
    fn live_server_rejects_invalid_token() {
        match Client::connect(URL, "invalid") {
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
