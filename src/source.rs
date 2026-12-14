//! 心拍数の取得元に共通するインターフェース。

use futures_util::future::BoxFuture;

#[derive(Debug)]
pub enum Error {
    /// トークン不正など、再試行しても直らないもの。
    Fatal(String),
    Retry(String),
}

pub trait HeartRateSource: Send {
    /// 次の心拍数を待つ。切断や途絶を検出したら `Err` を返し、呼び出し側が再接続する。
    ///
    /// cancel-safe であること: 返した future を途中で drop しても、受信済みの値や状態を失わない。
    /// 呼び出し側は再送タイマーや停止要求と `select!` する。
    fn next(&mut self) -> BoxFuture<'_, Result<u16, Error>>;

    /// 接続を閉じる。終了時に通知の停止や切断を相手に伝えるため、drop の前に呼ぶ。
    fn close(self: Box<Self>) -> BoxFuture<'static, ()>;
}

/// 接続済みの取得元を返す。再接続のたびに呼ばれる。
pub type Connector =
    Box<dyn Fn() -> BoxFuture<'static, Result<Box<dyn HeartRateSource>, Error>> + Send + Sync>;
