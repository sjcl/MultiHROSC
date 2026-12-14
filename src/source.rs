//! 心拍数の取得元に共通するインターフェース。

#[derive(Debug)]
pub enum Error {
    /// トークン不正など、再試行しても直らないもの。
    Fatal(String),
    Retry(String),
}

pub trait HeartRateSource {
    /// 短時間だけ待ち、心拍数を受信していれば返す。
    /// 切断を検出したら `Err` を返し、呼び出し側が再接続する。
    fn poll(&mut self) -> Result<Option<u16>, Error>;
}

/// ワーカースレッド上で呼ばれ、接続済みの取得元を返す。
pub type Connector = Box<dyn Fn() -> Result<Box<dyn HeartRateSource>, Error> + Send>;
