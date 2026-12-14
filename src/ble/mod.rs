//! BLE 心拍計 (Heart Rate Service) からの受信。
//!
//! OS ごとに個別に実装する。
//! - Windows: WinRT (`windows`)。ペアリング済みデバイスから選ぶ。
//! - Linux: BlueZ 公式の `bluer`。ペアリング済み、または心拍数サービスを持つ既知のデバイスから選ぶ。
//! - macOS: CoreBluetooth (`btleplug`)。macOS には BLE のペアリング一覧が無いため、検索して選ぶ。

use std::time::Duration;

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(windows)]
mod windows;

#[cfg(target_os = "linux")]
pub use linux::{Client, devices};
#[cfg(target_os = "macos")]
pub use macos::{Client, devices};
#[cfg(windows)]
pub use windows::{Client, devices};

/// `poll` が 1 回に待つ最大時間。
const POLL_INTERVAL: Duration = Duration::from_millis(200);
/// 接続が残ったまま通知が止まった場合も、繋ぎ直して復旧を試みる。
const DEAD_AFTER: Duration = Duration::from_secs(60);

/// Heart Rate Service (0x180D)。
#[cfg(any(target_os = "linux", target_os = "macos"))]
const HEART_RATE_SERVICE: uuid::Uuid =
    uuid::Uuid::from_u128(0x0000180d_0000_1000_8000_00805f9b34fb);
/// Heart Rate Measurement (0x2A37)。
#[cfg(any(target_os = "linux", target_os = "macos"))]
const HEART_RATE_MEASUREMENT: uuid::Uuid =
    uuid::Uuid::from_u128(0x00002a37_0000_1000_8000_00805f9b34fb);

/// デバイス一覧の下に出す案内。
pub const HINT: &str = if cfg!(windows) {
    "Windows の設定で心拍計をペアリングしてから選択してください"
} else if cfg!(target_os = "macos") {
    "心拍計を装着して「更新」で検索してください。初回は Bluetooth の使用許可が必要です"
} else {
    "心拍計の電源を入れ、Bluetooth の設定 (bluetoothctl など) でペアリングしてから選択してください"
};

/// 一覧が空のときの表示。
pub const EMPTY: &str = if cfg!(target_os = "macos") {
    "心拍計が見つかりません"
} else {
    "ペアリング済みの BLE デバイスがありません"
};

/// Heart Rate Measurement (0x2A37) を解析する。
/// 皮膚との接触を検出できる機器で、接触していないときは `None` を返す。
fn parse(data: &[u8]) -> Option<u16> {
    let flags = *data.first()?;
    let bpm = if flags & 0b1 == 0 {
        u16::from(*data.get(1)?)
    } else {
        u16::from_le_bytes([*data.get(1)?, *data.get(2)?])
    };
    let contact_supported = flags & 0b100 != 0;
    let contact_detected = flags & 0b010 != 0;
    if contact_supported && !contact_detected {
        return None;
    }
    (bpm > 0).then_some(bpm)
}

/// async な実装 (Linux / macOS) を同期の [`crate::source::HeartRateSource`] として使うためのランタイム。
/// D-Bus / CoreBluetooth のイベントを `poll` の合間にも処理できるよう、専用のスレッドで動かす。
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn runtime() -> Result<tokio::runtime::Runtime, crate::source::Error> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .map_err(|e| crate::source::Error::Retry(format!("非同期ランタイムを起動できません: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_heart_rate_measurement() {
        assert_eq!(parse(&[0x00, 72]), Some(72));
        // 16 bit 値と、後続の RR 間隔などのフィールド。
        assert_eq!(parse(&[0x01, 0x2C, 0x01, 0xAA, 0xBB]), Some(300));
        // 接触検出に対応し、接触している / していない。
        assert_eq!(parse(&[0x06, 80]), Some(80));
        assert_eq!(parse(&[0x04, 80]), None);
        assert_eq!(parse(&[0x00, 0]), None);
        assert_eq!(parse(&[0x01, 0x50]), None);
        assert_eq!(parse(&[]), None);
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn uuids_are_bluetooth_base_uuids() {
        assert_eq!(
            HEART_RATE_SERVICE.to_string(),
            "0000180d-0000-1000-8000-00805f9b34fb"
        );
        assert_eq!(
            HEART_RATE_MEASUREMENT.to_string(),
            "00002a37-0000-1000-8000-00805f9b34fb"
        );
    }
}
