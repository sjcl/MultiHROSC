//! 設定の読み書き。

use std::{fs, io, path::PathBuf};

use serde::{Deserialize, Serialize};

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub source: Source,
    pub token: String,
    pub ble_device: Option<BleDevice>,
    pub hrmonitor: HrMonitorConfig,
    pub osc: OscConfig,
    pub autostart: Autostart,
}

/// 自動起動の方法。どれか 1 つだけ。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Autostart {
    #[default]
    Off,
    /// OS へのログイン時。
    Login,
    /// SteamVR の起動時 (オーバーレイアプリとして登録)。
    SteamVr,
}

/// BLE 心拍計の値を HRMonitor に送る設定。
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct HrMonitorConfig {
    pub enabled: bool,
    pub host: String,
    /// `hrm_` で始まる ingest トークン。
    pub token: String,
}

impl Default for HrMonitorConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            host: crate::hrmonitor::DEFAULT_HOST.into(),
            token: String::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct OscConfig {
    pub ports: Vec<u16>,
    pub extra_params: ExtraParams,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    #[default]
    Pulsoid,
    Ble,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BleDevice {
    pub id: String,
    pub name: String,
}

/// 任意で追加送信するパラメーターの名前。空の項目は送信しない。
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ExtraParams {
    /// Int (0〜255)
    pub int: String,
    /// Float (0〜1)
    pub percent: String,
    /// Float (-1〜1)
    pub full_percent: String,
    /// Bool (受信中)
    pub connected: String,
}

impl Default for OscConfig {
    fn default() -> Self {
        Self {
            ports: vec![9000],
            extra_params: ExtraParams::default(),
        }
    }
}

fn path() -> io::Result<PathBuf> {
    dirs::config_dir()
        .map(|d| d.join("MultiHROSC").join("config.json"))
        .ok_or_else(|| io::Error::other("設定フォルダーが見つかりません"))
}

impl Config {
    /// 読み込みに失敗した場合は既定値とエラーメッセージを返す。
    pub fn load() -> (Self, Option<String>) {
        let path = match path() {
            Ok(p) => p,
            Err(e) => return (Self::default(), Some(e.to_string())),
        };
        let text = match fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return (Self::default(), None),
            Err(e) => {
                return (
                    Self::default(),
                    Some(format!("設定を読み込めませんでした: {e}")),
                );
            }
        };
        match serde_json::from_str(&text) {
            Ok(config) => (config, None),
            Err(e) => {
                // 次の保存で上書きしてしまわないよう退避しておく。
                let backup = path.with_extension("json.bak");
                let note = match fs::rename(&path, &backup) {
                    Ok(()) => format!("{} に退避しました", backup.display()),
                    Err(e) => format!("退避にも失敗しました: {e}"),
                };
                (
                    Self::default(),
                    Some(format!("設定ファイルが壊れています ({e})。{note}")),
                )
            }
        }
    }

    pub fn save(&self) -> io::Result<()> {
        let path = path()?;
        fs::create_dir_all(path.parent().expect("config path has a parent"))?;
        let tmp = path.with_extension("json.tmp");
        fs::write(&tmp, serde_json::to_string_pretty(self)?)?;
        fs::rename(tmp, path)
    }
}
