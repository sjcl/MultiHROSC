//! 自動起動 (OS へのログイン時 / SteamVR の起動時) の登録と解除。
//!
//! どちらの方法でも、起動時の引数に [`ARG`] を付ける。この引数で起動されたときは、
//! 設定がそろっていれば自動で接続する。

mod login;
#[cfg(any(windows, target_os = "linux"))]
mod steamvr;

use std::path::PathBuf;

use crate::config::Autostart;

/// 自動起動されたことを示す引数。
pub const ARG: &str = "--autostart";
/// SteamVR (OpenVR) からのアプリ識別子。SteamVR の設定に保存される。
#[cfg_attr(not(any(windows, target_os = "linux")), allow(dead_code))]
const APP_KEY: &str = "me.sjcl.multihrosc";

/// macOS 版の SteamVR は提供が終了しているため、Windows と Linux のみ。
pub const STEAMVR_SUPPORTED: bool = cfg!(any(windows, target_os = "linux"));

/// 自動起動で起動されたか。
pub fn launched_by_autostart() -> bool {
    std::env::args().skip(1).any(|arg| arg == ARG)
}

/// `from` を解除して `to` を登録する。SteamVR を使う場合は時間がかかるので、UI スレッド以外で呼ぶ。
/// 失敗したら、実際に有効になっている方法とエラーを返す。
pub fn switch(from: Autostart, to: Autostart) -> Result<(), (Autostart, String)> {
    if from == to {
        return refresh(to).map_err(|e| (to, e));
    }
    unregister(from).map_err(|e| (from, format!("{}の解除に失敗しました: {e}", label(from))))?;
    register(to).map_err(|e| {
        (
            Autostart::Off,
            format!("{}の登録に失敗しました: {e}", label(to)),
        )
    })
}

/// 起動のたびに呼び、登録してある実行ファイルの場所を今の場所に合わせる。
/// アプリを別のフォルダーに置き直しても自動起動が続くようにするため。SteamVR は呼び出さない。
pub fn refresh(mode: Autostart) -> Result<(), String> {
    match mode {
        Autostart::Off => Ok(()),
        Autostart::Login => login::register(&exe()?),
        #[cfg(any(windows, target_os = "linux"))]
        Autostart::SteamVr => steamvr::write_manifest(&exe()?).map(drop),
        #[cfg(not(any(windows, target_os = "linux")))]
        Autostart::SteamVr => Err(unsupported()),
    }
}

fn register(mode: Autostart) -> Result<(), String> {
    match mode {
        Autostart::Off => Ok(()),
        Autostart::Login => login::register(&exe()?),
        #[cfg(any(windows, target_os = "linux"))]
        Autostart::SteamVr => steamvr::register(&exe()?),
        #[cfg(not(any(windows, target_os = "linux")))]
        Autostart::SteamVr => Err(unsupported()),
    }
}

fn unregister(mode: Autostart) -> Result<(), String> {
    match mode {
        Autostart::Off => Ok(()),
        Autostart::Login => login::unregister(),
        #[cfg(any(windows, target_os = "linux"))]
        Autostart::SteamVr => steamvr::unregister(),
        // 登録できないので、解除するものも無い。
        #[cfg(not(any(windows, target_os = "linux")))]
        Autostart::SteamVr => Ok(()),
    }
}

fn label(mode: Autostart) -> &'static str {
    match mode {
        Autostart::Off => "自動起動",
        Autostart::Login => "ログイン時の自動起動",
        Autostart::SteamVr => "SteamVR との同時起動",
    }
}

#[cfg(not(any(windows, target_os = "linux")))]
fn unsupported() -> String {
    "SteamVR はこの OS では使用できません".into()
}

/// 自動起動で起動する実行ファイル。
fn exe() -> Result<PathBuf, String> {
    let exe =
        std::env::current_exe().map_err(|e| format!("実行ファイルの場所が分かりません: {e}"))?;
    // シンボリックリンク経由で起動されていても、実体の場所を登録する。
    Ok(exe.canonicalize().unwrap_or(exe))
}

/// 設定ファイルと同じフォルダー。
#[cfg_attr(target_os = "macos", allow(dead_code))]
fn config_dir() -> Result<PathBuf, String> {
    dirs::config_dir()
        .map(|d| d.join("MultiHROSC"))
        .ok_or_else(|| "設定フォルダーが見つかりません".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn old_config_has_autostart_off() {
        let config: crate::config::Config = serde_json::from_str("{}").unwrap();
        assert_eq!(config.autostart, Autostart::Off);
        let json = serde_json::to_string(&Autostart::SteamVr).unwrap();
        assert_eq!(json, r#""steam_vr""#);
    }
}
