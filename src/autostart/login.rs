//! OS へのログイン時の自動起動。
//! - Windows: `HKCU\Software\Microsoft\Windows\CurrentVersion\Run`
//! - macOS: `~/Library/LaunchAgents` の LaunchAgent
//! - Linux: XDG Autostart (`~/.config/autostart` の .desktop ファイル)

use std::path::Path;

use super::ARG;

#[cfg(windows)]
pub use registry::{register, unregister};

#[cfg(not(windows))]
pub use files::{register, unregister};

#[cfg(windows)]
mod registry {
    use std::{os::windows::ffi::OsStrExt, path::Path};

    use windows::{
        Win32::{
            Foundation::{ERROR_FILE_NOT_FOUND, WIN32_ERROR},
            System::Registry::{HKEY_CURRENT_USER, REG_SZ, RegDeleteKeyValueW, RegSetKeyValueW},
        },
        core::{HSTRING, w},
    };

    const RUN_KEY: windows::core::PCWSTR = w!(r"Software\Microsoft\Windows\CurrentVersion\Run");
    const VALUE_NAME: windows::core::PCWSTR = w!("MultiHROSC");

    pub fn register(exe: &Path) -> Result<(), String> {
        let command = super::run_command(exe);
        let data: Vec<u16> = std::ffi::OsStr::new(&command)
            .encode_wide()
            .chain([0])
            .collect();
        let size = u32::try_from(data.len() * 2).map_err(|_| "パスが長すぎます".to_string())?;
        // SAFETY: data は NUL 終端の UTF-16 で、size はそのバイト数。
        let result = unsafe {
            RegSetKeyValueW(
                HKEY_CURRENT_USER,
                RUN_KEY,
                VALUE_NAME,
                REG_SZ.0,
                Some(data.as_ptr().cast()),
                size,
            )
        };
        check(result)
    }

    pub fn unregister() -> Result<(), String> {
        // SAFETY: 定数の NUL 終端文字列のみを渡す。
        let result = unsafe { RegDeleteKeyValueW(HKEY_CURRENT_USER, RUN_KEY, VALUE_NAME) };
        if result == ERROR_FILE_NOT_FOUND {
            return Ok(());
        }
        check(result)
    }

    fn check(result: WIN32_ERROR) -> Result<(), String> {
        result.ok().map_err(|e| {
            format!(
                "レジストリを変更できません: {}",
                HSTRING::from(e.message()).to_string_lossy()
            )
        })
    }
}

/// レジストリの Run に書くコマンドライン。
#[cfg_attr(not(windows), allow(dead_code))]
fn run_command(exe: &Path) -> String {
    format!("\"{}\" {ARG}", exe.display())
}

#[cfg(not(windows))]
mod files {
    use std::{fs, io, path::Path, path::PathBuf};

    pub fn register(exe: &Path) -> Result<(), String> {
        let path = path()?;
        let dir = path.parent().expect("autostart path has a parent");
        fs::create_dir_all(dir).map_err(|e| format!("{} を作成できません: {e}", dir.display()))?;
        let tmp = path.with_extension("tmp");
        fs::write(&tmp, super::entry(exe))
            .and_then(|()| fs::rename(&tmp, &path))
            .map_err(|e| format!("{} に書き込めません: {e}", path.display()))
    }

    pub fn unregister() -> Result<(), String> {
        let path = path()?;
        match fs::remove_file(&path) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => {
                Err(format!("{} を削除できません: {e}", path.display()))
            }
            _ => Ok(()),
        }
    }

    #[cfg(target_os = "macos")]
    fn path() -> Result<PathBuf, String> {
        dirs::home_dir()
            .map(|home| {
                home.join("Library/LaunchAgents")
                    .join(format!("{}.plist", super::super::APP_KEY))
            })
            .ok_or_else(|| "ホームフォルダーが見つかりません".into())
    }

    #[cfg(not(target_os = "macos"))]
    fn path() -> Result<PathBuf, String> {
        dirs::config_dir()
            .map(|config| config.join("autostart/multihrosc.desktop"))
            .ok_or_else(|| "設定フォルダーが見つかりません".into())
    }
}

/// LaunchAgent の plist。ログイン時に 1 回だけ起動する (終了しても再起動しない)。
#[cfg(target_os = "macos")]
fn entry(exe: &Path) -> String {
    let xml = |s: &str| {
        s.replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
    };
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>{label}</string>
	<key>ProgramArguments</key>
	<array>
		<string>{exe}</string>
		<string>{ARG}</string>
	</array>
	<key>RunAtLoad</key>
	<true/>
	<key>ProcessType</key>
	<string>Interactive</string>
</dict>
</plist>
"#,
        label = super::APP_KEY,
        exe = xml(&exe.to_string_lossy()),
    )
}

/// XDG Autostart の .desktop ファイル。
#[cfg(all(not(windows), not(target_os = "macos")))]
fn entry(exe: &Path) -> String {
    format!(
        "[Desktop Entry]\n\
         Type=Application\n\
         Name=MultiHROSC\n\
         Comment=心拍数を VRChat に OSC で送信します\n\
         Exec={} {ARG}\n\
         Terminal=false\n\
         X-GNOME-Autostart-enabled=true\n",
        desktop_exec_arg(&exe.to_string_lossy())
    )
}

/// Desktop Entry 仕様の Exec の引数として引用する。
/// 引用符の中で `"` `` ` `` `$` `\` をエスケープし、さらに文字列値として `\` を二重にする。
#[cfg(all(not(windows), not(target_os = "macos")))]
fn desktop_exec_arg(arg: &str) -> String {
    let mut quoted = String::from("\"");
    for c in arg.chars() {
        match c {
            '"' | '`' | '$' | '\\' => {
                quoted.push('\\');
                quoted.push(c);
            }
            '%' => quoted.push_str("%%"),
            c => quoted.push(c),
        }
    }
    quoted.push('"');
    quoted.replace('\\', "\\\\")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_command_quotes_path() {
        assert_eq!(
            run_command(Path::new("C:/Program Files/MultiHROSC/MultiHROSC.exe")),
            r#""C:/Program Files/MultiHROSC/MultiHROSC.exe" --autostart"#
        );
    }

    #[cfg(all(not(windows), not(target_os = "macos")))]
    #[test]
    fn desktop_entry_quotes_exec() {
        assert_eq!(desktop_exec_arg("/opt/a b/x"), r#""/opt/a b/x""#);
        assert_eq!(desktop_exec_arg(r#"/a"$`\%"#), r#""/a\\"\\$\\`\\\\%%""#);
        let entry = entry(Path::new("/opt/MultiHROSC/MultiHROSC"));
        assert!(entry.contains("Exec=\"/opt/MultiHROSC/MultiHROSC\" --autostart\n"));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn launch_agent_escapes_path() {
        let plist = entry(Path::new(
            "/Apps/A&B/MultiHROSC.app/Contents/MacOS/MultiHROSC",
        ));
        assert!(
            plist.contains(
                "<string>/Apps/A&amp;B/MultiHROSC.app/Contents/MacOS/MultiHROSC</string>"
            )
        );
        assert!(plist.contains("<string>--autostart</string>"));
    }

    /// 実際にログイン項目を登録し、解除する。
    #[cfg(not(windows))]
    #[test]
    #[ignore = "ユーザーの自動起動の設定を書き換える"]
    fn register_and_unregister() {
        let exe = std::env::current_exe().unwrap();
        register(&exe).unwrap();
        unregister().unwrap();
        // 2 回目の解除もエラーにしない。
        unregister().unwrap();
    }
}
