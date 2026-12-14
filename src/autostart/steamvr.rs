//! SteamVR の起動時の自動起動。
//!
//! アプリの情報を書いた .vrmanifest を設定フォルダーに置き、OpenVR の `IVRApplications` で
//! SteamVR に登録して自動起動をオンにする。SteamVR の設定の「起動時のオーバーレイアプリ」にも表示される。
//!
//! OpenVR は Valve の `openvr_api` (配布ファイルに同梱) を実行時に読み込んで使う。
//! 無くても他の機能は動くよう、リンクはしない。

use std::{
    ffi::{CStr, CString, c_char, c_void},
    fs, io,
    path::{Path, PathBuf},
};

use libloading::{Library, Symbol};
use serde_json::json;

use super::{APP_KEY, ARG, config_dir};

#[cfg(windows)]
const LIBRARY: &str = "openvr_api.dll";
#[cfg(not(windows))]
const LIBRARY: &str = "libopenvr_api.so";

/// `IVRApplications` の C 用関数テーブル。`openvr_capi.h` (v2.18.4) の
/// `VR_IVRApplications_FnTable` と同じ並び。使わない関数はポインターの大きさだけ合わせる。
const APPLICATIONS_FN_TABLE: &CStr = c"FnTable:IVRApplications_008";

type EVRInitError = i32;
type EVRApplicationError = i32;
const VR_APPLICATION_UTILITY: i32 = 4;
const VR_INIT_ERROR_INSTALLATION_NOT_FOUND: EVRInitError = 100;

#[repr(C)]
struct ApplicationsFnTable {
    add_application_manifest:
        unsafe extern "system" fn(path: *const c_char, temporary: bool) -> EVRApplicationError,
    remove_application_manifest:
        unsafe extern "system" fn(path: *const c_char) -> EVRApplicationError,
    /// IsApplicationInstalled 〜 GetApplicationProcessId (11 個)。
    _unused_1: [*const c_void; 11],
    get_applications_error_name_from_enum:
        unsafe extern "system" fn(error: EVRApplicationError) -> *const c_char,
    /// GetApplicationPropertyString 〜 GetApplicationPropertyUint64 (3 個)。
    _unused_2: [*const c_void; 3],
    set_application_auto_launch:
        unsafe extern "system" fn(app_key: *const c_char, auto_launch: bool) -> EVRApplicationError,
}

/// SteamVR に登録し、自動起動をオンにする。
pub fn register(exe: &Path) -> Result<(), String> {
    let manifest = write_manifest(exe)?;
    let path = path_cstring(&manifest)?;
    let openvr = OpenVr::init()?;
    let apps = openvr.applications()?;
    // SAFETY: テーブルは VR_ShutdownInternal まで有効で、引数は NUL 終端文字列。
    unsafe {
        check(
            apps,
            (apps.table.add_application_manifest)(path.as_ptr(), false),
        )?;
        check(
            apps,
            (apps.table.set_application_auto_launch)(APP_KEY_C.as_ptr(), true),
        )?;
    }
    Ok(())
}

/// 自動起動をオフにし、SteamVR から登録を外す。SteamVR が無ければ何もしない。
pub fn unregister() -> Result<(), String> {
    let manifest = manifest_path()?;
    let result = match OpenVr::init() {
        Ok(openvr) => {
            let apps = openvr.applications()?;
            let path = path_cstring(&manifest)?;
            // SAFETY: register と同じ。
            unsafe {
                check(
                    apps,
                    (apps.table.set_application_auto_launch)(APP_KEY_C.as_ptr(), false),
                )?;
                // 登録されていなければエラーになるが、目的は果たしているので無視する。
                let _ = (apps.table.remove_application_manifest)(path.as_ptr());
            }
            Ok(())
        }
        // SteamVR がアンインストールされていれば、解除するものも無い。
        Err(InitError::NotInstalled) => Ok(()),
        Err(e) => Err(e.to_string()),
    };
    result?;
    match fs::remove_file(&manifest) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => {
            Err(format!("{} を削除できません: {e}", manifest.display()))
        }
        _ => Ok(()),
    }
}

/// .vrmanifest を書き出す。SteamVR は起動のたびに登録済みの .vrmanifest を読み直すので、
/// 実行ファイルの場所が変わってもこれを書き直すだけでよい。
pub fn write_manifest(exe: &Path) -> Result<PathBuf, String> {
    let path = manifest_path()?;
    let dir = path.parent().expect("manifest path has a parent");
    fs::create_dir_all(dir).map_err(|e| format!("{} を作成できません: {e}", dir.display()))?;
    let text = serde_json::to_string_pretty(&manifest(exe)).expect("manifest serializes");
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, text)
        .and_then(|()| fs::rename(&tmp, &path))
        .map_err(|e| format!("{} に書き込めません: {e}", path.display()))?;
    Ok(path)
}

fn manifest_path() -> Result<PathBuf, String> {
    Ok(config_dir()?.join("multihrosc.vrmanifest"))
}

fn manifest(exe: &Path) -> serde_json::Value {
    let exe = exe.to_string_lossy();
    json!({
        "source": "builtin",
        "applications": [{
            "app_key": APP_KEY,
            "launch_type": "binary",
            "binary_path_windows": exe,
            "binary_path_linux": exe,
            "arguments": ARG,
            "is_dashboard_overlay": true,
            "strings": {
                "en_us": {
                    "name": "MultiHROSC",
                    "description": "Sends your heart rate to VRChat over OSC"
                },
                "ja_jp": {
                    "name": "MultiHROSC",
                    "description": "心拍数を VRChat に OSC で送信します"
                }
            }
        }]
    })
}

const APP_KEY_C: &CStr = c"me.sjcl.multihrosc";

fn path_cstring(path: &Path) -> Result<CString, String> {
    CString::new(path.to_string_lossy().as_bytes())
        .map_err(|_| "設定フォルダーのパスに使用できない文字が含まれています".into())
}

enum InitError {
    NotInstalled,
    Other(String),
}

impl std::fmt::Display for InitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotInstalled => f.write_str("SteamVR がインストールされていません"),
            Self::Other(e) => f.write_str(e),
        }
    }
}

impl From<InitError> for String {
    fn from(e: InitError) -> Self {
        e.to_string()
    }
}

/// 初期化済みの OpenVR。drop で VR_ShutdownInternal を呼ぶ。
struct OpenVr {
    library: Library,
}

#[derive(Clone, Copy)]
struct Applications<'a> {
    table: &'a ApplicationsFnTable,
}

impl OpenVr {
    fn init() -> Result<Self, InitError> {
        let library = load().map_err(InitError::Other)?;
        // SAFETY: openvr_capi.h の宣言どおりのシグネチャで呼ぶ。
        unsafe {
            let installed: Symbol<unsafe extern "C" fn() -> bool> = library
                .get(b"VR_IsRuntimeInstalled\0")
                .map_err(|e| InitError::Other(symbol_error(e)))?;
            if !installed() {
                return Err(InitError::NotInstalled);
            }
            let init: Symbol<unsafe extern "C" fn(*mut EVRInitError, i32, *const c_char) -> u32> =
                library
                    .get(b"VR_InitInternal2\0")
                    .map_err(|e| InitError::Other(symbol_error(e)))?;
            let mut error = 0;
            // ハードウェアを使わない Utility として接続する。SteamVR が起動していなければ、
            // 裏で SteamVR のサーバーが立ち上がることがある。
            init(&mut error, VR_APPLICATION_UTILITY, c"".as_ptr());
            if error == VR_INIT_ERROR_INSTALLATION_NOT_FOUND {
                return Err(InitError::NotInstalled);
            }
            if error != 0 {
                let describe: Result<
                    Symbol<unsafe extern "C" fn(EVRInitError) -> *const c_char>,
                    _,
                > = library.get(b"VR_GetVRInitErrorAsEnglishDescription\0");
                let text = describe
                    .ok()
                    .map(|f| f(error))
                    .filter(|p| !p.is_null())
                    .map(|p| CStr::from_ptr(p).to_string_lossy().into_owned())
                    .unwrap_or_default();
                return Err(InitError::Other(format!(
                    "SteamVR に接続できません ({error}): {text}"
                )));
            }
        }
        Ok(Self { library })
    }

    fn applications(&self) -> Result<Applications<'_>, String> {
        // SAFETY: 初期化済みで、得たテーブルは self (shutdown 前) の間だけ使う。
        unsafe {
            let get: Symbol<unsafe extern "C" fn(*const c_char, *mut EVRInitError) -> isize> = self
                .library
                .get(b"VR_GetGenericInterface\0")
                .map_err(symbol_error)?;
            let mut error = 0;
            let table =
                get(APPLICATIONS_FN_TABLE.as_ptr(), &mut error) as *const ApplicationsFnTable;
            if error != 0 || table.is_null() {
                return Err(format!(
                    "SteamVR のアプリ管理機能を使用できません ({error})。SteamVR を更新してください"
                ));
            }
            Ok(Applications { table: &*table })
        }
    }
}

impl Drop for OpenVr {
    fn drop(&mut self) {
        // SAFETY: init が成功したときだけ OpenVr を作る。
        unsafe {
            if let Ok(shutdown) = self
                .library
                .get::<unsafe extern "C" fn()>(b"VR_ShutdownInternal\0")
            {
                shutdown();
            }
        }
    }
}

/// エラーなら、OpenVR のエラー名を付けて返す。
///
/// # Safety
/// `apps` は有効な関数テーブル。
unsafe fn check(apps: Applications<'_>, error: EVRApplicationError) -> Result<(), String> {
    if error == 0 {
        return Ok(());
    }
    // SAFETY: 呼び出し元が保証する。返る文字列は OpenVR 内の静的な文字列。
    let name = unsafe {
        let p = (apps.table.get_applications_error_name_from_enum)(error);
        if p.is_null() {
            String::new()
        } else {
            CStr::from_ptr(p).to_string_lossy().into_owned()
        }
    };
    Err(format!("SteamVR がエラーを返しました ({error} {name})"))
}

/// 実行ファイルと同じフォルダーの openvr_api を読み込む。Linux ではシステムのものも探す。
fn load() -> Result<Library, String> {
    let beside_exe = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|dir| dir.join(LIBRARY)));
    let mut last = None;
    for candidate in beside_exe
        .into_iter()
        .chain(cfg!(not(windows)).then(|| PathBuf::from(LIBRARY)))
    {
        // SAFETY: Valve の openvr_api。読み込み時の初期化処理に副作用は無い。
        match unsafe { Library::new(&candidate) } {
            Ok(library) => return Ok(library),
            Err(e) => last = Some(e),
        }
    }
    Err(format!(
        "{LIBRARY} が見つかりません。配布ファイルに含まれる {LIBRARY} を MultiHROSC と同じフォルダーに置いてください ({})",
        last.map(|e| e.to_string()).unwrap_or_default()
    ))
}

fn symbol_error(e: libloading::Error) -> String {
    format!("{LIBRARY} が古いか壊れています: {e}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fn_table_layout_matches_openvr_capi() {
        let ptr = size_of::<*const c_void>();
        assert_eq!(
            std::mem::offset_of!(ApplicationsFnTable, add_application_manifest),
            0
        );
        assert_eq!(
            std::mem::offset_of!(ApplicationsFnTable, remove_application_manifest),
            ptr
        );
        // SetApplicationAutoLaunch は 18 番目 (0 始まり 17)。
        assert_eq!(
            std::mem::offset_of!(ApplicationsFnTable, set_application_auto_launch),
            17 * ptr
        );
        assert_eq!(
            std::mem::offset_of!(ApplicationsFnTable, get_applications_error_name_from_enum),
            13 * ptr
        );
        assert_eq!(APP_KEY_C.to_str().unwrap(), APP_KEY);
    }

    #[test]
    fn manifest_launches_this_exe_with_autostart_arg() {
        let m = manifest(Path::new("/opt/MultiHROSC/MultiHROSC"));
        let app = &m["applications"][0];
        assert_eq!(app["app_key"], APP_KEY);
        assert_eq!(app["launch_type"], "binary");
        assert_eq!(app["binary_path_linux"], "/opt/MultiHROSC/MultiHROSC");
        assert_eq!(app["arguments"], ARG);
        assert_eq!(app["is_dashboard_overlay"], true);
    }

    /// 同梱する openvr_api を読み込めること (SteamVR は不要)。
    #[test]
    #[ignore = "openvr_api が必要"]
    fn loads_openvr_api() {
        let library = load().unwrap();
        // SAFETY: 引数なしの問い合わせ。
        let installed = unsafe {
            library
                .get::<unsafe extern "C" fn() -> bool>(b"VR_IsRuntimeInstalled\0")
                .unwrap()()
        };
        println!("SteamVR installed: {installed}");
    }

    /// SteamVR が無い環境では、登録はその旨のエラーになり、解除は成功する。
    /// 設定フォルダーに .vrmanifest を書き、最後に消す。
    #[test]
    #[ignore = "openvr_api が必要で、SteamVR が入っていない環境用"]
    fn without_steamvr() {
        let exe = std::env::current_exe().unwrap();
        let error = register(&exe).unwrap_err();
        assert!(error.contains("インストールされていません"), "{error}");
        unregister().unwrap();
        assert!(!manifest_path().unwrap().exists());
    }
}
