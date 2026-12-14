#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod autostart;
mod ble;
mod config;
mod hrmonitor;
mod osc;
mod pulsoid;
mod source;
mod worker;

use std::{
    sync::{Arc, mpsc},
    time::Duration,
};

use config::{Autostart, BleDevice, Config, Source};
use eframe::egui::{self, Color32, RichText};
use source::{Connector, HeartRateSource};
use worker::{State, Worker};

const TOKEN_PAGE: &str = "https://pulsoid.net/ui/keys";

fn main() -> eframe::Result {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([400.0, 520.0])
            .with_min_inner_size([340.0, 360.0]),
        ..Default::default()
    };
    eframe::run_native(
        "MultiHROSC",
        options,
        Box::new(|cc| {
            install_japanese_font(&cc.egui_ctx);
            // 心拍数の受信・OSC 送信・HRMonitor への送信はすべてこのランタイムで動かす。
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("multihrosc-worker")
                .enable_all()
                .build()?;
            Ok(Box::new(App::new(runtime)))
        }),
    )
}

fn install_japanese_font(ctx: &egui::Context) {
    const CANDIDATES: &[&str] = &[
        "C:/Windows/Fonts/YuGothM.ttc",
        "C:/Windows/Fonts/meiryo.ttc",
        "C:/Windows/Fonts/msgothic.ttc",
        "/System/Library/Fonts/ヒラギノ角ゴシック W3.ttc",
        "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/noto-cjk/NotoSansCJK-Regular.ttc",
    ];
    let Some(bytes) = CANDIDATES.iter().find_map(|p| std::fs::read(p).ok()) else {
        return;
    };
    let mut fonts = egui::FontDefinitions::default();
    fonts.font_data.insert(
        "japanese".into(),
        Arc::new(egui::FontData::from_owned(bytes)),
    );
    for family in fonts.families.values_mut() {
        family.push("japanese".into());
    }
    ctx.set_fonts(fonts);
}

struct App {
    runtime: tokio::runtime::Runtime,
    config: Config,
    saved: Config,
    new_port: String,
    show_token: bool,
    show_hrmonitor_token: bool,
    worker: Option<Worker>,
    error: Option<String>,
    /// `None` は未取得。
    ble_devices: Option<Vec<BleDevice>>,
    ble_scan: Option<mpsc::Receiver<Result<Vec<BleDevice>, String>>>,
    ble_error: Option<String>,
    /// 実際に登録されている自動起動の方法。`config.autostart` は登録が済むまで変えない。
    autostart_applied: Autostart,
    /// 登録・解除の処理中なら、その結果の受け取り口。
    autostart_job: Option<mpsc::Receiver<Result<(), (Autostart, String)>>>,
    autostart_error: Option<String>,
    /// 自動起動されたときは、最初のフレームで自動的に接続する。
    auto_connect: bool,
}

impl App {
    fn new(runtime: tokio::runtime::Runtime) -> Self {
        let (config, error) = Config::load();
        let config_autostart = config.autostart;
        // アプリを置き直していても自動起動が続くよう、登録内容を今の場所に合わせる。
        let autostart_error = autostart::refresh(config.autostart)
            .err()
            .map(|e| format!("自動起動の設定を更新できませんでした: {e}"));
        Self {
            runtime,
            saved: config.clone(),
            config,
            new_port: String::new(),
            show_token: false,
            show_hrmonitor_token: false,
            worker: None,
            error,
            ble_devices: None,
            ble_scan: None,
            ble_error: None,
            autostart_applied: config_autostart,
            autostart_job: None,
            autostart_error,
            auto_connect: autostart::launched_by_autostart(),
        }
    }

    /// 停止済み（エラーで停止した場合を含む）でなければ true。
    fn running(&self) -> bool {
        self.worker
            .as_ref()
            .is_some_and(|w| !matches!(w.status().state, State::Failed(_)))
    }

    /// 開始できない理由。
    fn not_ready(&self) -> Option<&'static str> {
        match self.config.source {
            Source::Pulsoid if self.config.token.trim().is_empty() => {
                Some("トークンを入力してください")
            }
            Source::Ble if self.config.ble_device.is_none() => Some("心拍計を選択してください"),
            Source::Ble
                if self.config.hrmonitor.enabled
                    && self.config.hrmonitor.token.trim().is_empty() =>
            {
                Some("HRMonitor のトークンを入力してください")
            }
            _ => None,
        }
    }

    fn connector(&self) -> Result<Connector, String> {
        match self.config.source {
            Source::Pulsoid => {
                let token = self.config.token.trim().to_owned();
                Ok(Box::new(move || {
                    let token = token.clone();
                    Box::pin(async move {
                        let client = pulsoid::Client::connect(pulsoid::URL, &token).await?;
                        Ok(Box::new(client) as Box<dyn HeartRateSource>)
                    })
                }))
            }
            #[cfg(any(windows, target_os = "linux", target_os = "macos"))]
            Source::Ble => {
                let id = self
                    .config
                    .ble_device
                    .as_ref()
                    .ok_or("心拍計を選択してください")?
                    .id
                    .clone();
                Ok(Box::new(move || {
                    let id = id.clone();
                    Box::pin(async move {
                        let client = ble::Client::connect(id).await?;
                        Ok(Box::new(client) as Box<dyn HeartRateSource>)
                    })
                }))
            }
            #[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
            Source::Ble => Err("BLE 心拍計はこの OS では使用できません".into()),
        }
    }

    #[cfg(any(windows, target_os = "linux", target_os = "macos"))]
    fn scan_ble(&mut self, ctx: &egui::Context) {
        let (tx, rx) = mpsc::channel();
        let ctx = ctx.clone();
        self.runtime.spawn(async move {
            let _ = tx.send(ble::devices().await);
            ctx.request_repaint();
        });
        self.ble_scan = Some(rx);
    }

    #[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
    fn scan_ble(&mut self, _ctx: &egui::Context) {
        self.ble_devices = Some(Vec::new());
    }

    fn receive_ble_scan(&mut self) {
        let Some(rx) = &self.ble_scan else { return };
        let result = match rx.try_recv() {
            Ok(result) => result,
            Err(mpsc::TryRecvError::Empty) => return,
            Err(mpsc::TryRecvError::Disconnected) => Err("デバイスの検索に失敗しました".into()),
        };
        self.ble_scan = None;
        match result {
            Ok(devices) => {
                self.ble_devices = Some(devices);
                self.ble_error = None;
            }
            Err(e) => {
                self.ble_devices = Some(Vec::new());
                self.ble_error = Some(e);
            }
        }
    }

    fn save(&mut self) {
        if self.config == self.saved {
            return;
        }
        // 失敗しても毎フレーム再試行しないよう、先に記録する。
        self.saved = self.config.clone();
        self.error = self
            .config
            .save()
            .err()
            .map(|e| format!("設定を保存できませんでした: {e}"));
    }

    fn start(&mut self, ctx: &egui::Context) {
        self.error = None;
        self.save();
        let hrmonitor = self.hrmonitor_sender(ctx);
        let ctx = ctx.clone();
        let started = self.connector().and_then(|connect| {
            Worker::start(
                self.runtime.handle(),
                connect,
                self.config.osc.clone(),
                hrmonitor,
                move || ctx.request_repaint(),
            )
        });
        match started {
            Ok(worker) => self.worker = Some(worker),
            Err(e) => self.error = Some(e),
        }
    }

    /// BLE 心拍計の値だけを送る。Pulsoid の値は HRMonitor が Pulsoid から直接受け取れるため送らない。
    fn hrmonitor_sender(&self, ctx: &egui::Context) -> Option<hrmonitor::Sender> {
        let config = &self.config.hrmonitor;
        if self.config.source != Source::Ble || !config.enabled {
            return None;
        }
        let ctx = ctx.clone();
        Some(hrmonitor::Sender::start(
            self.runtime.handle(),
            &config.host,
            &config.token,
            move || ctx.request_repaint(),
        ))
    }

    fn status_ui(&mut self, ui: &mut egui::Ui) {
        let status = self.worker.as_ref().map(Worker::status);
        let bpm = status.as_ref().and_then(|s| s.bpm);
        ui.vertical_centered(|ui| {
            let text = bpm.map_or("--".to_owned(), |b| b.to_string());
            ui.label(
                RichText::new(format!("♥ {text}"))
                    .size(52.0)
                    .color(Color32::from_rgb(230, 80, 100)),
            );
            let warn = ui.visuals().warn_fg_color;
            let red = ui.visuals().error_fg_color;
            match status.as_ref().map(|s| &s.state) {
                None => ui.label("未接続"),
                Some(State::Connecting) => ui.label("接続中…"),
                Some(State::Connected) if bpm.is_some() => ui.label("受信中"),
                Some(State::Connected) => ui.label("接続済み（心拍データ待ち）"),
                Some(State::Retrying(e)) => ui.colored_label(warn, e),
                Some(State::Failed(e)) => ui.colored_label(red, e),
            };
            if let Some(e) = status.as_ref().and_then(|s| s.osc_error.as_ref()) {
                ui.colored_label(red, format!("OSC 送信エラー: {e}"));
            }
            match status.as_ref().and_then(|s| s.hrmonitor.as_ref()) {
                None | Some(hrmonitor::State::Idle) => {}
                Some(hrmonitor::State::Ok) => {
                    ui.label("HRMonitor に送信中");
                }
                Some(hrmonitor::State::Retrying(e)) => {
                    ui.colored_label(warn, format!("HRMonitor: {e}"));
                }
                Some(hrmonitor::State::Failed(e)) => {
                    ui.colored_label(red, format!("HRMonitor への送信を停止しました: {e}"));
                }
            }
            if let Some(e) = &self.error {
                ui.colored_label(red, e);
            }
            ui.add_space(4.0);

            if self.running() {
                if ui.button("切断").clicked()
                    && let Some(worker) = self.worker.take()
                {
                    worker.request_stop();
                }
            } else {
                let not_ready = self.not_ready();
                let mut button = ui.add_enabled(not_ready.is_none(), egui::Button::new("接続"));
                if let Some(reason) = not_ready {
                    button = button.on_disabled_hover_text(reason);
                }
                if button.clicked() {
                    let ctx = ui.ctx().clone();
                    self.start(&ctx);
                }
            }
        });
    }

    fn source_ui(&mut self, ui: &mut egui::Ui) {
        ui.strong("心拍数の取得元");
        ui.add_enabled_ui(!self.running(), |ui| {
            ui.horizontal(|ui| {
                ui.radio_value(&mut self.config.source, Source::Pulsoid, "Pulsoid");
                ui.add_enabled_ui(
                    cfg!(any(windows, target_os = "linux", target_os = "macos")),
                    |ui| {
                        ui.radio_value(&mut self.config.source, Source::Ble, "BLE 心拍計")
                            .on_disabled_hover_text("この OS では使用できません");
                    },
                );
            });
        });
        if self.running() {
            ui.weak("切り替えるには切断してください");
        }
        ui.add_space(4.0);
        match self.config.source {
            Source::Pulsoid => self.token_ui(ui),
            Source::Ble => self.ble_ui(ui),
        }
    }

    fn ble_ui(&mut self, ui: &mut egui::Ui) {
        self.receive_ble_scan();
        if self.ble_devices.is_none() && self.ble_scan.is_none() {
            self.scan_ble(ui.ctx());
        }

        ui.strong("BLE 心拍計");
        let running = self.running();
        ui.horizontal(|ui| {
            let selected = self
                .config
                .ble_device
                .as_ref()
                .map_or("選択してください", |d| d.name.as_str())
                .to_owned();
            ui.add_enabled_ui(!running, |ui| {
                egui::ComboBox::from_id_salt("ble_device")
                    .selected_text(selected)
                    .width(220.0)
                    .show_ui(ui, |ui| {
                        for device in self.ble_devices.iter().flatten() {
                            ui.selectable_value(
                                &mut self.config.ble_device,
                                Some(device.clone()),
                                &device.name,
                            );
                        }
                    });
            });
            let scanning = self.ble_scan.is_some();
            if ui
                .add_enabled(!scanning, egui::Button::new("更新"))
                .clicked()
            {
                self.scan_ble(ui.ctx());
            }
        });
        if self.ble_scan.is_some() {
            ui.weak("検索中…");
        } else if let Some(e) = &self.ble_error {
            ui.colored_label(ui.visuals().error_fg_color, e);
        } else if self.ble_devices.as_ref().is_some_and(Vec::is_empty) {
            ui.weak(ble::EMPTY);
        }
        ui.weak(ble::HINT);
        ui.add_space(4.0);
        self.hrmonitor_ui(ui);
    }

    fn hrmonitor_ui(&mut self, ui: &mut egui::Ui) {
        let config = &mut self.config.hrmonitor;
        ui.checkbox(&mut config.enabled, "HRMonitor に送信");
        if !config.enabled {
            return;
        }
        egui::Grid::new("hrmonitor").num_columns(2).show(ui, |ui| {
            ui.label("ホスト");
            ui.add(
                egui::TextEdit::singleline(&mut config.host)
                    .hint_text(hrmonitor::DEFAULT_HOST)
                    .desired_width(f32::INFINITY),
            );
            ui.end_row();
            ui.label("トークン");
            ui.add(
                egui::TextEdit::singleline(&mut config.token)
                    .password(!self.show_hrmonitor_token)
                    .hint_text("hrm_...")
                    .desired_width(f32::INFINITY),
            );
            ui.end_row();
        });
        ui.horizontal(|ui| {
            ui.checkbox(&mut self.show_hrmonitor_token, "表示");
            let host = config.host.trim().trim_end_matches('/');
            let host = if host.is_empty() {
                hrmonitor::DEFAULT_HOST
            } else {
                host
            };
            let settings = if host.contains("://") {
                format!("{host}/settings")
            } else {
                format!("https://{host}/settings")
            };
            ui.hyperlink_to("トークンを発行", settings);
        });
        if self.worker.is_some() {
            ui.weak("HRMonitor の設定の変更は再接続後に反映されます");
        }
    }

    fn token_ui(&mut self, ui: &mut egui::Ui) {
        ui.strong("Pulsoid トークン");
        ui.add(
            egui::TextEdit::singleline(&mut self.config.token)
                .password(!self.show_token)
                .desired_width(f32::INFINITY),
        );
        ui.horizontal(|ui| {
            ui.checkbox(&mut self.show_token, "表示");
            ui.hyperlink_to("トークンを発行", TOKEN_PAGE);
        });
        if self.worker.is_some() {
            ui.weak("トークンの変更は再接続後に反映されます");
        }
    }

    fn ports_ui(&mut self, ui: &mut egui::Ui) {
        ui.strong("OSC 送信先ポート (127.0.0.1)");
        let ports = &mut self.config.osc.ports;
        let mut remove = None;
        for (i, port) in ports.iter().enumerate() {
            ui.horizontal(|ui| {
                ui.monospace(format!("{port:>5}"));
                if ui.button("削除").clicked() {
                    remove = Some(i);
                }
            });
        }
        if let Some(i) = remove {
            ports.remove(i);
        }
        if ports.is_empty() {
            ui.weak("送信先がありません");
        }

        let parsed = self.new_port.trim().parse::<u16>().ok();
        let valid = parsed.filter(|p| *p != 0 && !ports.contains(p));
        ui.horizontal(|ui| {
            let edit = ui.add(
                egui::TextEdit::singleline(&mut self.new_port)
                    .hint_text("例: 9010")
                    .desired_width(80.0),
            );
            let enter = edit.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
            let clicked = ui
                .add_enabled(valid.is_some(), egui::Button::new("追加"))
                .on_disabled_hover_text("1〜65535 の未登録のポートを入力してください")
                .clicked();
            if (enter || clicked)
                && let Some(port) = valid
            {
                ports.push(port);
                self.new_port.clear();
            }
        });
    }

    fn params_ui(&mut self, ui: &mut egui::Ui) {
        egui::CollapsingHeader::new("追加のアバターパラメーター").show(ui, |ui| {
            ui.weak("名前を入力した項目だけ送信します");
            let extra = &mut self.config.osc.extra_params;
            egui::Grid::new("params").num_columns(2).show(ui, |ui| {
                for (label, name) in [
                    ("Int (0〜255)", &mut extra.int),
                    ("Float (0〜1)", &mut extra.percent),
                    ("Float (-1〜1)", &mut extra.full_percent),
                    ("Bool (受信中)", &mut extra.connected),
                ] {
                    ui.label(label);
                    ui.text_edit_singleline(name);
                    ui.end_row();
                }
            });
        });
    }
}

impl App {
    fn autostart_ui(&mut self, ui: &mut egui::Ui) {
        self.receive_autostart_job();
        ui.strong("自動起動");
        let busy = self.autostart_job.is_some();
        let mut selected = self.config.autostart;
        ui.add_enabled_ui(!busy, |ui| {
            ui.radio_value(&mut selected, Autostart::Off, "オフ");
            ui.radio_value(&mut selected, Autostart::Login, "ログイン時に起動");
            ui.add_enabled_ui(autostart::STEAMVR_SUPPORTED, |ui| {
                ui.radio_value(&mut selected, Autostart::SteamVr, "SteamVR と同時に起動")
                    .on_disabled_hover_text("この OS の SteamVR には対応していません");
            });
        });
        if selected != self.config.autostart {
            self.switch_autostart(ui.ctx(), selected);
        }
        if busy {
            ui.weak("設定中…");
        } else if let Some(e) = &self.autostart_error {
            ui.colored_label(ui.visuals().error_fg_color, e);
        }
        ui.weak("自動起動したときは、設定がそろっていれば自動で接続します");
        if autostart::STEAMVR_SUPPORTED {
            ui.weak(
                "SteamVR の登録・解除のときに SteamVR が起動することがあります。\
                 SteamVR の設定の「起動時のオーバーレイアプリ」でも切り替えられます",
            );
        }
    }

    /// SteamVR の登録は時間がかかるので、画面を止めないよう別のスレッドで行う。
    fn switch_autostart(&mut self, ctx: &egui::Context, to: Autostart) {
        let from = self.autostart_applied;
        self.config.autostart = to;
        self.autostart_error = None;
        let (tx, rx) = mpsc::channel();
        let ctx = ctx.clone();
        self.runtime.spawn_blocking(move || {
            let _ = tx.send(autostart::switch(from, to));
            ctx.request_repaint();
        });
        self.autostart_job = Some(rx);
    }

    fn receive_autostart_job(&mut self) {
        let Some(rx) = &self.autostart_job else {
            return;
        };
        let result = match rx.try_recv() {
            Ok(result) => result,
            Err(mpsc::TryRecvError::Empty) => return,
            Err(mpsc::TryRecvError::Disconnected) => Err((
                self.autostart_applied,
                "自動起動の設定に失敗しました".into(),
            )),
        };
        self.autostart_job = None;
        match result {
            Ok(()) => self.autostart_applied = self.config.autostart,
            Err((actual, e)) => {
                self.autostart_applied = actual;
                self.config.autostart = actual;
                self.autostart_error = Some(e);
            }
        }
    }
}

impl eframe::App for App {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        egui::CentralPanel::default().show(ui, |ui| {
            egui::ScrollArea::vertical()
                .auto_shrink(false)
                .show(ui, |ui| {
                    self.status_ui(ui);
                    ui.separator();
                    self.source_ui(ui);
                    ui.separator();
                    self.ports_ui(ui);
                    ui.separator();
                    self.params_ui(ui);
                    ui.separator();
                    self.autostart_ui(ui);
                });
        });

        if std::mem::take(&mut self.auto_connect) && self.not_ready().is_none() {
            let ctx = ui.ctx().clone();
            self.start(&ctx);
        }

        // 入力途中の値を送信・保存しないよう、編集が終わってから反映する。
        if self.config != self.saved && !ui.ctx().egui_wants_keyboard_input() {
            if let Some(worker) = &self.worker {
                worker.set_osc(self.config.osc.clone());
            }
            self.save();
        }
    }

    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        self.save();
        if let Some(worker) = self.worker.take() {
            // 心拍数なし (0) の送信と切断を待つ。応答しない心拍計などで長引くなら待ちきらずに終了する。
            let _ = self
                .runtime
                .block_on(tokio::time::timeout(Duration::from_secs(3), worker.stop()));
        }
    }
}
