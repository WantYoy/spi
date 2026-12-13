// Windows Release 编译时隐藏黑框控制台，双击直接弹出 GUI 窗口
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use eframe::egui;
use inspector_core::{
    launcher::{pick_free_port, spawn_system_browser, LaunchEngine},
    recorder::{run_cdp_recorder, RecorderCmd},
    store::{new_shared_store, SharedStore},
};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;

#[derive(PartialEq, Eq)]
enum DetailTab {
    Overview,
    ResponseBody,
    Initiator,
    StorageAndCookies,
}

struct InspectorGuiApp {
    rt: tokio::runtime::Runtime,
    store: SharedStore,

    // 控制参数
    url_input: String,
    engine: LaunchEngine,
    profile_dir: PathBuf,

    // 运行时句柄
    cmd_tx: Option<mpsc::Sender<RecorderCmd>>,
    system_child: Option<std::process::Child>,

    // 搜索 / 过滤 / 选中状态
    search_query: String,
    only_xhr: bool,
    hide_static: bool,
    selected_id: Option<String>,
    detail_tab: DetailTab,
}

impl InspectorGuiApp {
    fn new(cc: &eframe::CreationContext<'_>) -> Self {
        // 加载 Windows 系统微软雅黑，确保中文界面和中文接口数据正常显示
        load_cjk_font(&cc.egui_ctx);

        Self {
            rt: tokio::runtime::Runtime::new().expect("创建 Tokio Runtime 失败"),
            store: new_shared_store(),
            url_input: "https://example.com".into(),
            engine: LaunchEngine::SystemNormal,
            profile_dir: PathBuf::from("./browser_profile"),
            cmd_tx: None,
            system_child: None,
            search_query: String::new(),
            only_xhr: false,
            hide_static: true,
            selected_id: None,
            detail_tab: DetailTab::Overview,
        }
    }

    fn start_session(&mut self, ctx: &egui::Context) {
        self.stop_session();

        let port = pick_free_port(0);
        let (cmd_tx, cmd_rx) = mpsc::channel::<RecorderCmd>(16);

        let launch_res: Result<(), String> = match self.engine {
            LaunchEngine::SystemNormal | LaunchEngine::SystemApp => {
                let app_mode = self.engine == LaunchEngine::SystemApp;
                match spawn_system_browser(&self.url_input, port, &self.profile_dir, app_mode, None)
                {
                    Ok(child) => {
                        self.system_child = Some(child);
                        Ok(())
                    }
                    Err(e) => Err(e.to_string()),
                }
            }
            #[cfg(target_os = "windows")]
            LaunchEngine::WindowsEmbedded => {
                let tx_close = cmd_tx.clone();
                inspector_core::launcher::spawn_windows_embedded_thread(
                    self.url_input.clone(),
                    port,
                    self.profile_dir.clone(),
                    Some(Box::new(move || {
                        let _ = tx_close.blocking_send(RecorderCmd::Stop);
                    })),
                );
                Ok(())
            }
        };

        if let Err(err) = launch_res {
            self.store.write().unwrap().status_text = format!("启动失败: {err}");
            return;
        }

        self.cmd_tx = Some(cmd_tx);
        let store = self.store.clone();
        let ctx_repaint = ctx.clone();
        let on_update = Arc::new(move || ctx_repaint.request_repaint());

        self.rt.spawn(async move {
            if let Err(e) = run_cdp_recorder(port, store.clone(), cmd_rx, Some(on_update)).await {
                store.write().unwrap().status_text = format!("CDP 错误: {e}");
            }
        });
    }

    fn stop_session(&mut self) {
        if let Some(tx) = self.cmd_tx.take() {
            let _ = tx.try_send(RecorderCmd::Stop);
        }
        if let Some(mut child) = self.system_child.take() {
            let _ = child.kill();
        }
    }

    fn export_dialog(&mut self) {
        // 先触发一次后台快照（若仍在录制中）
        if let Some(tx) = &self.cmd_tx {
            let _ = tx.try_send(RecorderCmd::SnapshotNow);
        }
        if let Some(path) = rfd::FileDialog::new()
            .set_file_name("session_dump.json")
            .add_filter("JSON", &["json"])
            .save_file()
        {
            let res = self.store.read().unwrap().export_to_file(&path);
            let mut w = self.store.write().unwrap();
            match res {
                Ok(_) => {
                    w.status_text = format!(
                        "已导出 {} 条记录 -> {}",
                        w.network.len(),
                        path.display()
                    );
                }
                Err(e) => w.status_text = format!("导出失败: {e}"),
            }
        }
    }
}

impl Drop for InspectorGuiApp {
    fn drop(&mut self) {
        self.stop_session();
    }
}

impl eframe::App for InspectorGuiApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();

        // === 1. 顶部工具栏 ===
        egui::Panel::top("top_controls").show(ui, |ui| {
            ui.add_space(4.0);
            ui.horizontal(|ui| {
                ui.label("URL:");
                ui.add(
                    egui::TextEdit::singleline(&mut self.url_input)
                        .desired_width(320.0)
                        .hint_text("https://..."),
                );

                egui::ComboBox::from_id_salt("engine_select")
                    .selected_text(match self.engine {
                        LaunchEngine::SystemNormal => "系统 Chrome/Edge",
                        LaunchEngine::SystemApp => "系统 Chrome (--app)",
                        #[cfg(target_os = "windows")]
                        LaunchEngine::WindowsEmbedded => "Windows 内置 WebView2",
                    })
                    .show_ui(ui, |ui| {
                        ui.selectable_value(
                            &mut self.engine,
                            LaunchEngine::SystemNormal,
                            "系统 Chrome/Edge",
                        );
                        ui.selectable_value(
                            &mut self.engine,
                            LaunchEngine::SystemApp,
                            "系统 Chrome (--app)",
                        );
                        #[cfg(target_os = "windows")]
                        ui.selectable_value(
                            &mut self.engine,
                            LaunchEngine::WindowsEmbedded,
                            "Windows 内置 WebView2",
                        );
                    });

                let is_rec = self.store.read().unwrap().is_recording;
                if !is_rec {
                    if ui.button("▶ 启动录制").clicked() {
                        self.start_session(&ctx);
                    }
                } else {
                    if ui.button("⏹ 停止").clicked() {
                        self.stop_session();
                    }
                    if ui.button("🔄 抓 Cookie/LS").clicked() {
                        if let Some(tx) = &self.cmd_tx {
                            let _ = tx.try_send(RecorderCmd::SnapshotNow);
                        }
                    }
                }

                if ui.button("💾 导出 JSON").clicked() {
                    self.export_dialog();
                }

                ui.separator();
                let status = self.store.read().unwrap().status_text.clone();
                ui.label(egui::RichText::new(status).weak());
            });

            ui.separator();

            // === 第二行：搜索过滤与无关记录清理 ===
            ui.horizontal(|ui| {
                ui.label("🔍 搜索:");
                ui.add(
                    egui::TextEdit::singleline(&mut self.search_query)
                        .desired_width(240.0)
                        .hint_text("匹配 URL / Method / 状态码 / Body"),
                );

                ui.checkbox(&mut self.only_xhr, "仅 XHR/Fetch");
                ui.checkbox(&mut self.hide_static, "隐藏静态资源");

                ui.separator();

                if ui
                    .button("🧹 删静态资源")
                    .on_hover_text("从内存中彻底删除图片/字体/CSS记录")
                    .clicked()
                {
                    self.store.write().unwrap().remove_static_assets();
                }

                if ui
                    .button("✂ 仅保留命中项")
                    .on_hover_text("删除当前未显示的所有无关请求")
                    .clicked()
                {
                    self.store.write().unwrap().keep_only_matching(
                        &self.search_query,
                        self.only_xhr,
                        self.hide_static,
                    );
                }

                if ui.button("🗑 清空全部").clicked() {
                    self.store.write().unwrap().clear_all();
                    self.selected_id = None;
                }
            });
            ui.add_space(4.0);
        });

        // === 2. 左侧请求列表（带单条删除按钮） ===
        let mut to_delete: Option<String> = None;

        egui::Panel::left("request_list_panel")
            .default_size(520.0)
            .resizable(true)
            .show(ui, |ui| {
                let (total, filtered): (usize, Vec<_>) = {
                    let s = self.store.read().unwrap();
                    let list = s
                        .network
                        .iter()
                        .filter(|r| {
                            r.matches_query(&self.search_query)
                                && (!self.only_xhr
                                    || matches!(r.resource_type.as_str(), "XHR" | "Fetch"))
                                && (!self.hide_static || !r.is_static_asset())
                        })
                        .cloned()
                        .collect();
                    (s.network.len(), list)
                };

                ui.label(format!("网络请求：显示 {} / 总计 {}", filtered.len(), total));
                ui.separator();

                egui::ScrollArea::vertical()
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        for rec in &filtered {
                            let is_selected =
                                self.selected_id.as_deref() == Some(rec.request_id.as_str());

                            ui.horizontal(|ui| {
                                // 单条删除按钮
                                if ui
                                    .small_button("×")
                                    .on_hover_text("移除这条无关请求")
                                    .clicked()
                                {
                                    to_delete = Some(rec.request_id.clone());
                                }

                                // Method 标签着色
                                let method_color = match rec.method.as_str() {
                                    "POST" => egui::Color32::from_rgb(230, 160, 50),
                                    "GET" => egui::Color32::from_rgb(80, 180, 120),
                                    _ => egui::Color32::LIGHT_BLUE,
                                };
                                ui.colored_label(method_color, format!("{:<4}", rec.method));

                                // 状态码
                                let status_str = rec
                                    .status
                                    .map(|s| s.to_string())
                                    .unwrap_or_else(|| "...".into());
                                ui.monospace(format!("{status_str:>3}"));

                                // 可点击的 URL 行
                                if ui
                                    .selectable_label(is_selected, &rec.url)
                                    .clicked()
                                {
                                    self.selected_id = Some(rec.request_id.clone());
                                }
                            });
                        }
                    });
            });

        if let Some(id) = to_delete {
            self.store.write().unwrap().remove_request(&id);
            if self.selected_id.as_deref() == Some(id.as_str()) {
                self.selected_id = None;
            }
        }

        // === 3. 右侧详情检查面板 ===
        egui::CentralPanel::default().show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.selectable_value(&mut self.detail_tab, DetailTab::Overview, "Headers & POST");
                ui.selectable_value(
                    &mut self.detail_tab,
                    DetailTab::ResponseBody,
                    "Response Body",
                );
                ui.selectable_value(
                    &mut self.detail_tab,
                    DetailTab::Initiator,
                    "JS 调用栈",
                );
                ui.selectable_value(
                    &mut self.detail_tab,
                    DetailTab::StorageAndCookies,
                    "Storage / Cookies / WS",
                );
            });
            ui.separator();

            let s = self.store.read().unwrap();
            let selected = self
                .selected_id
                .as_deref()
                .and_then(|id| s.network.iter().find(|r| r.request_id == id));

            egui::ScrollArea::both()
                .auto_shrink([false, false])
                .show(ui, |ui| match self.detail_tab {
                    DetailTab::Overview => {
                        if let Some(rec) = selected {
                            ui.heading(format!("{} {}", rec.method, rec.url));
                            ui.label(format!(
                                "状态码: {:?} | 类型: {} | MIME: {:?}",
                                rec.status, rec.resource_type, rec.mime_type
                            ));
                            ui.separator();

                            ui.strong("Request Headers:");
                            let req_h = serde_json::to_string_pretty(&rec.request_headers)
                                .unwrap_or_default();
                            show_readonly_code(ui, &req_h);

                            if let Some(post) = &rec.post_data {
                                ui.add_space(8.0);
                                ui.strong("POST Data:");
                                show_readonly_code(ui, &pretty_json_if_possible(post));
                            }

                            if let Some(resp_h) = &rec.response_headers {
                                ui.add_space(8.0);
                                ui.strong("Response Headers:");
                                let txt =
                                    serde_json::to_string_pretty(resp_h).unwrap_or_default();
                                show_readonly_code(ui, &txt);
                            }
                        } else {
                            ui.label("请在左侧选择一条网络请求");
                        }
                    }
                    DetailTab::ResponseBody => {
                        if let Some(rec) = selected {
                            if let Some(body) = &rec.response_body {
                                if rec.is_base64_body {
                                    ui.label("[Base64 编码二进制内容]");
                                    show_readonly_code(ui, body);
                                } else {
                                    show_readonly_code(ui, &pretty_json_if_possible(body));
                                }
                            } else {
                                ui.label("暂无响应体（尚未加载完成或无 Body）");
                            }
                        } else {
                            ui.label("请在左侧选择一条网络请求");
                        }
                    }
                    DetailTab::Initiator => {
                        if let Some(rec) = selected {
                            let txt =
                                serde_json::to_string_pretty(&rec.initiator).unwrap_or_default();
                            show_readonly_code(ui, &txt);
                        } else {
                            ui.label("请在左侧选择一条网络请求");
                        }
                    }
                    DetailTab::StorageAndCookies => {
                        ui.strong("localStorage 实时镜像:");
                        let ls = serde_json::to_string_pretty(&s.mirrored_local_storage)
                            .unwrap_or_default();
                        show_readonly_code(ui, &ls);

                        ui.add_space(8.0);
                        ui.strong(format!("Storage 变更时间线 ({} 条):", s.storage_timeline.len()));
                        let tl = serde_json::to_string_pretty(&s.storage_timeline)
                            .unwrap_or_default();
                        show_readonly_code(ui, &tl);

                        ui.add_space(8.0);
                        ui.strong("最近一次抓取的 Cookies (含 HttpOnly):");
                        let ck =
                            serde_json::to_string_pretty(&s.final_cookies).unwrap_or_default();
                        show_readonly_code(ui, &ck);

                        ui.add_space(8.0);
                        ui.strong(format!("WebSocket 帧 ({} 条):", s.websocket_frames.len()));
                        let ws = serde_json::to_string_pretty(&s.websocket_frames)
                            .unwrap_or_default();
                        show_readonly_code(ui, &ws);
                    }
                });
        });
    }
}

fn pretty_json_if_possible(raw: &str) -> String {
    serde_json::from_str::<serde_json::Value>(raw)
        .and_then(|v| serde_json::to_string_pretty(&v))
        .unwrap_or_else(|_| raw.to_string())
}

fn show_readonly_code(ui: &mut egui::Ui, content: &str) {
    let mut text = content;
    ui.add(
        egui::TextEdit::multiline(&mut text)
            .code_editor()
            .desired_width(f32::INFINITY),
    );
}

fn load_cjk_font(ctx: &egui::Context) {
    #[cfg(target_os = "windows")]
    let font_path = r"C:\Windows\Fonts\msyh.ttc";
    #[cfg(target_os = "macos")]
    let font_path = "/System/Library/Fonts/PingFang.ttc";
    #[cfg(target_os = "linux")]
    let font_path = "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc";

    if let Ok(bytes) = std::fs::read(font_path) {
        let mut fonts = egui::FontDefinitions::default();
        fonts.font_data.insert(
            "cjk".into(),
            Arc::new(egui::FontData::from_owned(bytes)),
        );
        fonts
            .families
            .entry(egui::FontFamily::Proportional)
            .or_default()
            .insert(0, "cjk".into());
        fonts
            .families
            .entry(egui::FontFamily::Monospace)
            .or_default()
            .push("cjk".into());
        ctx.set_fonts(fonts);
    }
}

fn main() -> eframe::Result<()> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1280.0, 800.0])
            .with_title("CDP 浏览器抓包与逆向分析工具"),
        ..Default::default()
    };

    eframe::run_native(
        "cdp-gui",
        options,
        Box::new(|cc| Ok(Box::new(InspectorGuiApp::new(cc)))),
    )
}
