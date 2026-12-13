#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use eframe::egui;
use inspector_core::{
    launcher::{pick_free_port, spawn_system_browser, LaunchEngine},
    recorder::{run_cdp_recorder, RecorderCmd},
    store::{new_shared_store, NetworkRecord, SharedStore},
};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;

// === 现代暗色 DevTools 配色表 ===
const BG_APP: egui::Color32 = egui::Color32::from_rgb(18, 20, 26);
const BG_PANEL: egui::Color32 = egui::Color32::from_rgb(24, 27, 35);
const BG_CARD: egui::Color32 = egui::Color32::from_rgb(31, 35, 46);
const BG_ROW_ALT: egui::Color32 = egui::Color32::from_rgb(27, 30, 39);
const BG_ROW_HOVER: egui::Color32 = egui::Color32::from_rgb(38, 44, 58);
const BG_ROW_SELECTED: egui::Color32 = egui::Color32::from_rgb(34, 54, 86);
const BORDER_SUBTLE: egui::Color32 = egui::Color32::from_rgb(46, 52, 68);
const ACCENT_BLUE: egui::Color32 = egui::Color32::from_rgb(59, 130, 246);
const ACCENT_GREEN: egui::Color32 = egui::Color32::from_rgb(52, 211, 153);
const ACCENT_ORANGE: egui::Color32 = egui::Color32::from_rgb(251, 191, 36);
const ACCENT_RED: egui::Color32 = egui::Color32::from_rgb(248, 113, 113);
const TEXT_MUTED: egui::Color32 = egui::Color32::from_rgb(148, 163, 184);
const TEXT_BRIGHT: egui::Color32 = egui::Color32::from_rgb(236, 240, 248);

#[derive(PartialEq, Eq, Clone, Copy)]
enum DetailTab {
    Headers,
    Payload,
    Response,
    Initiator,
    Storage,
}

#[derive(PartialEq, Eq, Clone, Copy)]
enum StorageSubTab {
    LocalStorage,
    Cookies,
    Timeline,
    WebSocket,
}

enum ContextAction {
    DeleteSeq(u64),
    DeleteHost(String),
    KeepOnlyHost(String),
    CopyText(String, String),
}

struct InspectorGuiApp {
    rt: tokio::runtime::Runtime,
    store: SharedStore,

    url_input: String,
    engine: LaunchEngine,
    profile_dir: PathBuf,

    cmd_tx: Option<mpsc::Sender<RecorderCmd>>,
    browser_child: Option<std::process::Child>,

    search_query: String,
    only_xhr: bool,
    hide_static: bool,
    selected_seq: Option<u64>,
    detail_tab: DetailTab,
    storage_sub_tab: StorageSubTab,
}

impl InspectorGuiApp {
    fn new(cc: &eframe::CreationContext<'_>) -> Self {
        load_cjk_font(&cc.egui_ctx);
        apply_modern_dark_theme(&cc.egui_ctx);

        Self {
            rt: tokio::runtime::Runtime::new().expect("创建 Tokio Runtime 失败"),
            store: new_shared_store(),
            url_input: "https://example.com".into(),
            engine: LaunchEngine::SystemNormal,
            profile_dir: PathBuf::from("./browser_profile"),
            cmd_tx: None,
            browser_child: None,
            search_query: String::new(),
            only_xhr: false,
            hide_static: true,
            selected_seq: None,
            detail_tab: DetailTab::Headers,
            storage_sub_tab: StorageSubTab::LocalStorage,
        }
    }

    fn start_session(&mut self, ctx: &egui::Context) {
        self.stop_session();

        let url = self.url_input.trim().to_string();
        if url.is_empty() {
            self.store.write().unwrap().status_text = "请输入目标 URL".into();
            return;
        }

        let port = pick_free_port(0);
        let (cmd_tx, cmd_rx) = mpsc::channel::<RecorderCmd>(16);

        let child_res = match self.engine {
            LaunchEngine::SystemNormal => {
                spawn_system_browser(&url, port, &self.profile_dir, false, None)
            }
            LaunchEngine::SystemApp => {
                spawn_system_browser(&url, port, &self.profile_dir, true, None)
            }
            #[cfg(target_os = "windows")]
            LaunchEngine::WindowsEmbedded => {
                // 使用独立子目录避免与系统 Chrome 锁文件冲突
                let wv_profile = self.profile_dir.join("webview2");
                inspector_core::launcher::spawn_windows_embedded_process(&url, port, &wv_profile)
            }
        };

        match child_res {
            Ok(child) => {
                self.browser_child = Some(child);
            }
            Err(err) => {
                self.store.write().unwrap().status_text = format!("启动失败: {err}");
                return;
            }
        }

        self.cmd_tx = Some(cmd_tx);
        let store = self.store.clone();
        let ctx_repaint = ctx.clone();
        let ctx_err = ctx.clone();
        let on_update = Arc::new(move || ctx_repaint.request_repaint());

        self.rt.spawn(async move {
            if let Err(e) = run_cdp_recorder(port, store.clone(), cmd_rx, Some(on_update)).await {
                let mut w = store.write().unwrap();
                w.is_recording = false;
                w.status_text = format!("CDP 错误: {e}");
                ctx_err.request_repaint();
            }
        });
    }

    fn stop_session(&mut self) {
        if let Some(tx) = self.cmd_tx.take() {
            let _ = tx.try_send(RecorderCmd::Stop);
        }
        if let Some(mut child) = self.browser_child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// 检查浏览器进程是否已由用户主动关闭，若是则自动清理句柄并停止录制
    fn poll_browser_process(&mut self, ctx: &egui::Context) {
        let mut exited = false;
        if let Some(child) = self.browser_child.as_mut() {
            if let Ok(Some(_status)) = child.try_wait() {
                exited = true;
            }
        }
        if exited {
            self.browser_child = None;
            if let Some(tx) = self.cmd_tx.take() {
                let _ = tx.try_send(RecorderCmd::Stop);
            }
            let mut w = self.store.write().unwrap();
            if w.is_recording {
                w.is_recording = false;
                w.status_text = "浏览器已关闭，录制自动停止（可继续筛选/导出）".into();
            }
            ctx.request_repaint();
        }
    }

    fn export_dialog(&mut self) {
        if let Some(tx) = &self.cmd_tx {
            let _ = tx.try_send(RecorderCmd::SnapshotNow);
        }
        if let Some(path) = rfd::FileDialog::new()
            .set_file_name("session_dump.json")
            .add_filter("JSON 数据包", &["json"])
            .save_file()
        {
            let res = self.store.read().unwrap().export_to_file(&path);
            let mut w = self.store.write().unwrap();
            match res {
                Ok(_) => {
                    w.status_text = format!(
                        "已导出 {} 条请求 -> {}",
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

        // 实时检测系统 Chrome / WebView2 是否已被用户关掉
        self.poll_browser_process(&ctx);

        // 录制期间低频定时检查子进程退出，保证关浏览器后 0.5 秒内 UI 自动切回空闲态
        if self.browser_child.is_some() {
            ctx.request_repaint_after(std::time::Duration::from_millis(500));
        }

        let (is_rec, status_text, total_count) = {
            let s = self.store.read().unwrap();
            (s.is_recording, s.status_text.clone(), s.network.len())
        };

        // ==========================================================
        // 1. 顶部工具栏（主控栏 + 搜索过滤栏）
        // ==========================================================
        egui::Panel::top("top_controls")
            .frame(
                egui::Frame::NONE
                    .fill(BG_PANEL)
                    .inner_margin(egui::Margin::symmetric(14, 10))
                    .stroke(egui::Stroke::new(1.0, BORDER_SUBTLE)),
            )
            .show(ui, |ui| {
                // 第一行：URL + 引擎 + 录制控制 + 导出
                ui.horizontal(|ui| {
                    // 状态指示灯
                    let dot_color = if is_rec { ACCENT_GREEN } else { TEXT_MUTED };
                    ui.label(egui::RichText::new("●").color(dot_color).size(13.0));

                    ui.add(
                        egui::TextEdit::singleline(&mut self.url_input)
                            .desired_width(340.0)
                            .hint_text("输入目标网址，例如 https://example.com"),
                    );

                    egui::ComboBox::from_id_salt("engine_select")
                        .width(175.0)
                        .selected_text(match self.engine {
                            LaunchEngine::SystemNormal => "系统 Chrome / Edge",
                            LaunchEngine::SystemApp => "系统 Chrome (--app)",
                            #[cfg(target_os = "windows")]
                            LaunchEngine::WindowsEmbedded => "Windows 内置 WebView2",
                        })
                        .show_ui(ui, |ui| {
                            ui.selectable_value(
                                &mut self.engine,
                                LaunchEngine::SystemNormal,
                                "系统 Chrome / Edge",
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

                    if !is_rec && self.browser_child.is_none() {
                        let start_btn = egui::Button::new(
                            egui::RichText::new("▶ 开始录制")
                                .color(egui::Color32::WHITE)
                                .strong(),
                        )
                        .fill(ACCENT_BLUE);
                        if ui.add(start_btn).clicked() {
                            self.start_session(&ctx);
                        }
                    } else {
                        let stop_btn = egui::Button::new(
                            egui::RichText::new("⏹ 停止录制")
                                .color(egui::Color32::WHITE)
                                .strong(),
                        )
                        .fill(egui::Color32::from_rgb(200, 62, 62));
                        if ui.add(stop_btn).clicked() {
                            self.stop_session();
                        }

                        if ui
                            .button("🔄 刷新 Cookie/LS")
                            .on_hover_text("立即从存活页面同步最新 Cookies 和 localStorage")
                            .clicked()
                        {
                            if let Some(tx) = &self.cmd_tx {
                                let _ = tx.try_send(RecorderCmd::SnapshotNow);
                            }
                        }
                    }

                    if ui.button("💾 导出 JSON").clicked() {
                        self.export_dialog();
                    }

                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        ui.label(
                            egui::RichText::new(status_text)
                                .color(if is_rec { ACCENT_GREEN } else { TEXT_MUTED })
                                .size(12.5),
                        );
                    });
                });

                ui.add_space(8.0);

                // 第二行：搜索 + 过滤 + 批量精简工具
                ui.horizontal(|ui| {
                    ui.add(
                        egui::TextEdit::singleline(&mut self.search_query)
                            .desired_width(280.0)
                            .hint_text("🔍 搜索 #ID / URL / Method / 状态码 / Body"),
                    );
                    if !self.search_query.is_empty() && ui.small_button("清除").clicked() {
                        self.search_query.clear();
                    }

                    ui.add_space(6.0);
                    ui.checkbox(&mut self.only_xhr, "仅 XHR/Fetch");
                    ui.checkbox(&mut self.hide_static, "隐藏静态资源");

                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("🗑 清空").clicked() {
                            self.store.write().unwrap().clear_all();
                            self.selected_seq = None;
                        }
                        if ui
                            .button("✂ 仅保留命中")
                            .on_hover_text("彻底删除当前未匹配搜索/过滤条件的所有无关请求")
                            .clicked()
                        {
                            self.store.write().unwrap().keep_only_matching(
                                &self.search_query,
                                self.only_xhr,
                                self.hide_static,
                            );
                        }
                        if ui
                            .button("🧹 删静态资源")
                            .on_hover_text("从内存中移除图片/字体/CSS记录")
                            .clicked()
                        {
                            self.store.write().unwrap().remove_static_assets();
                        }
                    });
                });
            });

        // ==========================================================
        // 2. 左侧请求列表面板（带 #ID、严格截断防挤爆、右键菜单）
        // ==========================================================
        let mut pending_action: Option<ContextAction> = None;

        egui::Panel::left("request_list_panel")
            .default_size(520.0)
            .min_size(340.0)
            .max_size(780.0)
            .resizable(true)
            .frame(
                egui::Frame::NONE
                    .fill(BG_APP)
                    .inner_margin(egui::Margin::same(0))
                    .stroke(egui::Stroke::new(1.0, BORDER_SUBTLE)),
            )
            .show(ui, |ui| {
                let filtered: Vec<NetworkRecord> = {
                    let s = self.store.read().unwrap();
                    s.network
                        .iter()
                        .filter(|r| {
                            r.matches_query(&self.search_query)
                                && (!self.only_xhr
                                    || matches!(r.resource_type.as_str(), "XHR" | "Fetch"))
                                && (!self.hide_static || !r.is_static_asset())
                        })
                        .cloned()
                        .collect()
                };

                // 列表表头栏
                egui::Frame::NONE
                    .fill(BG_CARD)
                    .inner_margin(egui::Margin::symmetric(10, 6))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            ui.add_sized(
                                [44.0, 16.0],
                                egui::Label::new(
                                    egui::RichText::new("ID").color(TEXT_MUTED).strong().size(11.5),
                                ),
                            );
                            ui.add_sized(
                                [52.0, 16.0],
                                egui::Label::new(
                                    egui::RichText::new("方法").color(TEXT_MUTED).strong().size(11.5),
                                ),
                            );
                            ui.add_sized(
                                [42.0, 16.0],
                                egui::Label::new(
                                    egui::RichText::new("状态").color(TEXT_MUTED).strong().size(11.5),
                                ),
                            );
                            ui.add_sized(
                                [44.0, 16.0],
                                egui::Label::new(
                                    egui::RichText::new("类型").color(TEXT_MUTED).strong().size(11.5),
                                ),
                            );
                            ui.label(
                                egui::RichText::new(format!(
                                    "请求路径  ({} / {} 条 · 右键行可操作)",
                                    filtered.len(),
                                    total_count
                                ))
                                .color(TEXT_MUTED)
                                .strong()
                                .size(11.5),
                            );
                        });
                    });

                // 垂直滚动列表（禁用横向扩展，确保绝不挤占右侧详情栏）
                egui::ScrollArea::vertical()
                    .id_salt("req_list_scroll")
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        ui.spacing_mut().item_spacing.y = 0.0;

                        if filtered.is_empty() {
                            ui.add_space(40.0);
                            ui.vertical_centered(|ui| {
                                ui.label(
                                    egui::RichText::new("暂无网络请求")
                                        .color(TEXT_MUTED)
                                        .size(14.0),
                                );
                                ui.add_space(4.0);
                                ui.label(
                                    egui::RichText::new("点击左上角「▶ 开始录制」启动浏览器抓包")
                                        .color(TEXT_MUTED)
                                        .size(12.0),
                                );
                            });
                            return;
                        }

                        let row_w = ui.available_width().max(260.0);

                        for (idx, rec) in filtered.iter().enumerate() {
                            let is_selected = self.selected_seq == Some(rec.seq);
                            let (rect, response) = ui.allocate_exact_size(
                                egui::vec2(row_w, 30.0),
                                egui::Sense::click(),
                            );

                            // 左键选中，右键同时也选中该行
                            if response.clicked() || response.secondary_clicked() {
                                self.selected_seq = Some(rec.seq);
                            }

                            // 绘制行背景（选中 / 悬停 / 斑马纹）
                            let bg = if is_selected {
                                BG_ROW_SELECTED
                            } else if response.hovered() {
                                BG_ROW_HOVER
                            } else if idx % 2 == 1 {
                                BG_ROW_ALT
                            } else {
                                BG_APP
                            };
                            ui.painter().rect_filled(rect, 0.0, bg);

                            // 选中行左侧蓝色高亮指示条
                            if is_selected {
                                let bar = egui::Rect::from_min_size(
                                    rect.min,
                                    egui::vec2(3.0, rect.height()),
                                );
                                ui.painter().rect_filled(bar, 0.0, ACCENT_BLUE);
                            }

                            // 行内内容渲染（严格裁剪在 rect 内且不拦截点击）
                            let inner_rect = rect.shrink2(egui::vec2(10.0, 4.0));
                            ui.scope_builder(
                                egui::UiBuilder::new().max_rect(inner_rect),
                                |ui| {
                                    ui.style_mut().interaction.selectable_labels = false;
                                    ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Truncate);

                                    ui.horizontal_centered(|ui| {
                                        // #ID
                                        ui.add_sized(
                                            [44.0, 20.0],
                                            egui::Label::new(
                                                egui::RichText::new(format!("#{}", rec.seq))
                                                    .monospace()
                                                    .color(TEXT_MUTED)
                                                    .size(11.5),
                                            ),
                                        );

                                        // Method 彩色标签
                                        let m_color = method_color(&rec.method);
                                        ui.add_sized(
                                            [52.0, 20.0],
                                            egui::Label::new(
                                                egui::RichText::new(&rec.method)
                                                    .monospace()
                                                    .strong()
                                                    .color(m_color)
                                                    .size(11.5),
                                            ),
                                        );

                                        // Status 状态码
                                        let (st_text, st_color) = status_badge(rec.status);
                                        ui.add_sized(
                                            [42.0, 20.0],
                                            egui::Label::new(
                                                egui::RichText::new(st_text)
                                                    .monospace()
                                                    .color(st_color)
                                                    .size(11.5),
                                            ),
                                        );

                                        // 类型
                                        ui.add_sized(
                                            [44.0, 20.0],
                                            egui::Label::new(
                                                egui::RichText::new(rec.short_type())
                                                    .color(TEXT_MUTED)
                                                    .size(11.0),
                                            ),
                                        );

                                        // URL（严格单行截断，绝不撑宽面板）
                                        ui.add(
                                            egui::Label::new(
                                                egui::RichText::new(rec.compact_url())
                                                    .color(TEXT_BRIGHT)
                                                    .size(12.0),
                                            )
                                            .truncate(),
                                        );
                                    });
                                },
                            );

                            // 右键菜单（删除、域名批删、复制 URL / cURL / Body）
                            let seq = rec.seq;
                            let host = rec.host();
                            let url_full = rec.url.clone();
                            let curl_cmd = rec.to_curl();
                            let body_opt = rec.response_body.clone();

                            response
                                .on_hover_text(format!("#{seq}  {}\n(右键打开操作菜单)", rec.url))
                                .context_menu(|ui| {
                                    ui.set_min_width(190.0);
                                    ui.label(
                                        egui::RichText::new(format!("请求 #{seq}"))
                                            .color(TEXT_MUTED)
                                            .size(11.5),
                                    );
                                    ui.separator();

                                    if ui
                                        .button(
                                            egui::RichText::new("🗑 删除此条记录")
                                                .color(ACCENT_RED),
                                        )
                                        .clicked()
                                    {
                                        pending_action = Some(ContextAction::DeleteSeq(seq));
                                        ui.close();
                                    }

                                    if !host.is_empty() {
                                        if ui
                                            .button(format!("🚫 删除同域名 ({host})"))
                                            .clicked()
                                        {
                                            pending_action =
                                                Some(ContextAction::DeleteHost(host.clone()));
                                            ui.close();
                                        }
                                        if ui
                                            .button(format!("✂ 仅保留此域名 ({host})"))
                                            .clicked()
                                        {
                                            pending_action =
                                                Some(ContextAction::KeepOnlyHost(host.clone()));
                                            ui.close();
                                        }
                                    }

                                    ui.separator();

                                    if ui.button("📋 复制完整 URL").clicked() {
                                        pending_action = Some(ContextAction::CopyText(
                                            url_full.clone(),
                                            format!("已复制 #{seq} URL"),
                                        ));
                                        ui.close();
                                    }
                                    if ui.button("📋 复制为 cURL").clicked() {
                                        pending_action = Some(ContextAction::CopyText(
                                            curl_cmd.clone(),
                                            format!("已复制 #{seq} 的 cURL 命令"),
                                        ));
                                        ui.close();
                                    }
                                    if let Some(body) = &body_opt {
                                        if ui.button("📋 复制 Response Body").clicked() {
                                            pending_action = Some(ContextAction::CopyText(
                                                body.clone(),
                                                format!("已复制 #{seq} 的响应体"),
                                            ));
                                            ui.close();
                                        }
                                    }
                                });
                        }
                    });
            });

        // 执行右键菜单动作
        if let Some(act) = pending_action {
            match act {
                ContextAction::DeleteSeq(seq) => {
                    self.store.write().unwrap().remove_by_seq(seq);
                    if self.selected_seq == Some(seq) {
                        self.selected_seq = None;
                    }
                }
                ContextAction::DeleteHost(host) => {
                    self.store.write().unwrap().remove_by_host(&host);
                    self.selected_seq = None;
                }
                ContextAction::KeepOnlyHost(host) => {
                    self.store.write().unwrap().keep_only_host(&host);
                }
                ContextAction::CopyText(text, tip) => {
                    ctx.copy_text(text);
                    self.store.write().unwrap().status_text = tip;
                }
            }
        }

        // ==========================================================
        // 3. 右侧详情面板（永远稳定显示）
        // ==========================================================
        egui::CentralPanel::default()
            .frame(
                egui::Frame::NONE
                    .fill(BG_PANEL)
                    .inner_margin(egui::Margin::same(14)),
            )
            .show(ui, |ui| {
                // 克隆当前选中的请求，避免长时间持锁
                let selected_rec: Option<NetworkRecord> = {
                    let s = self.store.read().unwrap();
                    self.selected_seq
                        .and_then(|seq| s.network.iter().find(|r| r.seq == seq).cloned())
                };

                // 顶部 Tab 切换条
                ui.horizontal(|ui| {
                    tab_button(ui, &mut self.detail_tab, DetailTab::Headers, "Headers & 概览");
                    tab_button(ui, &mut self.detail_tab, DetailTab::Payload, "Payload (POST)");
                    tab_button(ui, &mut self.detail_tab, DetailTab::Response, "Response Body");
                    tab_button(ui, &mut self.detail_tab, DetailTab::Initiator, "JS 调用栈");
                    tab_button(
                        ui,
                        &mut self.detail_tab,
                        DetailTab::Storage,
                        "Storage / Cookies / WS",
                    );
                });
                ui.add_space(6.0);
                ui.separator();
                ui.add_space(6.0);

                // 如果是 Storage 全局视图，不依赖选中某条请求，直接展示
                if self.detail_tab == DetailTab::Storage {
                    self.render_storage_panel(ui);
                    return;
                }

                let Some(rec) = selected_rec else {
                    ui.add_space(60.0);
                    ui.vertical_centered(|ui| {
                        ui.label(
                            egui::RichText::new("在左侧点击任意一条网络请求即可查看详情")
                                .color(TEXT_MUTED)
                                .size(14.5),
                        );
                        ui.add_space(6.0);
                        ui.label(
                            egui::RichText::new("提示：右键单击列表项可删除无关记录、按域名批删或复制为 cURL")
                                .color(TEXT_MUTED)
                                .size(12.0),
                        );
                    });
                    return;
                };

                // 请求摘要头部卡片
                egui::Frame::NONE
                    .fill(BG_CARD)
                    .corner_radius(egui::CornerRadius::same(8))
                    .inner_margin(egui::Margin::symmetric(12, 10))
                    .stroke(egui::Stroke::new(1.0, BORDER_SUBTLE))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new(format!("#{}", rec.seq))
                                    .monospace()
                                    .color(TEXT_MUTED)
                                    .strong(),
                            );
                            ui.label(
                                egui::RichText::new(&rec.method)
                                    .monospace()
                                    .strong()
                                    .color(method_color(&rec.method)),
                            );
                            let (st_text, st_color) = status_badge(rec.status);
                            ui.label(
                                egui::RichText::new(st_text)
                                    .monospace()
                                    .strong()
                                    .color(st_color),
                            );
                            if let Some(mime) = &rec.mime_type {
                                ui.label(egui::RichText::new(mime).color(TEXT_MUTED).size(11.5));
                            }

                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    if ui.small_button("📋 复制 cURL").clicked() {
                                        ctx.copy_text(rec.to_curl());
                                        self.store.write().unwrap().status_text =
                                            format!("已复制 #{} 的 cURL", rec.seq);
                                    }
                                    if ui.small_button("📋 复制 URL").clicked() {
                                        ctx.copy_text(rec.url.clone());
                                        self.store.write().unwrap().status_text =
                                            format!("已复制 #{} 的 URL", rec.seq);
                                    }
                                },
                            );
                        });
                        ui.add_space(4.0);
                        let mut url_ro = rec.url.as_str();
                        ui.add(
                            egui::TextEdit::singleline(&mut url_ro)
                                .font(egui::TextStyle::Monospace)
                                .desired_width(f32::INFINITY),
                        );
                    });

                ui.add_space(10.0);

                // 详情内容滚动区
                egui::ScrollArea::vertical()
                    .id_salt(("detail_scroll", rec.seq, self.detail_tab as u8))
                    .auto_shrink([false, false])
                    .show(ui, |ui| match self.detail_tab {
                        DetailTab::Headers => {
                            section_title(ui, "Request Headers");
                            render_kv_table(ui, "req_headers_grid", &rec.request_headers);

                            ui.add_space(14.0);
                            section_title(ui, "Response Headers");
                            if let Some(resp_h) = &rec.response_headers {
                                render_kv_table(ui, "resp_headers_grid", resp_h);
                            } else {
                                ui.label(egui::RichText::new("暂无响应头").color(TEXT_MUTED));
                            }
                        }
                        DetailTab::Payload => {
                            if let Some(post) = &rec.post_data {
                                ui.horizontal(|ui| {
                                    section_title(ui, "POST Payload");
                                    if ui.small_button("📋 复制 Payload").clicked() {
                                        ctx.copy_text(post.clone());
                                    }
                                });
                                show_code_box(ui, &pretty_json_if_possible(post));
                            } else {
                                ui.label(
                                    egui::RichText::new("该请求无 POST Payload 数据")
                                        .color(TEXT_MUTED),
                                );
                            }
                        }
                        DetailTab::Response => {
                            if let Some(body) = &rec.response_body {
                                ui.horizontal(|ui| {
                                    section_title(
                                        ui,
                                        if rec.is_base64_body {
                                            "Response Body (Base64)"
                                        } else {
                                            "Response Body"
                                        },
                                    );
                                    if ui.small_button("📋 复制 Body").clicked() {
                                        ctx.copy_text(body.clone());
                                    }
                                });
                                let formatted = if rec.is_base64_body {
                                    body.clone()
                                } else {
                                    pretty_json_if_possible(body)
                                };
                                show_code_box(ui, &formatted);
                            } else {
                                ui.label(
                                    egui::RichText::new("暂无响应体（可能尚未加载完成、为 204/302 或已跳过）")
                                        .color(TEXT_MUTED),
                                );
                            }
                        }
                        DetailTab::Initiator => {
                            section_title(ui, "JS 调用栈 (Initiator)");
                            let txt =
                                serde_json::to_string_pretty(&rec.initiator).unwrap_or_default();
                            show_code_box(ui, &txt);
                        }
                        DetailTab::Storage => {}
                    });
            });
    }
}

impl InspectorGuiApp {
    fn render_storage_panel(&mut self, ui: &mut egui::Ui) {
        let ctx = ui.ctx().clone();
        ui.horizontal(|ui| {
            ui.selectable_value(
                &mut self.storage_sub_tab,
                StorageSubTab::LocalStorage,
                "localStorage 实时镜像",
            );
            ui.selectable_value(
                &mut self.storage_sub_tab,
                StorageSubTab::Cookies,
                "Cookies (含 HttpOnly)",
            );
            ui.selectable_value(
                &mut self.storage_sub_tab,
                StorageSubTab::Timeline,
                "Storage 变更时间线",
            );
            ui.selectable_value(
                &mut self.storage_sub_tab,
                StorageSubTab::WebSocket,
                "WebSocket 帧",
            );
        });
        ui.add_space(8.0);

        let content = {
            let s = self.store.read().unwrap();
            match self.storage_sub_tab {
                StorageSubTab::LocalStorage => {
                    if s.mirrored_local_storage.is_empty() && !s.final_page_local_storage.is_null()
                    {
                        serde_json::to_string_pretty(&s.final_page_local_storage)
                            .unwrap_or_default()
                    } else {
                        serde_json::to_string_pretty(&s.mirrored_local_storage).unwrap_or_default()
                    }
                }
                StorageSubTab::Cookies => {
                    serde_json::to_string_pretty(&s.final_cookies).unwrap_or_default()
                }
                StorageSubTab::Timeline => {
                    serde_json::to_string_pretty(&s.storage_timeline).unwrap_or_default()
                }
                StorageSubTab::WebSocket => {
                    serde_json::to_string_pretty(&s.websocket_frames).unwrap_or_default()
                }
            }
        };

        ui.horizontal(|ui| {
            if ui.small_button("📋 复制全部内容").clicked() {
                ctx.copy_text(content.clone());
                self.store.write().unwrap().status_text = "已复制 Storage/Cookie 数据".into();
            }
        });
        ui.add_space(6.0);

        egui::ScrollArea::vertical()
            .id_salt(("storage_scroll", self.storage_sub_tab as u8))
            .auto_shrink([false, false])
            .show(ui, |ui| {
                show_code_box(ui, &content);
            });
    }
}

fn tab_button(ui: &mut egui::Ui, current: &mut DetailTab, target: DetailTab, label: &str) {
    let active = *current == target;
    let text = egui::RichText::new(label)
        .size(12.5)
        .color(if active {
            egui::Color32::WHITE
        } else {
            TEXT_MUTED
        });
    let btn = egui::Button::new(text).fill(if active { ACCENT_BLUE } else { BG_CARD });
    if ui.add(btn).clicked() {
        *current = target;
    }
}

fn section_title(ui: &mut egui::Ui, title: &str) {
    ui.label(
        egui::RichText::new(title)
            .strong()
            .color(TEXT_BRIGHT)
            .size(13.0),
    );
    ui.add_space(4.0);
}

fn render_kv_table(ui: &mut egui::Ui, id: &str, value: &serde_json::Value) {
    if let Some(obj) = value.as_object() {
        if obj.is_empty() {
            ui.label(egui::RichText::new("(空)").color(TEXT_MUTED));
            return;
        }
        egui::Frame::NONE
            .fill(BG_CARD)
            .corner_radius(egui::CornerRadius::same(6))
            .inner_margin(egui::Margin::same(10))
            .stroke(egui::Stroke::new(1.0, BORDER_SUBTLE))
            .show(ui, |ui| {
                egui::Grid::new(id)
                    .num_columns(2)
                    .spacing([14.0, 6.0])
                    .striped(true)
                    .show(ui, |ui| {
                        let mut keys: Vec<&String> = obj.keys().collect();
                        keys.sort();
                        for k in keys {
                            let v = &obj[k];
                            let v_str = v
                                .as_str()
                                .map(|s| s.to_string())
                                .unwrap_or_else(|| v.to_string());
                            ui.label(
                                egui::RichText::new(k)
                                    .monospace()
                                    .color(ACCENT_BLUE)
                                    .size(12.0),
                            );
                            ui.add(
                                egui::Label::new(
                                    egui::RichText::new(v_str)
                                        .monospace()
                                        .color(TEXT_BRIGHT)
                                        .size(12.0),
                                )
                                .wrap(),
                            );
                            ui.end_row();
                        }
                    });
            });
    } else {
        let raw = serde_json::to_string_pretty(value).unwrap_or_default();
        show_code_box(ui, &raw);
    }
}

fn show_code_box(ui: &mut egui::Ui, content: &str) {
    // 防止超大响应体（如几 MB 压缩 JS）导致编辑器卡顿，预览前 120KB，复制仍保留全量
    let display = if content.len() > 120_000 {
        let mut end = 120_000;
        while !content.is_char_boundary(end) {
            end -= 1;
        }
        format!(
            "{}\n\n... [内容过长，界面仅预览前 120KB，请点击上方「复制」或导出 JSON 查看全量]",
            &content[..end]
        )
    } else {
        content.to_string()
    };

    egui::Frame::NONE
        .fill(BG_APP)
        .corner_radius(egui::CornerRadius::same(6))
        .inner_margin(egui::Margin::same(8))
        .stroke(egui::Stroke::new(1.0, BORDER_SUBTLE))
        .show(ui, |ui| {
            let mut ro = display.as_str();
            ui.add(
                egui::TextEdit::multiline(&mut ro)
                    .code_editor()
                    .desired_width(f32::INFINITY)
                    .desired_rows(16),
            );
        });
}

fn method_color(method: &str) -> egui::Color32 {
    match method {
        "GET" => ACCENT_GREEN,
        "POST" => ACCENT_ORANGE,
        "PUT" | "PATCH" => ACCENT_BLUE,
        "DELETE" => ACCENT_RED,
        _ => TEXT_MUTED,
    }
}

fn status_badge(status: Option<i64>) -> (String, egui::Color32) {
    match status {
        Some(s @ 200..=299) => (s.to_string(), ACCENT_GREEN),
        Some(s @ 300..=399) => (s.to_string(), ACCENT_BLUE),
        Some(s @ 400..=499) => (s.to_string(), ACCENT_ORANGE),
        Some(s @ 500..=599) => (s.to_string(), ACCENT_RED),
        Some(s) => (s.to_string(), TEXT_MUTED),
        None => ("...".into(), TEXT_MUTED),
    }
}

fn pretty_json_if_possible(raw: &str) -> String {
    serde_json::from_str::<serde_json::Value>(raw)
        .and_then(|v| serde_json::to_string_pretty(&v))
        .unwrap_or_else(|_| raw.to_string())
}

fn apply_modern_dark_theme(ctx: &egui::Context) {
    ctx.set_theme(egui::Theme::Dark);
    ctx.all_styles_mut(|style| {
        style.spacing.item_spacing = egui::vec2(8.0, 6.0);
        style.spacing.button_padding = egui::vec2(10.0, 5.0);
        style.spacing.text_edit_width = 240.0;

        let v = &mut style.visuals;
        v.dark_mode = true;
        v.panel_fill = BG_PANEL;
        v.window_fill = BG_CARD;
        v.extreme_bg_color = BG_APP;
        v.faint_bg_color = BG_ROW_ALT;
        v.selection.bg_fill = BG_ROW_SELECTED;
        v.selection.stroke = egui::Stroke::new(1.0, ACCENT_BLUE);

        let r = egui::CornerRadius::same(6);
        v.widgets.noninteractive.corner_radius = r;
        v.widgets.inactive.corner_radius = r;
        v.widgets.hovered.corner_radius = r;
        v.widgets.active.corner_radius = r;
        v.widgets.open.corner_radius = r;
        v.menu_corner_radius = r;
        v.window_corner_radius = egui::CornerRadius::same(8);

        v.widgets.inactive.bg_fill = BG_CARD;
        v.widgets.inactive.weak_bg_fill = BG_CARD;
        v.widgets.inactive.bg_stroke = egui::Stroke::new(1.0, BORDER_SUBTLE);
        v.widgets.hovered.bg_fill = BG_ROW_HOVER;
        v.widgets.hovered.weak_bg_fill = BG_ROW_HOVER;
        v.widgets.hovered.bg_stroke = egui::Stroke::new(1.0, ACCENT_BLUE);
        v.widgets.active.bg_fill = BG_ROW_SELECTED;
        v.widgets.noninteractive.bg_stroke = egui::Stroke::new(1.0, BORDER_SUBTLE);
    });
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
        fonts
            .font_data
            .insert("cjk".into(), Arc::new(egui::FontData::from_owned(bytes)));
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
    // 关键：Windows 内置 WebView2 子进程入口，直接接管真正的主线程运行，零冲突零闪退
    #[cfg(target_os = "windows")]
    if inspector_core::launcher::maybe_run_internal_webview() {
        return Ok(());
    }

    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1360.0, 840.0])
            .with_min_inner_size([960.0, 600.0])
            .with_title("CDP Inspector — 浏览器抓包与逆向分析工具"),
        ..Default::default()
    };

    eframe::run_native(
        "cdp-gui",
        options,
        Box::new(|cc| Ok(Box::new(InspectorGuiApp::new(cc)))),
    )
}