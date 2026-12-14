#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use gpui_kit::component::button::{Button, ButtonVariants};
use gpui_kit::component::checkbox::Checkbox;
use gpui_kit::component::input::{Input, InputEvent, InputState};
use gpui_kit::component::menu::ContextMenuExt;
use gpui_kit::component::resizable::{h_resizable, resizable_panel};
use gpui_kit::component::tab::{Tab, TabBar};
use gpui_kit::component::theme::{Theme, ThemeMode};
use gpui_kit::component::{h_flex, v_flex, ActiveTheme, Sizable};
use gpui_kit::*;

use inspector_core::{
    launcher::{
        kill_browser_process, pick_free_port, reset_profile_dir, spawn_system_browser, LaunchEngine,
    },
    recorder::{run_cdp_recorder, RecorderCmd},
    store::{new_shared_store, CookieEntry, CookieOrigin, NetworkRecord, SharedStore},
};
use tokio::sync::mpsc;

// === 右键菜单动作定义 ===
actions!(
    inspector_ctx,
    [
        CtxDeleteReq,
        CtxDeleteHost,
        CtxKeepOnlyHost,
        CtxCopyUrl,
        CtxCopyCurl,
        CtxCopyBody,
    ]
);

// === 现代暗色 DevTools 语义色 ===
fn c_bg_app() -> Hsla {
    rgb(0x111318).into()
}
fn c_bg_toolbar() -> Hsla {
    rgb(0x161922).into()
}
fn c_bg_card() -> Hsla {
    rgb(0x1c202b).into()
}
fn c_bg_row_alt() -> Hsla {
    rgb(0x151821).into()
}
fn c_bg_row_hover() -> Hsla {
    rgb(0x222836).into()
}
fn c_bg_row_selected() -> Hsla {
    rgb(0x1e3354).into()
}
fn c_border() -> Hsla {
    rgb(0x2a3040).into()
}
fn c_accent() -> Hsla {
    rgb(0x3b82f6).into()
}
fn c_green() -> Hsla {
    rgb(0x34d399).into()
}
fn c_orange() -> Hsla {
    rgb(0xfbbf24).into()
}
fn c_red() -> Hsla {
    rgb(0xf87171).into()
}
fn c_muted() -> Hsla {
    rgb(0x94a3b8).into()
}
fn c_text() -> Hsla {
    rgb(0xe8edf5).into()
}

fn method_color(method: &str) -> Hsla {
    match method {
        "GET" => c_green(),
        "POST" => c_orange(),
        "PUT" | "PATCH" => c_accent(),
        "DELETE" => c_red(),
        _ => c_muted(),
    }
}

fn status_badge(status: Option<i64>, error_text: Option<&str>, url: &str) -> (String, Hsla) {
    if let Some(s) = status {
        let color = match s {
            200..=299 => c_green(),
            300..=399 => c_accent(),
            400..=499 => c_orange(),
            500..=599 => c_red(),
            _ => c_muted(),
        };
        return (s.to_string(), color);
    }
    if url.starts_with("blob:") {
        return ("BLOB".into(), c_muted());
    }
    if url.starts_with("data:") {
        return ("DATA".into(), c_muted());
    }
    if let Some(err) = error_text {
        if err.starts_with("CANCELED") {
            return ("CANC".into(), c_muted());
        }
        return ("ERR".into(), c_red());
    }
    ("...".into(), c_muted())
}

fn pretty_json_if_possible(raw: &str) -> String {
    serde_json::from_str::<serde_json::Value>(raw)
        .and_then(|v| serde_json::to_string_pretty(&v))
        .unwrap_or_else(|_| raw.to_string())
}

fn truncate_preview(content: &str) -> String {
    const LIMIT: usize = 120_000;
    if content.len() <= LIMIT {
        return content.to_string();
    }
    let mut end = LIMIT;
    while !content.is_char_boundary(end) {
        end -= 1;
    }
    format!(
        "{}\n\n... [内容过长，界面仅预览前 120KB，请点击「复制」或「导出 JSON」查看全量]",
        &content[..end]
    )
}

fn format_cookie_expires(expires: Option<f64>) -> String {
    match expires {
        Some(ts) => format!("expires={:.0}", ts),
        None => "Session".to_string(),
    }
}

struct InspectorApp {
    rt: tokio::runtime::Runtime,
    store: SharedStore,
    data_version: Arc<AtomicU64>,
    last_seen_version: u64,

    focus_handle: FocusHandle,
    url_input: Entity<InputState>,
    search_input: Entity<InputState>,
    _subscriptions: Vec<Subscription>,

    engine: LaunchEngine,
    profile_dir: PathBuf,
    cmd_tx: Option<mpsc::Sender<RecorderCmd>>,
    browser_child: Option<std::process::Child>,

    search_query: String,
    only_xhr: bool,
    hide_static: bool,
    selected_seq: Option<u64>,
    context_seq: Option<u64>,
    /// 当前在 Cookie 表格中选中的 (domain, name)
    selected_cookie: Option<(String, String)>,

    /// 0: Headers & 概览, 1: Payload, 2: Response, 3: JS 调用栈, 4: Storage/Cookies/WS
    detail_tab: usize,
    /// 0: localStorage, 1: Cookies 表格, 2: Timeline, 3: WebSocket
    storage_sub_tab: usize,
}

impl InspectorApp {
    fn new(window: &mut Window, cx: &mut Context<Self>) -> Self {
        let focus_handle = cx.focus_handle();

        let url_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("输入目标网址，例如 https://example.com")
                .default_value("https://example.com")
        });

        let search_input = cx.new(|cx| {
            InputState::new(window, cx).placeholder("搜索 #ID / URL / Method / 状态码 / Body...")
        });

        let sub_search = cx.subscribe(&search_input, |this, state, ev: &InputEvent, cx| {
            if matches!(ev, InputEvent::Change) {
                this.search_query = state.read(cx).value().to_string();
                cx.notify();
            }
        });

        let sub_url = cx.subscribe_in(&url_input, window, |this, _, ev: &InputEvent, _, cx| {
            if matches!(ev, InputEvent::PressEnter { .. }) && this.browser_child.is_none() {
                this.start_session(cx);
            }
        });

        let store = new_shared_store();
        let data_version = Arc::new(AtomicU64::new(0));

        cx.spawn(async move |this: WeakEntity<Self>, cx: &mut AsyncApp| {
            loop {
                cx.background_executor()
                    .timer(Duration::from_millis(120))
                    .await;

                let alive = this.update(cx, |this, cx| {
                    let mut changed = false;

                    let cur_v = this.data_version.load(Ordering::Relaxed);
                    if cur_v != this.last_seen_version {
                        this.last_seen_version = cur_v;
                        changed = true;
                    }

                    let mut exited = false;
                    if let Some(child) = this.browser_child.as_mut() {
                        if let Ok(Some(_)) = child.try_wait() {
                            exited = true;
                        }
                    }
                    if exited {
                        this.browser_child = None;
                        if let Some(tx) = this.cmd_tx.take() {
                            let _ = tx.try_send(RecorderCmd::Stop);
                        }
                        let mut w = this.store.write().unwrap();
                        if w.is_recording {
                            w.is_recording = false;
                            w.status_text = "浏览器已关闭，录制自动停止（可继续筛选/导出）".into();
                        }
                        changed = true;
                    }

                    if changed {
                        cx.notify();
                    }
                });

                if alive.is_err() {
                    break;
                }
            }
        })
        .detach();

        Self {
            rt: tokio::runtime::Runtime::new().expect("创建 Tokio Runtime 失败"),
            store,
            data_version,
            last_seen_version: 0,
            focus_handle,
            url_input,
            search_input,
            _subscriptions: vec![sub_search, sub_url],
            engine: LaunchEngine::SystemNormal,
            profile_dir: PathBuf::from("./browser_profile"),
            cmd_tx: None,
            browser_child: None,
            search_query: String::new(),
            only_xhr: false,
            hide_static: true,
            selected_seq: None,
            context_seq: None,
            selected_cookie: None,
            detail_tab: 0,
            storage_sub_tab: 1,
        }
    }

    fn bump_version(&self) {
        self.data_version.fetch_add(1, Ordering::Relaxed);
    }

    fn start_session(&mut self, cx: &mut Context<Self>) {
        self.stop_session(cx);

        let url = self.url_input.read(cx).value().trim().to_string();
        if url.is_empty() {
            self.store.write().unwrap().status_text = "请输入目标 URL".into();
            cx.notify();
            return;
        }

        let port = pick_free_port(0);
        let (cmd_tx, cmd_rx) = mpsc::channel::<RecorderCmd>(16);

        // 先以 about:blank 启动，等全部 CDP 监听和 JS Hook 就绪后再由 CDP 导航，保证首包 0 遗漏
        let child_res = match self.engine {
            LaunchEngine::SystemNormal => {
                spawn_system_browser("about:blank", port, &self.profile_dir, false, None)
            }
            LaunchEngine::SystemApp => {
                spawn_system_browser("about:blank", port, &self.profile_dir, true, None)
            }
            #[cfg(target_os = "windows")]
            LaunchEngine::WindowsEmbedded => {
                let wv_profile = self.profile_dir.join("webview2");
                inspector_core::launcher::spawn_windows_embedded_process(
                    "about:blank",
                    port,
                    &wv_profile,
                )
            }
        };

        match child_res {
            Ok(child) => {
                self.browser_child = Some(child);
            }
            Err(err) => {
                self.store.write().unwrap().status_text = format!("启动失败: {err}");
                cx.notify();
                return;
            }
        }

        self.cmd_tx = Some(cmd_tx);
        let store = self.store.clone();
        let ver = self.data_version.clone();
        let ver_err = self.data_version.clone();
        let on_update = Arc::new(move || {
            ver.fetch_add(1, Ordering::Relaxed);
        });

        self.rt.spawn(async move {
            if let Err(e) =
                run_cdp_recorder(port, url, store.clone(), cmd_rx, Some(on_update)).await
            {
                let mut w = store.write().unwrap();
                w.is_recording = false;
                w.status_text = format!("CDP 错误: {e}");
                ver_err.fetch_add(1, Ordering::Relaxed);
            }
        });

        self.bump_version();
        cx.notify();
    }

    fn stop_session(&mut self, cx: &mut Context<Self>) {
        if let Some(tx) = self.cmd_tx.take() {
            let _ = tx.try_send(RecorderCmd::Stop);
        }
        if let Some(mut child) = self.browser_child.take() {
            kill_browser_process(&mut child);
        }
        {
            let mut w = self.store.write().unwrap();
            if w.is_recording {
                w.is_recording = false;
                w.status_text = "已停止录制".into();
            }
        }
        cx.notify();
    }

    fn reset_browser_env(&mut self, cx: &mut Context<Self>) {
        self.stop_session(cx);
        self.selected_cookie = None;

        {
            let mut w = self.store.write().unwrap();
            w.clear_storage_snapshots();
            w.status_text = "正在重置浏览器环境（清空 Cookie / Storage / 缓存）...".into();
        }
        cx.notify();

        let profile_dir = self.profile_dir.clone();
        let store = self.store.clone();
        let ver = self.data_version.clone();

        std::thread::spawn(move || {
            let res = reset_profile_dir(&profile_dir);
            let mut w = store.write().unwrap();
            match res {
                Ok(_) => {
                    w.status_text =
                        "浏览器已恢复至初始状态（Cookie/Storage/缓存已清空），可重新开始录制"
                            .into();
                }
                Err(e) => {
                    w.status_text = format!("重置失败: {e}");
                }
            }
            ver.fetch_add(1, Ordering::Relaxed);
        });
    }

    fn export_json(&mut self, cx: &mut Context<Self>) {
        if let Some(tx) = &self.cmd_tx {
            let _ = tx.try_send(RecorderCmd::SnapshotNow);
        }
        let store = self.store.clone();
        let ver = self.data_version.clone();
        std::thread::spawn(move || {
            if let Some(path) = rfd::FileDialog::new()
                .set_file_name("session_dump.json")
                .add_filter("JSON 数据包", &["json"])
                .save_file()
            {
                let res = store.read().unwrap().export_to_file(&path);
                let mut w = store.write().unwrap();
                match res {
                    Ok(_) => {
                        w.status_text =
                            format!("已导出 {} 条请求 -> {}", w.network.len(), path.display());
                    }
                    Err(e) => {
                        w.status_text = format!("导出失败: {e}");
                    }
                }
                ver.fetch_add(1, Ordering::Relaxed);
            }
        });
        cx.notify();
    }

    /// 跳转到指定请求 #ID 及目标 Tab（0 = Headers & 概览，2 = Response Body）
    fn jump_to_request(&mut self, seq: u64, tab: usize, cx: &mut Context<Self>) {
        let hidden_by_filter = {
            let s = self.store.read().unwrap();
            s.network.iter().find(|r| r.seq == seq).map(|r| {
                let miss_xhr = self.only_xhr && !r.is_xhr_or_fetch();
                let miss_static = self.hide_static && r.is_static_asset();
                let miss_query = !r.matches_query(&self.search_query);
                (miss_xhr, miss_static, miss_query)
            })
        };
        if let Some((miss_xhr, miss_static, miss_query)) = hidden_by_filter {
            if miss_xhr {
                self.only_xhr = false;
            }
            if miss_static {
                self.hide_static = false;
            }
            if miss_query {
                self.search_query.clear();
            }
        }

        self.selected_seq = Some(seq);
        self.detail_tab = tab;
        self.store.write().unwrap().status_text = format!("已定位到 Cookie 来源请求 #{seq}");
        cx.notify();
    }

    fn active_context_record(&self) -> Option<NetworkRecord> {
        let seq = self.context_seq.or(self.selected_seq)?;
        self.store
            .read()
            .unwrap()
            .network
            .iter()
            .find(|r| r.seq == seq)
            .cloned()
    }

    fn on_ctx_delete_req(&mut self, _: &CtxDeleteReq, _: &mut Window, cx: &mut Context<Self>) {
        if let Some(seq) = self.context_seq.or(self.selected_seq) {
            self.store.write().unwrap().remove_by_seq(seq);
            if self.selected_seq == Some(seq) {
                self.selected_seq = None;
            }
            self.context_seq = None;
            cx.notify();
        }
    }

    fn on_ctx_delete_host(&mut self, _: &CtxDeleteHost, _: &mut Window, cx: &mut Context<Self>) {
        if let Some(rec) = self.active_context_record() {
            let host = rec.host();
            if !host.is_empty() {
                self.store.write().unwrap().remove_by_host(&host);
                self.selected_seq = None;
                self.context_seq = None;
                self.store.write().unwrap().status_text = format!("已删除域名 {host} 的全部请求");
                cx.notify();
            }
        }
    }

    fn on_ctx_keep_only_host(
        &mut self,
        _: &CtxKeepOnlyHost,
        _: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if let Some(rec) = self.active_context_record() {
            let host = rec.host();
            if !host.is_empty() {
                self.store.write().unwrap().keep_only_host(&host);
                self.store.write().unwrap().status_text = format!("已仅保留域名 {host} 的请求");
                cx.notify();
            }
        }
    }

    fn on_ctx_copy_url(&mut self, _: &CtxCopyUrl, _: &mut Window, cx: &mut Context<Self>) {
        if let Some(rec) = self.active_context_record() {
            cx.write_to_clipboard(ClipboardItem::new_string(rec.url));
            self.store.write().unwrap().status_text = format!("已复制 #{} 的完整 URL", rec.seq);
            cx.notify();
        }
    }

    fn on_ctx_copy_curl(&mut self, _: &CtxCopyCurl, _: &mut Window, cx: &mut Context<Self>) {
        if let Some(rec) = self.active_context_record() {
            cx.write_to_clipboard(ClipboardItem::new_string(rec.to_curl()));
            self.store.write().unwrap().status_text = format!("已复制 #{} 的 cURL 命令", rec.seq);
            cx.notify();
        }
    }

    fn on_ctx_copy_body(&mut self, _: &CtxCopyBody, _: &mut Window, cx: &mut Context<Self>) {
        if let Some(rec) = self.active_context_record() {
            if let Some(body) = rec.response_body {
                cx.write_to_clipboard(ClipboardItem::new_string(body));
                self.store.write().unwrap().status_text =
                    format!("已复制 #{} 的 Response Body", rec.seq);
                cx.notify();
            }
        }
    }

    fn render_toolbar(
        &self,
        is_rec: bool,
        status_text: String,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let running = is_rec || self.browser_child.is_some();

        v_flex()
            .w_full()
            .bg(c_bg_toolbar())
            .border_b_1()
            .border_color(c_border())
            .px_3()
            .py_2()
            .gap_2()
            .child(
                h_flex()
                    .w_full()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .w(px(9.))
                            .h(px(9.))
                            .rounded_full()
                            .flex_shrink_0()
                            .bg(if is_rec { c_green() } else { c_muted() }),
                    )
                    .child(
                        div()
                            .w(px(320.))
                            .flex_shrink_0()
                            .child(Input::new(&self.url_input).small()),
                    )
                    .child(self.render_engine_selector(cx))
                    .child(if !running {
                        Button::new("btn-start")
                            .primary()
                            .small()
                            .label("▶ 开始录制")
                            .on_click(cx.listener(|this, _, _, cx| this.start_session(cx)))
                            .into_any_element()
                    } else {
                        h_flex()
                            .gap_2()
                            .child(
                                Button::new("btn-stop")
                                    .danger()
                                    .small()
                                    .label("⏹ 停止")
                                    .on_click(cx.listener(|this, _, _, cx| this.stop_session(cx))),
                            )
                            .child(
                                Button::new("btn-snap")
                                    .outline()
                                    .small()
                                    .label("刷新 Cookie/LS")
                                    .on_click(cx.listener(|this, _, _, cx| {
                                        if let Some(tx) = &this.cmd_tx {
                                            let _ = tx.try_send(RecorderCmd::SnapshotNow);
                                        }
                                        cx.notify();
                                    })),
                            )
                            .into_any_element()
                    })
                    .child(
                        Button::new("btn-export")
                            .outline()
                            .small()
                            .label("导出 JSON")
                            .on_click(cx.listener(|this, _, _, cx| this.export_json(cx))),
                    )
                    .child(
                        Button::new("btn-reset-env")
                            .outline()
                            .small()
                            .label("重置环境")
                            .on_click(cx.listener(|this, _, _, cx| this.reset_browser_env(cx))),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .flex()
                            .justify_end()
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(if is_rec { c_green() } else { c_muted() })
                                    .overflow_hidden()
                                    .whitespace_nowrap()
                                    .text_ellipsis()
                                    .child(status_text),
                            ),
                    ),
            )
            .child(
                h_flex()
                    .w_full()
                    .items_center()
                    .gap_3()
                    .child(
                        div()
                            .w(px(300.))
                            .flex_shrink_0()
                            .child(Input::new(&self.search_input).small().cleanable(true)),
                    )
                    .child(
                        Checkbox::new("chk-xhr")
                            .label("仅 XHR/Fetch")
                            .checked(self.only_xhr)
                            .on_change(cx.listener(|this, checked: &bool, _, cx| {
                                this.only_xhr = *checked;
                                cx.notify();
                            })),
                    )
                    .child(
                        Checkbox::new("chk-static")
                            .label("隐藏静态资源")
                            .checked(self.hide_static)
                            .on_change(cx.listener(|this, checked: &bool, _, cx| {
                                this.hide_static = *checked;
                                cx.notify();
                            })),
                    )
                    .child(div().flex_1())
                    .child(
                        h_flex()
                            .gap_2()
                            .child(
                                Button::new("btn-clean-static")
                                    .ghost()
                                    .small()
                                    .label("删静态资源")
                                    .on_click(cx.listener(|this, _, _, cx| {
                                        this.store.write().unwrap().remove_static_assets();
                                        cx.notify();
                                    })),
                            )
                            .child(
                                Button::new("btn-keep-match")
                                    .ghost()
                                    .small()
                                    .label("仅保留命中")
                                    .on_click(cx.listener(|this, _, _, cx| {
                                        this.store.write().unwrap().keep_only_matching(
                                            &this.search_query,
                                            this.only_xhr,
                                            this.hide_static,
                                        );
                                        cx.notify();
                                    })),
                            )
                            .child(
                                Button::new("btn-clear-all")
                                    .ghost()
                                    .small()
                                    .label("清空全部")
                                    .on_click(cx.listener(|this, _, _, cx| {
                                        this.store.write().unwrap().clear_all();
                                        this.selected_seq = None;
                                        this.context_seq = None;
                                        this.selected_cookie = None;
                                        cx.notify();
                                    })),
                            ),
                    ),
            )
    }

    fn render_engine_selector(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let mut group = h_flex()
            .bg(c_bg_app())
            .border_1()
            .border_color(c_border())
            .rounded(px(6.))
            .p(px(2.))
            .gap(px(2.))
            .flex_shrink_0();

        let engines: Vec<(LaunchEngine, &str)> = vec![
            (LaunchEngine::SystemNormal, "Chrome/Edge"),
            (LaunchEngine::SystemApp, "App 窗口"),
            #[cfg(target_os = "windows")]
            (LaunchEngine::WindowsEmbedded, "WebView2"),
        ];

        for (idx, (eng, label)) in engines.into_iter().enumerate() {
            let active = self.engine == eng;
            group = group.child(
                div()
                    .id(("engine-pill", idx))
                    .px_2()
                    .py(px(3.))
                    .rounded(px(4.))
                    .text_xs()
                    .cursor_pointer()
                    .bg(if active {
                        c_accent()
                    } else {
                        transparent_black()
                    })
                    .text_color(if active { white() } else { c_muted() })
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.engine = eng;
                        cx.notify();
                    }))
                    .child(label),
            );
        }

        group
    }

    fn render_request_list(
        &self,
        filtered: Arc<Vec<NetworkRecord>>,
        total: usize,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let count = filtered.len();
        let selected_seq = self.selected_seq;

        v_flex()
            .size_full()
            .min_w_0()
            .bg(c_bg_app())
            .border_r_1()
            .border_color(c_border())
            .child(
                h_flex()
                    .w_full()
                    .h(px(30.))
                    .px_3()
                    .gap_2()
                    .items_center()
                    .bg(c_bg_card())
                    .border_b_1()
                    .border_color(c_border())
                    .text_xs()
                    .text_color(c_muted())
                    .font_weight(FontWeight::SEMIBOLD)
                    .child(div().w(px(44.)).flex_shrink_0().child("ID"))
                    .child(div().w(px(50.)).flex_shrink_0().child("方法"))
                    .child(div().w(px(42.)).flex_shrink_0().child("状态"))
                    .child(div().w(px(44.)).flex_shrink_0().child("类型"))
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .overflow_hidden()
                            .whitespace_nowrap()
                            .text_ellipsis()
                            .child(format!("请求路径 ({count} / {total} · 右键操作)")),
                    ),
            )
            .child(if count == 0 {
                div()
                    .flex_1()
                    .flex()
                    .flex_col()
                    .items_center()
                    .justify_center()
                    .gap_1()
                    .child(div().text_sm().text_color(c_muted()).child("暂无网络请求"))
                    .child(
                        div()
                            .text_xs()
                            .text_color(c_muted())
                            .child("点击左上角「▶ 开始录制」启动浏览器抓包"),
                    )
                    .into_any_element()
            } else {
                uniform_list(
                    "request-list",
                    count,
                    cx.processor(move |_this, range: Range<usize>, _window, cx| {
                        range
                            .map(|ix| {
                                let rec = &filtered[ix];
                                let seq = rec.seq;
                                let host = rec.host();
                                let has_body = rec.response_body.is_some();
                                let is_selected = selected_seq == Some(seq);
                                let (st_text, st_color) =
                                    status_badge(rec.status, rec.error_text.as_deref(), &rec.url);
                                let m_color = method_color(&rec.method);

                                let row_bg = if is_selected {
                                    c_bg_row_selected()
                                } else if ix % 2 == 1 {
                                    c_bg_row_alt()
                                } else {
                                    c_bg_app()
                                };

                                h_flex()
                                    .id(("req-row", seq))
                                    .w_full()
                                    .h(px(34.))
                                    .px_3()
                                    .gap_2()
                                    .items_center()
                                    .bg(row_bg)
                                    .border_l(px(3.))
                                    .border_color(if is_selected {
                                        c_accent()
                                    } else {
                                        transparent_black()
                                    })
                                    .hover(|s| {
                                        if is_selected {
                                            s.bg(c_bg_row_selected())
                                        } else {
                                            s.bg(c_bg_row_hover())
                                        }
                                    })
                                    .cursor_pointer()
                                    .on_click(cx.listener(move |this, _, window, cx| {
                                        this.selected_seq = Some(seq);
                                        this.context_seq = Some(seq);
                                        if this.detail_tab == 4 {
                                            this.detail_tab = 0;
                                        }
                                        window.focus(&this.focus_handle, cx);
                                        cx.notify();
                                    }))
                                    .on_mouse_down(
                                        MouseButton::Right,
                                        cx.listener(move |this, _, window, cx| {
                                            this.selected_seq = Some(seq);
                                            this.context_seq = Some(seq);
                                            window.focus(&this.focus_handle, cx);
                                            cx.notify();
                                        }),
                                    )
                                    .context_menu(move |menu, _, _| {
                                        let mut m = menu
                                            .label(format!("请求 #{seq}"))
                                            .separator()
                                            .menu("删除此条记录", Box::new(CtxDeleteReq));
                                        if !host.is_empty() {
                                            m = m
                                                .menu(
                                                    format!("删除同域名 ({host})"),
                                                    Box::new(CtxDeleteHost),
                                                )
                                                .menu(
                                                    format!("仅保留此域名 ({host})"),
                                                    Box::new(CtxKeepOnlyHost),
                                                );
                                        }
                                        m = m
                                            .separator()
                                            .menu("复制完整 URL", Box::new(CtxCopyUrl))
                                            .menu("复制为 cURL", Box::new(CtxCopyCurl));
                                        if has_body {
                                            m = m.menu(
                                                "复制 Response Body",
                                                Box::new(CtxCopyBody),
                                            );
                                        }
                                        m
                                    })
                                    .child(
                                        div()
                                            .w(px(44.))
                                            .flex_shrink_0()
                                            .text_xs()
                                            .text_color(c_muted())
                                            .child(format!("#{seq}")),
                                    )
                                    .child(
                                        div()
                                            .w(px(50.))
                                            .flex_shrink_0()
                                            .text_xs()
                                            .font_weight(FontWeight::BOLD)
                                            .text_color(m_color)
                                            .child(rec.method.clone()),
                                    )
                                    .child(
                                        div()
                                            .w(px(42.))
                                            .flex_shrink_0()
                                            .text_xs()
                                            .text_color(st_color)
                                            .child(st_text),
                                    )
                                    .child(
                                        div()
                                            .w(px(44.))
                                            .flex_shrink_0()
                                            .text_xs()
                                            .text_color(c_muted())
                                            .child(rec.short_type().to_string()),
                                    )
                                    .child(
                                        div()
                                            .flex_1()
                                            .min_w_0()
                                            .text_xs()
                                            .text_color(c_text())
                                            .overflow_hidden()
                                            .whitespace_nowrap()
                                            .text_ellipsis()
                                            .child(rec.compact_url()),
                                    )
                                    .into_any_element()
                            })
                            .collect()
                    }),
                )
                .flex_1()
                .w_full()
                .into_any_element()
            })
    }

    fn render_detail_panel(
        &self,
        selected: Option<NetworkRecord>,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        v_flex()
            .size_full()
            .min_w_0()
            .bg(c_bg_toolbar())
            .child(
                div()
                    .w_full()
                    .px_3()
                    .pt_2()
                    .border_b_1()
                    .border_color(c_border())
                    .child(
                        TabBar::new("detail-tabs")
                            .children(
                                [
                                    "Headers & 概览",
                                    "Payload (POST)",
                                    "Response Body",
                                    "JS 调用栈",
                                    "Storage / Cookies / WS",
                                ]
                                .map(|label| Tab::new().label(label)),
                            )
                            .selected_index(self.detail_tab)
                            .on_click(cx.listener(|this, ix: &usize, _, cx| {
                                this.detail_tab = *ix;
                                cx.notify();
                            })),
                    ),
            )
            .child(if self.detail_tab == 4 {
                self.render_storage_view(cx).into_any_element()
            } else if let Some(rec) = selected {
                self.render_request_detail(rec, cx).into_any_element()
            } else {
                div()
                    .flex_1()
                    .flex()
                    .flex_col()
                    .items_center()
                    .justify_center()
                    .gap_2()
                    .child(
                        div()
                            .text_sm()
                            .text_color(c_muted())
                            .child("在左侧点击任意一条网络请求即可查看完整详情"),
                    )
                    .child(
                        div()
                            .text_xs()
                            .text_color(c_muted())
                            .child("右键单击列表行可删除无关请求、按域名批量清理或复制为 cURL"),
                    )
                    .into_any_element()
            })
    }

    fn render_request_detail(
        &self,
        rec: NetworkRecord,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let (st_text, st_color) = status_badge(rec.status, rec.error_text.as_deref(), &rec.url);
        let url_for_copy = rec.url.clone();
        let curl_for_copy = rec.to_curl();
        let seq = rec.seq;

        let mut summary_row = h_flex()
            .w_full()
            .items_center()
            .gap_2()
            .child(
                div()
                    .text_xs()
                    .font_weight(FontWeight::BOLD)
                    .text_color(c_muted())
                    .child(format!("#{seq}")),
            )
            .child(
                div()
                    .px_2()
                    .py(px(2.))
                    .rounded(px(4.))
                    .bg(c_bg_app())
                    .text_xs()
                    .font_weight(FontWeight::BOLD)
                    .text_color(method_color(&rec.method))
                    .child(rec.method.clone()),
            )
            .child(
                div()
                    .text_xs()
                    .font_weight(FontWeight::BOLD)
                    .text_color(st_color)
                    .child(st_text),
            );

        if let Some(err) = &rec.error_text {
            summary_row = summary_row.child(div().text_xs().text_color(c_red()).child(err.clone()));
        }

        if let Some(mime) = &rec.mime_type {
            summary_row =
                summary_row.child(div().text_xs().text_color(c_muted()).child(mime.clone()));
        }

        summary_row = summary_row
            .child(div().flex_1())
            .child(
                Button::new("btn-copy-url")
                    .outline()
                    .xsmall()
                    .label("复制 URL")
                    .on_click(cx.listener(move |this, _, _, cx| {
                        cx.write_to_clipboard(ClipboardItem::new_string(url_for_copy.clone()));
                        this.store.write().unwrap().status_text = format!("已复制 #{seq} 的 URL");
                        cx.notify();
                    })),
            )
            .child(
                Button::new("btn-copy-curl")
                    .outline()
                    .xsmall()
                    .label("复制 cURL")
                    .on_click(cx.listener(move |this, _, _, cx| {
                        cx.write_to_clipboard(ClipboardItem::new_string(curl_for_copy.clone()));
                        this.store.write().unwrap().status_text = format!("已复制 #{seq} 的 cURL");
                        cx.notify();
                    })),
            );

        v_flex()
            .flex_1()
            .min_h_0()
            .min_w_0()
            .p_3()
            .gap_3()
            .child(
                v_flex()
                    .w_full()
                    .bg(c_bg_card())
                    .border_1()
                    .border_color(c_border())
                    .rounded(px(8.))
                    .p_3()
                    .gap_2()
                    .child(summary_row)
                    .child(
                        div()
                            .w_full()
                            .text_xs()
                            .text_color(c_text())
                            .child(rec.url.clone()),
                    ),
            )
            .child(
                div()
                    .id(("detail-body-scroll", seq))
                    .flex_1()
                    .min_h_0()
                    .w_full()
                    .overflow_y_scroll()
                    .child(match self.detail_tab {
                        0 => v_flex()
                            .w_full()
                            .gap_4()
                            .child(render_kv_section("Request Headers", &rec.request_headers))
                            .child(match &rec.response_headers {
                                Some(h) => render_kv_section("Response Headers", h),
                                None => render_empty_section("Response Headers", "暂无响应头"),
                            })
                            .into_any_element(),
                        1 => {
                            if let Some(post) = &rec.post_data {
                                let copy_val = post.clone();
                                render_code_section(
                                    "POST Payload",
                                    &truncate_preview(&pretty_json_if_possible(post)),
                                    Some((
                                        "copy-payload",
                                        cx.listener(move |this, _, _, cx| {
                                            cx.write_to_clipboard(ClipboardItem::new_string(
                                                copy_val.clone(),
                                            ));
                                            this.store.write().unwrap().status_text =
                                                format!("已复制 #{seq} 的 Payload");
                                            cx.notify();
                                        }),
                                    )),
                                )
                                .into_any_element()
                            } else {
                                render_empty_section("POST Payload", "该请求无 POST 数据")
                                    .into_any_element()
                            }
                        }
                        2 => {
                            if let Some(body) = &rec.response_body {
                                let title = if rec.is_base64_body {
                                    "Response Body (Base64)"
                                } else {
                                    "Response Body"
                                };
                                let formatted = if rec.is_base64_body {
                                    truncate_preview(body)
                                } else {
                                    truncate_preview(&pretty_json_if_possible(body))
                                };
                                let copy_val = body.clone();
                                render_code_section(
                                    title,
                                    &formatted,
                                    Some((
                                        "copy-resp-body",
                                        cx.listener(move |this, _, _, cx| {
                                            cx.write_to_clipboard(ClipboardItem::new_string(
                                                copy_val.clone(),
                                            ));
                                            this.store.write().unwrap().status_text =
                                                format!("已复制 #{seq} 的 Response Body");
                                            cx.notify();
                                        }),
                                    )),
                                )
                                .into_any_element()
                            } else {
                                render_empty_section(
                                    "Response Body",
                                    "暂无响应体（尚未加载完成、为 204/302 或无内容）",
                                )
                                .into_any_element()
                            }
                        }
                        _ => {
                            let txt =
                                serde_json::to_string_pretty(&rec.initiator).unwrap_or_default();
                            let copy_val = txt.clone();
                            render_code_section(
                                "JS 调用栈 (Initiator)",
                                &txt,
                                Some((
                                    "copy-initiator",
                                    cx.listener(move |this, _, _, cx| {
                                        cx.write_to_clipboard(ClipboardItem::new_string(
                                            copy_val.clone(),
                                        ));
                                        this.store.write().unwrap().status_text =
                                            format!("已复制 #{seq} 的调用栈");
                                        cx.notify();
                                    }),
                                )),
                            )
                            .into_any_element()
                        }
                    }),
            )
    }

    fn render_storage_view(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let copy_json = {
            let s = self.store.read().unwrap();
            match self.storage_sub_tab {
                0 => serde_json::to_string_pretty(&s.mirrored_local_storage).unwrap_or_default(),
                1 => serde_json::to_string_pretty(&s.final_cookies).unwrap_or_default(),
                2 => serde_json::to_string_pretty(&s.storage_timeline).unwrap_or_default(),
                _ => serde_json::to_string_pretty(&s.websocket_frames).unwrap_or_default(),
            }
        };
        let copy_val = copy_json.clone();

        v_flex()
            .flex_1()
            .min_h_0()
            .min_w_0()
            .p_3()
            .gap_3()
            .child(
                h_flex()
                    .w_full()
                    .items_center()
                    .justify_between()
                    .child(
                        TabBar::new("storage-sub-tabs")
                            .children(
                                [
                                    "localStorage 实时镜像",
                                    "Cookies (含 HttpOnly)",
                                    "Storage 时间线",
                                    "WebSocket 帧",
                                ]
                                .map(|label| Tab::new().label(label)),
                            )
                            .selected_index(self.storage_sub_tab)
                            .on_click(cx.listener(|this, ix: &usize, _, cx| {
                                this.storage_sub_tab = *ix;
                                cx.notify();
                            })),
                    )
                    .child(
                        Button::new("btn-copy-storage")
                            .outline()
                            .xsmall()
                            .label("复制 JSON")
                            .on_click(cx.listener(move |this, _, _, cx| {
                                cx.write_to_clipboard(ClipboardItem::new_string(copy_val.clone()));
                                this.store.write().unwrap().status_text =
                                    "已复制 Storage / Cookie JSON".into();
                                cx.notify();
                            })),
                    ),
            )
            .child(if self.storage_sub_tab == 1 {
                self.render_cookies_table_view(cx).into_any_element()
            } else {
                div()
                    .id(("storage-scroll", self.storage_sub_tab))
                    .flex_1()
                    .min_h_0()
                    .w_full()
                    .overflow_y_scroll()
                    .child(
                        div()
                            .w_full()
                            .bg(c_bg_app())
                            .border_1()
                            .border_color(c_border())
                            .rounded(px(8.))
                            .p_3()
                            .text_xs()
                            .text_color(c_text())
                            .child(truncate_preview(&copy_json)),
                    )
                    .into_any_element()
            })
    }

    /// 交互式 Cookie 表格 + 底部来源溯源与一键跳转面板
    fn render_cookies_table_view(&self, cx: &mut Context<Self>) -> impl IntoElement {
        struct CookieRowData {
            entry: CookieEntry,
            has_origins: bool,
            badge_text: String,
            badge_color: Hsla,
            quick_jump: Option<(u64, usize)>,
        }

        let (rows, selected_row): (
            Vec<CookieRowData>,
            Option<(CookieEntry, Vec<(CookieOrigin, Option<u64>)>)>,
        ) = {
            let s = self.store.read().unwrap();
            let cookies = s.parsed_cookies();
            let mut out = Vec::with_capacity(cookies.len());
            let mut sel_detail = None;

            for entry in cookies {
                let origins = s.find_cookie_origins(&entry.name, &entry.domain);
                let (badge_text, badge_color, quick_jump) = match origins.last() {
                    Some(CookieOrigin::ServerSetCookie { seq, .. }) => {
                        (format!("服务端 #{seq} →"), c_green(), Some((*seq, 0)))
                    }
                    Some(CookieOrigin::JsWrite {
                        script_url, line, ..
                    }) => {
                        let short_js = script_url
                            .as_deref()
                            .and_then(|u| u.rsplit('/').next())
                            .map(|f| f.split('?').next().unwrap_or(f))
                            .unwrap_or("inline");
                        let label = match line {
                            Some(l) => format!("JS · {short_js}:{l}"),
                            None => format!("JS · {short_js}"),
                        };
                        let js_seq = script_url
                            .as_deref()
                            .and_then(|u| s.find_seq_by_script_url(u))
                            .map(|seq| (seq, 2));
                        (label, c_orange(), js_seq)
                    }
                    None => ("历史缓存 / 未知".into(), c_muted(), None),
                };

                if self.selected_cookie.as_ref()
                    == Some(&(entry.domain.clone(), entry.name.clone()))
                {
                    let enriched = origins
                        .iter()
                        .map(|o| {
                            let seq_opt = match o {
                                CookieOrigin::ServerSetCookie { seq, .. } => Some(*seq),
                                CookieOrigin::JsWrite { script_url, .. } => script_url
                                    .as_deref()
                                    .and_then(|u| s.find_seq_by_script_url(u)),
                            };
                            (o.clone(), seq_opt)
                        })
                        .collect();
                    sel_detail = Some((entry.clone(), enriched));
                }

                out.push(CookieRowData {
                    entry,
                    has_origins: !origins.is_empty(),
                    badge_text,
                    badge_color,
                    quick_jump,
                });
            }
            (out, sel_detail)
        };

        let mut table_body = v_flex().w_full();
        if rows.is_empty() {
            table_body = table_body.py_8().items_center().child(
                div()
                    .text_xs()
                    .text_color(c_muted())
                    .child("暂无 Cookie（录制开始后自动实时同步，也可点击顶部「刷新 Cookie/LS」）"),
            );
        } else {
            for (idx, row) in rows.into_iter().enumerate() {
                let key = (row.entry.domain.clone(), row.entry.name.clone());
                let is_selected = self.selected_cookie.as_ref() == Some(&key);
                let row_bg = if is_selected {
                    c_bg_row_selected()
                } else if idx % 2 == 1 {
                    c_bg_row_alt()
                } else {
                    c_bg_app()
                };

                let mut flags = Vec::new();
                if row.entry.http_only {
                    flags.push("HttpOnly");
                }
                if row.entry.secure {
                    flags.push("Secure");
                }
                if !row.entry.same_site.is_empty() {
                    flags.push(row.entry.same_site.as_str());
                }
                let flags_str = if flags.is_empty() {
                    "-".to_string()
                } else {
                    flags.join(" · ")
                };

                let key_click = key.clone();
                let key_badge = key.clone();
                let jump = row.quick_jump;
                let has_origins = row.has_origins;

                table_body = table_body.child(
                    h_flex()
                        .id(("cookie-row", idx))
                        .w_full()
                        .h(px(32.))
                        .px_3()
                        .gap_2()
                        .items_center()
                        .bg(row_bg)
                        .border_l(px(3.))
                        .border_color(if is_selected {
                            c_accent()
                        } else {
                            transparent_black()
                        })
                        .hover(|s| {
                            if is_selected {
                                s.bg(c_bg_row_selected())
                            } else {
                                s.bg(c_bg_row_hover())
                            }
                        })
                        .cursor_pointer()
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.selected_cookie = Some(key_click.clone());
                            cx.notify();
                        }))
                        .child(
                            div()
                                .w(px(145.))
                                .flex_shrink_0()
                                .text_xs()
                                .font_weight(FontWeight::SEMIBOLD)
                                .text_color(c_accent())
                                .overflow_hidden()
                                .whitespace_nowrap()
                                .text_ellipsis()
                                .child(row.entry.name),
                        )
                        .child(
                            div()
                                .flex_1()
                                .min_w_0()
                                .text_xs()
                                .text_color(c_text())
                                .overflow_hidden()
                                .whitespace_nowrap()
                                .text_ellipsis()
                                .child(row.entry.value),
                        )
                        .child(
                            div()
                                .w(px(140.))
                                .flex_shrink_0()
                                .text_xs()
                                .text_color(c_muted())
                                .overflow_hidden()
                                .whitespace_nowrap()
                                .text_ellipsis()
                                .child(row.entry.domain),
                        )
                        .child(
                            div()
                                .w(px(105.))
                                .flex_shrink_0()
                                .text_xs()
                                .text_color(c_muted())
                                .overflow_hidden()
                                .whitespace_nowrap()
                                .text_ellipsis()
                                .child(flags_str),
                        )
                        .child(
                            div()
                                .id(("cookie-origin-badge", idx))
                                .w(px(155.))
                                .flex_shrink_0()
                                .px_2()
                                .py(px(2.))
                                .rounded(px(4.))
                                .bg(c_bg_card())
                                .text_xs()
                                .font_weight(FontWeight::SEMIBOLD)
                                .text_color(row.badge_color)
                                .overflow_hidden()
                                .whitespace_nowrap()
                                .text_ellipsis()
                                .cursor_pointer()
                                .on_click(cx.listener(move |this, _, _, cx| {
                                    cx.stop_propagation();
                                    this.selected_cookie = Some(key_badge.clone());
                                    if let Some((seq, tab)) = jump {
                                        this.jump_to_request(seq, tab, cx);
                                    } else {
                                        if !has_origins {
                                            this.store.write().unwrap().status_text =
                                                "该 Cookie 来自历史缓存，可点击「重置环境」重新捕获首包来源"
                                                    .into();
                                        }
                                        cx.notify();
                                    }
                                }))
                                .child(row.badge_text),
                        ),
                );
            }
        }

        let mut root = v_flex()
            .flex_1()
            .min_h_0()
            .min_w_0()
            .gap_3()
            .child(
                v_flex()
                    .flex_1()
                    .min_h_0()
                    .w_full()
                    .bg(c_bg_app())
                    .border_1()
                    .border_color(c_border())
                    .rounded(px(8.))
                    .overflow_hidden()
                    .child(
                        h_flex()
                            .w_full()
                            .h(px(30.))
                            .px_3()
                            .gap_2()
                            .items_center()
                            .bg(c_bg_card())
                            .border_b_1()
                            .border_color(c_border())
                            .text_xs()
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(c_muted())
                            .child(div().w(px(145.)).flex_shrink_0().child("Name"))
                            .child(div().flex_1().min_w_0().child("Value (点击行查看来源)"))
                            .child(div().w(px(140.)).flex_shrink_0().child("Domain"))
                            .child(div().w(px(105.)).flex_shrink_0().child("属性"))
                            .child(div().w(px(155.)).flex_shrink_0().child("来源 (点击跳转)")),
                    )
                    .child(
                        div()
                            .id("cookies-table-scroll")
                            .flex_1()
                            .min_h_0()
                            .w_full()
                            .overflow_y_scroll()
                            .child(table_body),
                    ),
            );

        if let Some((entry, origins)) = selected_row {
            let copy_kv = format!("{}={}", entry.name, entry.value);
            let copy_val = entry.value.clone();
            let mut origin_list = v_flex().w_full().gap_2();

            if origins.is_empty() {
                origin_list = origin_list.child(
                    div()
                        .text_xs()
                        .text_color(c_muted())
                        .child("未在本次录制中捕获到写入事件（该 Cookie 为浏览器历史遗留，点击顶部「重置环境」重新录制即可捕获首次下发来源）。"),
                );
            } else {
                for (oi, (origin, jump_seq)) in origins.into_iter().enumerate() {
                    match origin {
                        CookieOrigin::ServerSetCookie {
                            seq,
                            method,
                            url,
                            status,
                            raw_set_cookie,
                            ..
                        } => {
                            origin_list = origin_list.child(
                                v_flex()
                                    .w_full()
                                    .bg(c_bg_app())
                                    .border_1()
                                    .border_color(c_border())
                                    .rounded(px(6.))
                                    .p_2()
                                    .gap_1()
                                    .child(
                                        h_flex()
                                            .w_full()
                                            .items_center()
                                            .gap_2()
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .font_weight(FontWeight::BOLD)
                                                    .text_color(c_green())
                                                    .child(format!(
                                                        "服务端 Set-Cookie · #{seq} {method} {}",
                                                        status
                                                            .map(|s| s.to_string())
                                                            .unwrap_or_default()
                                                    )),
                                            )
                                            .child(div().flex_1())
                                            .child(
                                                Button::new(("btn-jump-srv", oi))
                                                    .primary()
                                                    .xsmall()
                                                    .label(format!("跳转至请求 #{seq} →"))
                                                    .on_click(cx.listener(
                                                        move |this, _, _, cx| {
                                                            this.jump_to_request(seq, 0, cx);
                                                        },
                                                    )),
                                            ),
                                    )
                                    .child(
                                        div()
                                            .text_xs()
                                            .text_color(c_muted())
                                            .overflow_hidden()
                                            .whitespace_nowrap()
                                            .text_ellipsis()
                                            .child(url),
                                    )
                                    .child(
                                        div()
                                            .text_xs()
                                            .text_color(c_text())
                                            .child(raw_set_cookie),
                                    ),
                            );
                        }
                        CookieOrigin::JsWrite {
                            api,
                            page_url,
                            raw_cookie,
                            script_url,
                            line,
                            col,
                            stack,
                            ..
                        } => {
                            let stack_copy = stack.clone();
                            let loc_label = match (script_url.as_deref(), line, col) {
                                (Some(u), Some(l), Some(c)) => format!("{u}:{l}:{c}"),
                                (Some(u), Some(l), None) => format!("{u}:{l}"),
                                (Some(u), None, _) => u.to_string(),
                                _ => page_url.clone(),
                            };

                            let mut header = h_flex()
                                .w_full()
                                .items_center()
                                .gap_2()
                                .child(
                                    div()
                                        .text_xs()
                                        .font_weight(FontWeight::BOLD)
                                        .text_color(c_orange())
                                        .child(format!("前端 JS 写入 ({api})")),
                                )
                                .child(div().flex_1())
                                .child(
                                    Button::new(("btn-copy-stack", oi))
                                        .outline()
                                        .xsmall()
                                        .label("复制调用栈")
                                        .on_click(cx.listener(move |this, _, _, cx| {
                                            cx.write_to_clipboard(ClipboardItem::new_string(
                                                stack_copy.clone(),
                                            ));
                                            this.store.write().unwrap().status_text =
                                                "已复制 JS 写 Cookie 调用栈".into();
                                            cx.notify();
                                        })),
                                );

                            if let Some(seq) = jump_seq {
                                header = header.child(
                                    Button::new(("btn-jump-js", oi))
                                        .primary()
                                        .xsmall()
                                        .label(format!("跳转至 JS 请求 #{seq} →"))
                                        .on_click(cx.listener(move |this, _, _, cx| {
                                            this.jump_to_request(seq, 2, cx);
                                        })),
                                );
                            }

                            origin_list = origin_list.child(
                                v_flex()
                                    .w_full()
                                    .bg(c_bg_app())
                                    .border_1()
                                    .border_color(c_border())
                                    .rounded(px(6.))
                                    .p_2()
                                    .gap_1()
                                    .child(header)
                                    .child(
                                        div()
                                            .text_xs()
                                            .text_color(c_accent())
                                            .child(format!("位置: {loc_label}")),
                                    )
                                    .child(
                                        div()
                                            .text_xs()
                                            .text_color(c_text())
                                            .child(format!("赋值: {raw_cookie}")),
                                    )
                                    .child(div().text_xs().text_color(c_muted()).child(stack)),
                            );
                        }
                    }
                }
            }

            root = root.child(
                v_flex()
                    .w_full()
                    .max_h(px(290.))
                    .bg(c_bg_card())
                    .border_1()
                    .border_color(c_border())
                    .rounded(px(8.))
                    .p_3()
                    .gap_2()
                    .child(
                        h_flex()
                            .w_full()
                            .items_center()
                            .gap_2()
                            .child(
                                div()
                                    .text_xs()
                                    .font_weight(FontWeight::BOLD)
                                    .text_color(c_accent())
                                    .child(entry.name.clone()),
                            )
                            .child(
                                div().text_xs().text_color(c_muted()).child(format!(
                                    "{} · path={} · {}",
                                    entry.domain,
                                    entry.path,
                                    format_cookie_expires(entry.expires)
                                )),
                            )
                            .child(div().flex_1())
                            .child(
                                Button::new("btn-copy-ck-val")
                                    .outline()
                                    .xsmall()
                                    .label("复制 Value")
                                    .on_click(cx.listener(move |this, _, _, cx| {
                                        cx.write_to_clipboard(ClipboardItem::new_string(
                                            copy_val.clone(),
                                        ));
                                        this.store.write().unwrap().status_text =
                                            "已复制 Cookie Value".into();
                                        cx.notify();
                                    })),
                            )
                            .child(
                                Button::new("btn-copy-ck-kv")
                                    .outline()
                                    .xsmall()
                                    .label("复制 k=v")
                                    .on_click(cx.listener(move |this, _, _, cx| {
                                        cx.write_to_clipboard(ClipboardItem::new_string(
                                            copy_kv.clone(),
                                        ));
                                        this.store.write().unwrap().status_text =
                                            "已复制 Cookie k=v".into();
                                        cx.notify();
                                    })),
                            ),
                    )
                    .child(
                        div()
                            .id("cookie-origin-detail-scroll")
                            .flex_1()
                            .min_h_0()
                            .w_full()
                            .overflow_y_scroll()
                            .child(
                                v_flex()
                                    .w_full()
                                    .gap_2()
                                    .child(
                                        div()
                                            .w_full()
                                            .bg(c_bg_app())
                                            .rounded(px(6.))
                                            .p_2()
                                            .text_xs()
                                            .text_color(c_text())
                                            .child(entry.value),
                                    )
                                    .child(origin_list),
                            ),
                    ),
            );
        }

        root
    }
}

impl Drop for InspectorApp {
    fn drop(&mut self) {
        if let Some(tx) = self.cmd_tx.take() {
            let _ = tx.try_send(RecorderCmd::Stop);
        }
        if let Some(mut child) = self.browser_child.take() {
            kill_browser_process(&mut child);
        }
    }
}

impl Render for InspectorApp {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let (is_rec, status_text, total, filtered, selected) = {
            let s = self.store.read().unwrap();
            let list: Vec<NetworkRecord> = s
                .network
                .iter()
                .filter(|r| {
                    r.matches_query(&self.search_query)
                        && (!self.only_xhr || r.is_xhr_or_fetch())
                        && (!self.hide_static || !r.is_static_asset())
                })
                .cloned()
                .collect();
            let sel = self
                .selected_seq
                .and_then(|seq| s.network.iter().find(|r| r.seq == seq).cloned());
            (
                s.is_recording,
                s.status_text.clone(),
                s.network.len(),
                Arc::new(list),
                sel,
            )
        };

        v_flex()
            .id("inspector-root")
            .track_focus(&self.focus_handle)
            .on_action(cx.listener(Self::on_ctx_delete_req))
            .on_action(cx.listener(Self::on_ctx_delete_host))
            .on_action(cx.listener(Self::on_ctx_keep_only_host))
            .on_action(cx.listener(Self::on_ctx_copy_url))
            .on_action(cx.listener(Self::on_ctx_copy_curl))
            .on_action(cx.listener(Self::on_ctx_copy_body))
            .size_full()
            .bg(cx.theme().background)
            .text_color(c_text())
            .child(self.render_toolbar(is_rec, status_text, cx))
            .child(
                div().flex_1().min_h_0().w_full().child(
                    h_resizable("main-split")
                        .child(
                            resizable_panel()
                                .size(px(540.))
                                .size_range(px(340.)..px(860.))
                                .child(self.render_request_list(filtered, total, cx)),
                        )
                        .child(resizable_panel().child(self.render_detail_panel(selected, cx))),
                ),
            )
    }
}

fn render_kv_section(title: &str, value: &serde_json::Value) -> Div {
    let mut box_el = v_flex()
        .w_full()
        .bg(c_bg_app())
        .border_1()
        .border_color(c_border())
        .rounded(px(8.))
        .overflow_hidden();

    if let Some(obj) = value.as_object() {
        if obj.is_empty() {
            box_el = box_el
                .p_3()
                .child(div().text_xs().text_color(c_muted()).child("(空)"));
        } else {
            let mut keys: Vec<&String> = obj.keys().collect();
            keys.sort();
            for (i, k) in keys.into_iter().enumerate() {
                let v = &obj[k];
                let v_str = v
                    .as_str()
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| v.to_string());
                let is_cookie_header = matches!(
                    k.to_ascii_lowercase().as_str(),
                    "set-cookie" | "cookie"
                );
                let key_color = if is_cookie_header {
                    c_orange()
                } else {
                    c_accent()
                };

                box_el = box_el.child(
                    h_flex()
                        .w_full()
                        .px_3()
                        .py(px(5.))
                        .gap_3()
                        .items_start()
                        .bg(if i % 2 == 1 {
                            c_bg_row_alt()
                        } else {
                            c_bg_app()
                        })
                        .child(
                            div()
                                .w(px(190.))
                                .flex_shrink_0()
                                .text_xs()
                                .font_weight(FontWeight::SEMIBOLD)
                                .text_color(key_color)
                                .child(k.clone()),
                        )
                        .child(
                            div()
                                .flex_1()
                                .min_w_0()
                                .text_xs()
                                .text_color(c_text())
                                .child(v_str),
                        ),
                );
            }
        }
    } else {
        let raw = serde_json::to_string_pretty(value).unwrap_or_default();
        box_el = box_el
            .p_3()
            .child(div().text_xs().text_color(c_text()).child(raw));
    }

    v_flex()
        .w_full()
        .gap_2()
        .child(
            div()
                .text_xs()
                .font_weight(FontWeight::BOLD)
                .text_color(c_text())
                .child(title.to_string()),
        )
        .child(box_el)
}

fn render_empty_section(title: &str, msg: &str) -> Div {
    v_flex()
        .w_full()
        .gap_2()
        .child(
            div()
                .text_xs()
                .font_weight(FontWeight::BOLD)
                .text_color(c_text())
                .child(title.to_string()),
        )
        .child(
            div()
                .w_full()
                .bg(c_bg_app())
                .border_1()
                .border_color(c_border())
                .rounded(px(8.))
                .p_3()
                .text_xs()
                .text_color(c_muted())
                .child(msg.to_string()),
        )
}

fn render_code_section(
    title: &str,
    content: &str,
    copy_btn: Option<(
        &'static str,
        impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    )>,
) -> Div {
    let mut header = h_flex().w_full().items_center().justify_between().child(
        div()
            .text_xs()
            .font_weight(FontWeight::BOLD)
            .text_color(c_text())
            .child(title.to_string()),
    );

    if let Some((id, handler)) = copy_btn {
        header = header.child(
            Button::new(id)
                .outline()
                .xsmall()
                .label("复制全部")
                .on_click(handler),
        );
    }

    v_flex()
        .w_full()
        .gap_2()
        .child(header)
        .child(
            div()
                .w_full()
                .bg(c_bg_app())
                .border_1()
                .border_color(c_border())
                .rounded(px(8.))
                .p_3()
                .text_xs()
                .text_color(c_text())
                .child(content.to_string()),
        )
}

fn main() {
    #[cfg(target_os = "windows")]
    if inspector_core::launcher::maybe_run_internal_webview() {
        return;
    }

    gpui_kit::application()
        .with_assets(gpui_kit::assets::Assets)
        .run(|cx| {
            gpui_kit::init(cx);
            Theme::change(ThemeMode::Dark, None, cx);

            let bounds = Bounds::centered(None, size(px(1380.), px(860.)), cx);
            let options = WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                titlebar: Some(TitlebarOptions {
                    title: Some("CDP Inspector — 浏览器抓包与逆向分析工具".into()),
                    ..Default::default()
                }),
                window_min_size: Some(size(px(960.), px(600.))),
                ..Default::default()
            };

            gpui_kit::open_window(options, cx, |window, cx| {
                cx.new(|cx| InspectorApp::new(window, cx))
            })
            .expect("打开主窗口失败");

            cx.activate(true);
        });
}