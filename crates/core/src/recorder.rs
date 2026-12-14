use crate::store::{NetworkRecord, SharedStore, StorageEventRecord, WsFrameRecord};
use futures::StreamExt;
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

use chromiumoxide::browser::Browser;
use chromiumoxide::cdp::browser_protocol::{
    dom_storage::{
        EnableParams as DomStorageEnable, EventDomStorageItemAdded, EventDomStorageItemRemoved,
        EventDomStorageItemUpdated, EventDomStorageItemsCleared, StorageId,
    },
    network::{
        EnableParams as NetworkEnable, EventLoadingFailed, EventRequestWillBeSent,
        EventRequestWillBeSentExtraInfo, EventResponseReceived, EventResponseReceivedExtraInfo,
        EventWebSocketFrameReceived, EventWebSocketFrameSent, GetRequestPostDataParams,
        SetCacheDisabledParams,
    },
    page::{EnableParams as PageEnable, EventLoadEventFired, NavigateParams},
    storage::GetCookiesParams,
};
use chromiumoxide::cdp::js_protocol::debugger::EnableParams as DebuggerEnable;

#[derive(Debug)]
pub enum RecorderCmd {
    /// 立刻抓取一次当前所有标签页最新的 Cookies 和 localStorage
    SnapshotNow,
    /// 抓取最终快照并退出录制循环
    Stop,
}

pub type NotifyFn = Arc<dyn Fn() + Send + Sync>;

#[derive(Deserialize)]
struct PageStoragePayload {
    origin: String,
    items: HashMap<String, String>,
}

const READ_LOCAL_STORAGE_JS: &str = r#"(() => {
    try {
        const origin = window.location.origin;
        if (!origin || origin === 'null') return '';
        const items = {};
        const ls = window.localStorage;
        for (let i = 0; i < ls.length; i++) {
            const k = ls.key(i);
            if (k !== null) {
                items[k] = ls.getItem(k) ?? '';
            }
        }
        return JSON.stringify({ origin, items });
    } catch (e) {
        return '';
    }
})()"#;

fn resolve_storage_origin(sid: &StorageId) -> String {
    if let Some(o) = sid.security_origin.as_deref() {
        if !o.is_empty() {
            return o.to_string();
        }
    }
    if let Some(sk) = sid.storage_key.as_ref() {
        let s = sk.inner().trim_end_matches('/');
        if !s.is_empty() {
            return s.to_string();
        }
    }
    "(unknown)".to_string()
}

pub async fn wait_for_cdp_port(
    port: u16,
    timeout_secs: u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
    while tokio::time::Instant::now() < deadline {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            tokio::time::sleep(Duration::from_millis(250)).await;
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    Err(format!("等待 127.0.0.1:{port} 就绪超时").into())
}

pub async fn run_cdp_recorder(
    port: u16,
    target_url: String,
    store: SharedStore,
    mut cmd_rx: mpsc::Receiver<RecorderCmd>,
    on_update: Option<NotifyFn>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let notify = move || {
        if let Some(cb) = &on_update {
            cb();
        }
    };

    {
        let mut s = store.write().unwrap();
        s.status_text = format!("正在连接 CDP 127.0.0.1:{port}...");
    }
    notify();

    wait_for_cdp_port(port, 15).await?;
    let (browser, mut handler) = Browser::connect(format!("http://127.0.0.1:{port}")).await?;

    let (cdp_closed_tx, mut cdp_closed_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        while let Some(ev) = handler.next().await {
            if ev.is_err() {
                break;
            }
        }
        let _ = cdp_closed_tx.send(());
    });

    let page = loop {
        let pages = browser.pages().await?;
        if let Some(p) = pages.into_iter().next() {
            break p;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    };

    // 关键：同时开启 Page、Network、DOMStorage、Debugger 域
    let _ = page.execute(PageEnable::default()).await;
    page.execute(
        NetworkEnable::builder()
            .max_total_buffer_size(200 * 1024 * 1024)
            .max_resource_buffer_size(50 * 1024 * 1024)
            .build(),
    )
    .await?;
    page.execute(SetCacheDisabledParams::new(true)).await?;
    let _ = page.execute(DomStorageEnable::default()).await;
    let _ = page.execute(DebuggerEnable::default()).await;

    {
        let mut s = store.write().unwrap();
        s.is_recording = true;
        s.status_text = format!("录制中 (CDP :{port})");
    }
    notify();

    // === 1. 请求监听（含重定向响应回填） ===
    let mut req_stream = page.event_listener::<EventRequestWillBeSent>().await?;
    let st = store.clone();
    let cb = notify.clone();
    let page_req = page.clone();
    tokio::spawn(async move {
        while let Some(ev) = req_stream.next().await {
            let req_id_str = ev.request_id.inner().to_string();

            // 如果是 301/302/307/308 重定向，先将上一跳的响应状态码和头回填到前一条记录！
            if let Some(redir) = &ev.redirect_response {
                st.write().unwrap().update_response(
                    &req_id_str,
                    redir.status,
                    redir.mime_type.clone(),
                    serde_json::to_value(&redir.headers).ok(),
                    ev.r#type.as_ref().map(|t| format!("{t:?}")),
                );
            }

            let has_post = ev.request.has_post_data.unwrap_or(false);
            let rec = NetworkRecord {
                seq: 0,
                timestamp: chrono::Utc::now().timestamp_millis(),
                request_id: req_id_str.clone(),
                url: ev.request.url.clone(),
                method: ev.request.method.clone(),
                resource_type: ev
                    .r#type
                    .as_ref()
                    .map(|t| format!("{t:?}"))
                    .unwrap_or_default(),
                request_headers: serde_json::to_value(&ev.request.headers).unwrap_or_default(),
                post_data: None,
                initiator: serde_json::to_value(&ev.initiator).unwrap_or_default(),
                ..Default::default()
            };
            st.write().unwrap().push_request(rec);
            cb();

            if has_post {
                let page_p = page_req.clone();
                let st_p = st.clone();
                let cb_p = cb.clone();
                let req_id = ev.request_id.clone();
                tokio::spawn(async move {
                    if let Ok(resp) = page_p.execute(GetRequestPostDataParams::new(req_id)).await {
                        st_p.write()
                            .unwrap()
                            .update_post_data(&req_id_str, resp.result.post_data);
                        cb_p();
                    }
                });
            }
        }
    });

    // === 2. 响应头监听（同时补全 resource_type） ===
    let mut resp_stream = page.event_listener::<EventResponseReceived>().await?;
    let st = store.clone();
    let cb = notify.clone();
    tokio::spawn(async move {
        while let Some(ev) = resp_stream.next().await {
            st.write().unwrap().update_response(
                ev.request_id.inner(),
                ev.response.status,
                ev.response.mime_type.clone(),
                serde_json::to_value(&ev.response.headers).ok(),
                Some(format!("{:?}", ev.r#type)),
            );
            cb();
        }
    });

    // === 3.1 监听 RequestWillBeSentExtraInfo（抓真实 Cookie 请求头） ===
    let mut req_extra = page
        .event_listener::<EventRequestWillBeSentExtraInfo>()
        .await?;
    let st = store.clone();
    let cb = notify.clone();
    tokio::spawn(async move {
        while let Some(ev) = req_extra.next().await {
            if let Ok(headers) = serde_json::to_value(&ev.headers) {
                st.write()
                    .unwrap()
                    .merge_request_extra_info(ev.request_id.inner(), headers);
                cb();
            }
        }
    });

    // === 3.2 监听 ResponseReceivedExtraInfo（抓完整 Set-Cookie 响应头） ===
    let mut resp_extra = page
        .event_listener::<EventResponseReceivedExtraInfo>()
        .await?;
    let st = store.clone();
    let cb = notify.clone();
    tokio::spawn(async move {
        while let Some(ev) = resp_extra.next().await {
            if let Ok(headers) = serde_json::to_value(&ev.headers) {
                st.write().unwrap().merge_response_extra_info(
                    ev.request_id.inner(),
                    ev.status_code,
                    headers,
                );
                cb();
            }
        }
    });

    // === 3.3 监听 LoadingFailed（标记失败/取消请求，不再永远显示 ...） ===
    let mut fail_stream = page.event_listener::<EventLoadingFailed>().await?;
    let st = store.clone();
    let cb = notify.clone();
    tokio::spawn(async move {
        while let Some(ev) = fail_stream.next().await {
            st.write().unwrap().mark_loading_failed(
                ev.request_id.inner(),
                ev.error_text.clone(),
                ev.canceled.unwrap_or(false),
            );
            cb();
        }
    });

    // === 4. WebSocket ===
    let mut ws_sent = page.event_listener::<EventWebSocketFrameSent>().await?;
    let st = store.clone();
    let cb = notify.clone();
    tokio::spawn(async move {
        while let Some(ev) = ws_sent.next().await {
            st.write().unwrap().websocket_frames.push(WsFrameRecord {
                timestamp: chrono::Utc::now().timestamp_millis(),
                request_id: ev.request_id.inner().to_string(),
                direction: "sent".into(),
                payload: ev.response.payload_data.clone(),
            });
            cb();
        }
    });

    let mut ws_recv = page.event_listener::<EventWebSocketFrameReceived>().await?;
    let st = store.clone();
    let cb = notify.clone();
    tokio::spawn(async move {
        while let Some(ev) = ws_recv.next().await {
            st.write().unwrap().websocket_frames.push(WsFrameRecord {
                timestamp: chrono::Utc::now().timestamp_millis(),
                request_id: ev.request_id.inner().to_string(),
                direction: "received".into(),
                payload: ev.response.payload_data.clone(),
            });
            cb();
        }
    });

    // === 5. DOMStorage 实时事件监听（兼容 securityOrigin 为空时回退 storageKey） ===
    let mut ls_added = page.event_listener::<EventDomStorageItemAdded>().await?;
    let st = store.clone();
    let cb = notify.clone();
    tokio::spawn(async move {
        while let Some(ev) = ls_added.next().await {
            let origin = resolve_storage_origin(&ev.storage_id);
            let mut w = st.write().unwrap();
            if ev.storage_id.is_local_storage {
                w.mirrored_local_storage
                    .entry(origin.clone())
                    .or_default()
                    .insert(ev.key.clone(), ev.new_value.clone());
            }
            w.storage_timeline.push(StorageEventRecord {
                timestamp: chrono::Utc::now().timestamp_millis(),
                action: "added".into(),
                is_local_storage: ev.storage_id.is_local_storage,
                origin,
                key: Some(ev.key.clone()),
                old_value: None,
                new_value: Some(ev.new_value.clone()),
            });
            drop(w);
            cb();
        }
    });

    let mut ls_updated = page.event_listener::<EventDomStorageItemUpdated>().await?;
    let st = store.clone();
    let cb = notify.clone();
    tokio::spawn(async move {
        while let Some(ev) = ls_updated.next().await {
            let origin = resolve_storage_origin(&ev.storage_id);
            let mut w = st.write().unwrap();
            if ev.storage_id.is_local_storage {
                w.mirrored_local_storage
                    .entry(origin.clone())
                    .or_default()
                    .insert(ev.key.clone(), ev.new_value.clone());
            }
            w.storage_timeline.push(StorageEventRecord {
                timestamp: chrono::Utc::now().timestamp_millis(),
                action: "updated".into(),
                is_local_storage: ev.storage_id.is_local_storage,
                origin,
                key: Some(ev.key.clone()),
                old_value: Some(ev.old_value.clone()),
                new_value: Some(ev.new_value.clone()),
            });
            drop(w);
            cb();
        }
    });

    let mut ls_removed = page.event_listener::<EventDomStorageItemRemoved>().await?;
    let st = store.clone();
    let cb = notify.clone();
    tokio::spawn(async move {
        while let Some(ev) = ls_removed.next().await {
            let origin = resolve_storage_origin(&ev.storage_id);
            let mut w = st.write().unwrap();
            if ev.storage_id.is_local_storage {
                if let Some(m) = w.mirrored_local_storage.get_mut(&origin) {
                    m.remove(&ev.key);
                }
            }
            w.storage_timeline.push(StorageEventRecord {
                timestamp: chrono::Utc::now().timestamp_millis(),
                action: "removed".into(),
                is_local_storage: ev.storage_id.is_local_storage,
                origin,
                key: Some(ev.key.clone()),
                old_value: None,
                new_value: None,
            });
            drop(w);
            cb();
        }
    });

    let mut ls_cleared = page.event_listener::<EventDomStorageItemsCleared>().await?;
    let st = store.clone();
    let cb = notify.clone();
    tokio::spawn(async move {
        while let Some(ev) = ls_cleared.next().await {
            let origin = resolve_storage_origin(&ev.storage_id);
            let mut w = st.write().unwrap();
            if ev.storage_id.is_local_storage {
                w.mirrored_local_storage.remove(&origin);
            }
            w.storage_timeline.push(StorageEventRecord {
                timestamp: chrono::Utc::now().timestamp_millis(),
                action: "cleared".into(),
                is_local_storage: ev.storage_id.is_local_storage,
                origin,
                key: None,
                old_value: None,
                new_value: None,
            });
            drop(w);
            cb();
        }
    });

    // === 6. 监听页面加载完成，触发即时快照 ===
    let mut load_stream = page.event_listener::<EventLoadEventFired>().await?;
    let (load_tx, mut load_rx) = mpsc::channel::<()>(8);
    tokio::spawn(async move {
        while load_stream.next().await.is_some() {
            let _ = load_tx.try_send(());
        }
    });

    // 所有 CDP 域和事件监听全部挂好后再开始导航，100% 捕获首包（含 403 5s 盾、301/302、首包 Set-Cookie）
    let trimmed_url = target_url.trim();
    if !trimmed_url.is_empty() && trimmed_url != "about:blank" {
        let nav_url = if trimmed_url.contains("://") {
            trimmed_url.to_string()
        } else {
            format!("http://{trimmed_url}")
        };
        let _ = page.execute(NavigateParams::new(nav_url)).await;
    }

    // 抓取全量 Cookies + 遍历所有已打开标签页的 localStorage 并合并到镜像表
    let capture_snapshot = || async {
        let mut changed = false;

        // 1) 全域名 Cookies (含 HttpOnly)
        if let Ok(Ok(res)) = tokio::time::timeout(
            Duration::from_secs(2),
            page.execute(GetCookiesParams::default()),
        )
        .await
        {
            if let Ok(val) = serde_json::to_value(res.result.cookies) {
                let mut w = store.write().unwrap();
                if w.final_cookies != val {
                    w.final_cookies = val;
                    changed = true;
                }
            }
        }

        // 2) 遍历所有打开的 Tab 抓取 localStorage（解决多标签/跳转漏抓问题）
        let pages_to_scan =
            match tokio::time::timeout(Duration::from_secs(1), browser.pages()).await {
                Ok(Ok(list)) if !list.is_empty() => list,
                _ => vec![page.clone()],
            };

        for p in pages_to_scan {
            if let Ok(Ok(eval_res)) =
                tokio::time::timeout(Duration::from_secs(2), p.evaluate(READ_LOCAL_STORAGE_JS))
                    .await
            {
                if let Ok(json_str) = eval_res.into_value::<String>() {
                    if !json_str.is_empty() {
                        if let Ok(payload) = serde_json::from_str::<PageStoragePayload>(&json_str) {
                            let mut w = store.write().unwrap();
                            if w.sync_origin_local_storage(payload.origin, payload.items.clone()) {
                                changed = true;
                            }
                            w.final_page_local_storage =
                                serde_json::to_value(&payload.items).unwrap_or_default();
                        }
                    }
                }
            }
        }

        if changed {
            notify();
        }
    };

    // 每 3 秒同步一次（兼顾 SPA 动态写入 + 页面既有键值），且页面加载完成立刻同步
    let mut snapshot_ticker = tokio::time::interval(Duration::from_secs(3));
    snapshot_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut closed_by_browser = false;

    loop {
        tokio::select! {
            _ = &mut cdp_closed_rx => {
                closed_by_browser = true;
                break;
            }
            Some(_) = load_rx.recv() => {
                capture_snapshot().await;
            }
            _ = snapshot_ticker.tick() => {
                capture_snapshot().await;
            }
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(RecorderCmd::SnapshotNow) => {
                        capture_snapshot().await;
                        store.write().unwrap().status_text = "已刷新最新 Cookies & localStorage".into();
                        notify();
                    }
                    Some(RecorderCmd::Stop) | None => {
                        capture_snapshot().await;
                        break;
                    }
                }
            }
        }
    }

    {
        let mut s = store.write().unwrap();
        s.is_recording = false;
        s.status_text = if closed_by_browser {
            "浏览器已关闭，录制自动停止（可继续筛选/导出）".into()
        } else {
            "已停止录制".into()
        };
    }
    notify();

    Ok(())
}
