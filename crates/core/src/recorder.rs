use crate::store::{NetworkRecord, SharedStore, StorageEventRecord, WsFrameRecord};
use futures::StreamExt;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

use chromiumoxide::browser::Browser;
use chromiumoxide::cdp::browser_protocol::{
    dom_storage::{
        EnableParams as DomStorageEnable, EventDomStorageItemAdded,
        EventDomStorageItemRemoved, EventDomStorageItemUpdated,
        EventDomStorageItemsCleared,
    },
    network::{
        EnableParams as NetworkEnable, EventLoadingFinished,
        EventRequestWillBeSent, EventResponseReceived,
        EventWebSocketFrameReceived, EventWebSocketFrameSent,
        GetRequestPostDataParams, GetResponseBodyParams, SetCacheDisabledParams,
    },
    storage::GetCookiesParams,
};
use chromiumoxide::cdp::js_protocol::debugger::EnableParams as DebuggerEnable;

#[derive(Debug)]
pub enum RecorderCmd {
    /// 立刻抓取一次当前页面最新的 Cookies 和 localStorage
    SnapshotNow,
    /// 抓取最终快照并退出录制循环
    Stop,
}

pub type NotifyFn = Arc<dyn Fn() + Send + Sync>;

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

    // 监听底层 CDP WebSocket 断开（浏览器关闭时自动触发）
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

    page.execute(
        NetworkEnable::builder()
            .max_total_buffer_size(200 * 1024 * 1024)
            .max_resource_buffer_size(50 * 1024 * 1024)
            .build(),
    )
    .await?;
    page.execute(SetCacheDisabledParams::new(true)).await?;
    page.execute(DomStorageEnable::default()).await?;
    let _ = page.execute(DebuggerEnable::default()).await;

    {
        let mut s = store.write().unwrap();
        s.is_recording = true;
        s.status_text = format!("录制中 (CDP :{port})");
    }
    notify();

    // === 1. 请求监听 ===
    let mut req_stream = page.event_listener::<EventRequestWillBeSent>().await?;
    let st = store.clone();
    let cb = notify.clone();
    let page_req = page.clone();
    tokio::spawn(async move {
        while let Some(ev) = req_stream.next().await {
            let req_id_str = ev.request_id.inner().to_string();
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
                    if let Ok(resp) = page_p
                        .execute(GetRequestPostDataParams::new(req_id))
                        .await
                    {
                        st_p.write()
                            .unwrap()
                            .update_post_data(&req_id_str, resp.result.post_data);
                        cb_p();
                    }
                });
            }
        }
    });

    // === 2. 响应头监听 ===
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
            );
            cb();
        }
    });

    // === 3. 响应体拉取 ===
    let mut fin_stream = page.event_listener::<EventLoadingFinished>().await?;
    let st = store.clone();
    let cb = notify.clone();
    let page_fin = page.clone();
    tokio::spawn(async move {
        while let Some(ev) = fin_stream.next().await {
            if st.read().unwrap().deleted_ids.contains(ev.request_id.inner()) {
                continue;
            }
            if let Ok(resp) = page_fin
                .execute(GetResponseBodyParams::new(ev.request_id.clone()))
                .await
            {
                st.write().unwrap().update_body(
                    ev.request_id.inner(),
                    resp.result.body,
                    resp.result.base64_encoded,
                );
                cb();
            }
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

    // === 5. DOMStorage ===
    let mut ls_added = page.event_listener::<EventDomStorageItemAdded>().await?;
    let st = store.clone();
    let cb = notify.clone();
    tokio::spawn(async move {
        while let Some(ev) = ls_added.next().await {
            let origin = ev.storage_id.security_origin.clone().unwrap_or_default();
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
            let origin = ev.storage_id.security_origin.clone().unwrap_or_default();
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
            let origin = ev.storage_id.security_origin.clone().unwrap_or_default();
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
            let origin = ev.storage_id.security_origin.clone().unwrap_or_default();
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

    let capture_snapshot = || async {
        let cookies = tokio::time::timeout(
            Duration::from_secs(2),
            page.execute(GetCookiesParams::default()),
        )
        .await
        .ok()
        .and_then(|r| r.ok())
        .map(|r| serde_json::to_value(r.result.cookies).unwrap_or_default())
        .unwrap_or(serde_json::Value::Null);

        let ls = tokio::time::timeout(
            Duration::from_secs(2),
            page.evaluate("(() => ({ ...window.localStorage }))()"),
        )
        .await
        .ok()
        .and_then(|r| r.ok())
        .and_then(|r| r.into_value().ok())
        .unwrap_or(serde_json::Value::Null);

        let mut w = store.write().unwrap();
        if !cookies.is_null() {
            w.final_cookies = cookies;
        }
        if !ls.is_null() {
            w.final_page_local_storage = ls;
        }
    };

    // 启动后先抓一次初始快照，避免直接关浏览器后 Cookie 为空
    let mut snapshot_ticker = tokio::time::interval(Duration::from_secs(8));
    snapshot_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut closed_by_browser = false;

    // === 6. 响应控制命令 / 定时快照 / 浏览器关闭断连 ===
    loop {
        tokio::select! {
            _ = &mut cdp_closed_rx => {
                closed_by_browser = true;
                break;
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