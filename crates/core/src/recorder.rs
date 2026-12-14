use crate::store::{NetworkRecord, SharedStore, StorageEventRecord, WsFrameRecord};
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;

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

#[derive(Deserialize)]
struct JsCookieWritePayload {
    api: String,
    raw: String,
    #[serde(rename = "pageUrl")]
    page_url: String,
    stack: String,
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

/// 在页面任何 JS 执行前注入：拦截 document.cookie 和 cookieStore.set，捕获精确调用栈
const COOKIE_WRITE_HOOK_JS: &str = r#"(() => {
    try {
        const report = window.__cdp_cookie_write;
        if (typeof report !== 'function') return;
        try { delete window.__cdp_cookie_write; } catch (_) {}

        const send = (api, raw) => {
            try {
                const stack = (new Error()).stack || '';
                report(JSON.stringify({
                    api,
                    raw: String(raw),
                    pageUrl: String(location.href || ''),
                    stack
                }));
            } catch (_) {}
        };

        const proto = Document.prototype;
        const desc = Object.getOwnPropertyDescriptor(proto, 'cookie')
            || (typeof HTMLDocument !== 'undefined' && Object.getOwnPropertyDescriptor(HTMLDocument.prototype, 'cookie'));

        if (desc && desc.configurable && typeof desc.set === 'function' && typeof desc.get === 'function') {
            Object.defineProperty(proto, 'cookie', {
                configurable: true,
                enumerable: true,
                get() {
                    return desc.get.call(this);
                },
                set(val) {
                    send('document.cookie', val);
                    return desc.set.call(this, val);
                }
            });
        }

        if (window.cookieStore && typeof window.cookieStore.set === 'function') {
            const origSet = window.cookieStore.set.bind(window.cookieStore);
            window.cookieStore.set = function(...args) {
                try {
                    const first = args[0];
                    const raw = typeof first === 'string'
                        ? (first + '=' + (args[1] ?? ''))
                        : (first && first.name ? (first.name + '=' + (first.value ?? '')) : '');
                    if (raw) send('cookieStore.set', raw);
                } catch (_) {}
                return origSet(...args);
            };
        }
    } catch (_) {}
})();"#;

fn try_parse_http_json(buf: &[u8]) -> Option<Value> {
    let header_end = buf.windows(4).position(|w| w == b"\r\n\r\n")?;
    let headers_str = std::str::from_utf8(&buf[..header_end]).ok()?;
    let body = &buf[header_end + 4..];

    for line in headers_str.lines() {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                if let Ok(len) = v.trim().parse::<usize>() {
                    if body.len() < len {
                        return None;
                    }
                    return serde_json::from_slice(&body[..len]).ok();
                }
            }
        }
    }

    serde_json::from_slice(body).ok()
}

async fn http_get_json(port: u16, path: &str) -> Result<Value, String> {
    let mut stream = tokio::time::timeout(
        Duration::from_secs(1),
        tokio::net::TcpStream::connect(("127.0.0.1", port)),
    )
    .await
    .map_err(|_| "TCP 连接超时".to_string())?
    .map_err(|e| format!("TCP 连接失败: {e}"))?;

    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| format!("发送请求失败: {e}"))?;

    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];
    let read_deadline = tokio::time::Instant::now() + Duration::from_secs(2);

    loop {
        let remain = read_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remain.is_zero() {
            break;
        }
        match tokio::time::timeout(remain, stream.read(&mut tmp)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => {
                buf.extend_from_slice(&tmp[..n]);
                if let Some(val) = try_parse_http_json(&buf) {
                    return Ok(val);
                }
            }
            Ok(Err(e)) => return Err(format!("读取响应失败: {e}")),
            Err(_) => break,
        }
    }

    if let Some(val) = try_parse_http_json(&buf) {
        return Ok(val);
    }

    let preview: String = String::from_utf8_lossy(&buf).chars().take(160).collect();
    Err(format!("解析失败 ({} bytes): {preview}", buf.len()))
}

/// 获取 http://127.0.0.1:{port}/json/version 中的浏览器根 WebSocket URL
async fn fetch_browser_ws_url(
    port: u16,
    timeout_secs: u64,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
    let mut last_err = String::new();

    while tokio::time::Instant::now() < deadline {
        match http_get_json(port, "/json/version").await {
            Ok(v) => {
                if let Some(ws) = v["webSocketDebuggerUrl"].as_str() {
                    return Ok(ws.to_string());
                }
                last_err = format!("缺少 webSocketDebuggerUrl: {v}");
            }
            Err(e) => {
                last_err = e;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    Err(format!("等待 127.0.0.1:{port}/json/version 就绪超时 ({last_err})").into())
}

/// 轻量级直连 CDP JSON-RPC 客户端（完整支持多 Target 扁平化 sessionId 路由）
#[derive(Clone)]
struct CdpClient {
    next_id: Arc<AtomicU64>,
    tx: mpsc::UnboundedSender<String>,
    pending: Arc<StdMutex<HashMap<u64, oneshot::Sender<Result<Value, String>>>>>,
}

impl CdpClient {
    async fn send(
        &self,
        session_id: Option<&str>,
        method: &str,
        params: Value,
    ) -> Result<Value, String> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (resp_tx, resp_rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id, resp_tx);

        let mut msg = json!({
            "id": id,
            "method": method,
            "params": params,
        });
        if let Some(sid) = session_id {
            msg["sessionId"] = json!(sid);
        }

        if self.tx.send(msg.to_string()).is_err() {
            self.pending.lock().unwrap().remove(&id);
            return Err("CDP WebSocket 已断开".into());
        }

        match tokio::time::timeout(Duration::from_secs(5), resp_rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err("CDP 响应通道关闭".into()),
            Err(_) => {
                self.pending.lock().unwrap().remove(&id);
                Err(format!("CDP 命令超时: {method}"))
            }
        }
    }
}

struct SessionTracker {
    attached_sessions: RwLock<HashSet<String>>,
    attached_targets: RwLock<HashSet<String>>,
    page_sessions: RwLock<Vec<String>>,
    first_page_tx: StdMutex<Option<oneshot::Sender<String>>>,
}

impl SessionTracker {
    fn new(first_page_tx: oneshot::Sender<String>) -> Arc<Self> {
        Arc::new(Self {
            attached_sessions: RwLock::new(HashSet::new()),
            attached_targets: RwLock::new(HashSet::new()),
            page_sessions: RwLock::new(Vec::new()),
            first_page_tx: StdMutex::new(Some(first_page_tx)),
        })
    }
}

fn setup_attached_session(
    cdp: CdpClient,
    tracker: Arc<SessionTracker>,
    session_id: String,
    target_id: String,
    target_type: String,
    waiting_for_debugger: bool,
) {
    {
        let mut sessions = tracker.attached_sessions.write().unwrap();
        if !sessions.insert(session_id.clone()) {
            return;
        }
        tracker.attached_targets.write().unwrap().insert(target_id);
    }

    tokio::spawn(async move {
        let sid = session_id.as_str();
        let is_page = target_type == "page";
        let is_frame_or_page = matches!(target_type.as_str(), "page" | "iframe");
        let is_network_target = matches!(
            target_type.as_str(),
            "page" | "iframe" | "worker" | "service_worker" | "shared_worker"
        );

        if is_network_target {
            let _ = cdp
                .send(
                    Some(sid),
                    "Network.enable",
                    json!({
                        "maxTotalBufferSize": 200 * 1024 * 1024,
                        "maxResourceBufferSize": 50 * 1024 * 1024
                    }),
                )
                .await;
            let _ = cdp
                .send(
                    Some(sid),
                    "Network.setCacheDisabled",
                    json!({ "cacheDisabled": true }),
                )
                .await;

            if is_frame_or_page {
                let _ = cdp
                    .send(
                        Some(sid),
                        "Fetch.enable",
                        json!({
                            "patterns": [
                                { "urlPattern": "*", "resourceType": "Document", "requestStage": "Response" },
                                { "urlPattern": "*", "resourceType": "XHR", "requestStage": "Response" },
                                { "urlPattern": "*", "resourceType": "Fetch", "requestStage": "Response" },
                                { "urlPattern": "*", "resourceType": "Script", "requestStage": "Response" },
                                { "urlPattern": "*", "resourceType": "Other", "requestStage": "Response" }
                            ]
                        }),
                    )
                    .await;

                // 递归自动附着子 iframe 与 Web Worker
                let _ = cdp
                    .send(
                        Some(sid),
                        "Target.setAutoAttach",
                        json!({
                            "autoAttach": true,
                            "waitForDebuggerOnStart": true,
                            "flatten": true
                        }),
                    )
                    .await;

                // 挂载 JS document.cookie / cookieStore.set 写入溯源 Hook
                let _ = cdp.send(Some(sid), "Runtime.enable", json!({})).await;
                let _ = cdp
                    .send(
                        Some(sid),
                        "Runtime.addBinding",
                        json!({ "name": "__cdp_cookie_write" }),
                    )
                    .await;
                let _ = cdp.send(Some(sid), "Page.enable", json!({})).await;
                let _ = cdp
                    .send(
                        Some(sid),
                        "Page.addScriptToEvaluateOnNewDocument",
                        json!({ "source": COOKIE_WRITE_HOOK_JS }),
                    )
                    .await;
            }
        }

        if is_page {
            let _ = cdp.send(Some(sid), "DOMStorage.enable", json!({})).await;
            let _ = cdp.send(Some(sid), "Debugger.enable", json!({})).await;

            tracker
                .page_sessions
                .write()
                .unwrap()
                .push(session_id.clone());
            if let Some(tx) = tracker.first_page_tx.lock().unwrap().take() {
                let _ = tx.send(session_id.clone());
            }
        }

        if waiting_for_debugger {
            let _ = cdp
                .send(Some(sid), "Runtime.runIfWaitingForDebugger", json!({}))
                .await;
        }
    });
}

fn resolve_storage_origin(storage_id: &Value) -> String {
    if let Some(o) = storage_id["securityOrigin"].as_str() {
        if !o.is_empty() {
            return o.to_string();
        }
    }
    if let Some(sk) = storage_id["storageKey"].as_str() {
        let trimmed = sk.trim_end_matches('/');
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    "(unknown)".to_string()
}

#[allow(clippy::too_many_arguments)]
fn dispatch_event(
    cdp: &CdpClient,
    tracker: &Arc<SessionTracker>,
    store: &SharedStore,
    notify: &Arc<dyn Fn() + Send + Sync>,
    load_tx: &mpsc::Sender<()>,
    session_id: Option<String>,
    method: &str,
    params: Value,
) {
    match method {
        "Target.attachedToTarget" => {
            let sid = params["sessionId"].as_str().unwrap_or("").to_string();
            let tid = params["targetInfo"]["targetId"]
                .as_str()
                .unwrap_or("")
                .to_string();
            let ttype = params["targetInfo"]["type"]
                .as_str()
                .unwrap_or("")
                .to_string();
            let waiting = params["waitingForDebugger"].as_bool().unwrap_or(false);
            if !sid.is_empty() {
                setup_attached_session(cdp.clone(), tracker.clone(), sid, tid, ttype, waiting);
            }
        }
        "Target.detachedFromTarget" => {
            if let Some(sid) = params["sessionId"].as_str() {
                tracker.attached_sessions.write().unwrap().remove(sid);
                tracker.page_sessions.write().unwrap().retain(|s| s != sid);
            }
        }

        "Network.requestWillBeSent" => {
            let Some(req_id) = params["requestId"].as_str() else {
                return;
            };
            let req_id_str = req_id.to_string();
            let rtype = params["type"].as_str().unwrap_or("").to_string();

            if let Some(redir) = params.get("redirectResponse").filter(|v| v.is_object()) {
                let status = redir["status"].as_i64().unwrap_or(302);
                let mime = redir["mimeType"].as_str().unwrap_or("").to_string();
                let headers = redir.get("headers").cloned();
                store.write().unwrap().update_response(
                    &req_id_str,
                    status,
                    mime,
                    headers,
                    if rtype.is_empty() {
                        None
                    } else {
                        Some(rtype.clone())
                    },
                );
            }

            let req = &params["request"];
            let inline_post = req["postData"].as_str().map(|s| s.to_string());
            let has_post = req["hasPostData"].as_bool().unwrap_or(false);

            let rec = NetworkRecord {
                seq: 0,
                timestamp: chrono::Utc::now().timestamp_millis(),
                request_id: req_id_str.clone(),
                url: req["url"].as_str().unwrap_or("").to_string(),
                method: req["method"].as_str().unwrap_or("GET").to_string(),
                resource_type: rtype,
                request_headers: req.get("headers").cloned().unwrap_or_else(|| json!({})),
                post_data: inline_post.clone(),
                initiator: params.get("initiator").cloned().unwrap_or(Value::Null),
                ..Default::default()
            };
            store.write().unwrap().push_request(rec);
            notify();

            if has_post && inline_post.is_none() {
                let cdp_p = cdp.clone();
                let st_p = store.clone();
                let cb_p = notify.clone();
                let sid_p = session_id.clone();
                tokio::spawn(async move {
                    if let Ok(res) = cdp_p
                        .send(
                            sid_p.as_deref(),
                            "Network.getRequestPostData",
                            json!({ "requestId": req_id_str }),
                        )
                        .await
                    {
                        if let Some(pd) = res["postData"].as_str() {
                            st_p.write()
                                .unwrap()
                                .update_post_data(&req_id_str, pd.to_string());
                            cb_p();
                        }
                    }
                });
            }
        }

        "Network.responseReceived" => {
            let Some(req_id) = params["requestId"].as_str() else {
                return;
            };
            let resp = &params["response"];
            let status = resp["status"].as_i64().unwrap_or(0);
            let mime = resp["mimeType"].as_str().unwrap_or("").to_string();
            let headers = resp.get("headers").cloned();
            let rtype = params["type"].as_str().map(|s| s.to_string());
            store
                .write()
                .unwrap()
                .update_response(req_id, status, mime, headers, rtype);
            notify();
        }

        "Network.requestWillBeSentExtraInfo" => {
            if let (Some(req_id), Some(headers)) =
                (params["requestId"].as_str(), params.get("headers"))
            {
                store
                    .write()
                    .unwrap()
                    .merge_request_extra_info(req_id, headers.clone());
                notify();
            }
        }
        "Network.responseReceivedExtraInfo" => {
            if let (Some(req_id), Some(headers)) =
                (params["requestId"].as_str(), params.get("headers"))
            {
                let status_code = params["statusCode"].as_i64().unwrap_or(0);
                store.write().unwrap().merge_response_extra_info(
                    req_id,
                    status_code,
                    headers.clone(),
                );
                notify();
            }
        }

        "Fetch.requestPaused" => {
            let Some(fetch_req_id) = params["requestId"].as_str().map(|s| s.to_string()) else {
                return;
            };
            let net_id = params["networkId"].as_str().map(|s| s.to_string());
            let req_url = params["request"]["url"].as_str().unwrap_or("").to_string();
            let status = params["responseStatusCode"].as_i64();
            let has_error = params
                .get("responseErrorReason")
                .map(|v| !v.is_null())
                .unwrap_or(false);

            let is_sse = params["responseHeaders"]
                .as_array()
                .map(|arr| {
                    arr.iter().any(|h| {
                        h["name"]
                            .as_str()
                            .map(|n| n.eq_ignore_ascii_case("content-type"))
                            .unwrap_or(false)
                            && h["value"]
                                .as_str()
                                .map(|v| v.to_ascii_lowercase().contains("text/event-stream"))
                                .unwrap_or(false)
                    })
                })
                .unwrap_or(false);

            let should_read_body =
                !has_error && !is_sse && !matches!(status, Some(204) | Some(300..=399));

            let cdp_f = cdp.clone();
            let st_f = store.clone();
            let cb_f = notify.clone();
            let sid_f = session_id.clone();

            tokio::spawn(async move {
                if should_read_body {
                    if let Ok(res) = cdp_f
                        .send(
                            sid_f.as_deref(),
                            "Fetch.getResponseBody",
                            json!({ "requestId": fetch_req_id }),
                        )
                        .await
                    {
                        if let Some(body) = res["body"].as_str() {
                            let b64 = res["base64Encoded"].as_bool().unwrap_or(false);
                            if let Some(nid) = &net_id {
                                st_f.write()
                                    .unwrap()
                                    .update_body(nid, body.to_string(), b64);
                            } else {
                                st_f.write().unwrap().update_body_by_url(
                                    &req_url,
                                    body.to_string(),
                                    b64,
                                );
                            }
                            cb_f();
                        }
                    }
                }

                if cdp_f
                    .send(
                        sid_f.as_deref(),
                        "Fetch.continueResponse",
                        json!({ "requestId": fetch_req_id }),
                    )
                    .await
                    .is_err()
                {
                    let _ = cdp_f
                        .send(
                            sid_f.as_deref(),
                            "Fetch.continueRequest",
                            json!({ "requestId": fetch_req_id }),
                        )
                        .await;
                }
            });
        }

        "Network.loadingFinished" => {
            let Some(req_id) = params["requestId"].as_str() else {
                return;
            };
            let req_id_str = req_id.to_string();
            {
                let r = store.read().unwrap();
                if r.deleted_ids.contains(&req_id_str) || r.has_body(&req_id_str) {
                    return;
                }
            }
            let cdp_b = cdp.clone();
            let st_b = store.clone();
            let cb_b = notify.clone();
            let sid_b = session_id.clone();
            tokio::spawn(async move {
                if let Ok(res) = cdp_b
                    .send(
                        sid_b.as_deref(),
                        "Network.getResponseBody",
                        json!({ "requestId": req_id_str }),
                    )
                    .await
                {
                    if let Some(body) = res["body"].as_str() {
                        let b64 = res["base64Encoded"].as_bool().unwrap_or(false);
                        st_b.write()
                            .unwrap()
                            .update_body(&req_id_str, body.to_string(), b64);
                        cb_b();
                    }
                }
            });
        }

        "Network.loadingFailed" => {
            if let Some(req_id) = params["requestId"].as_str() {
                let err_text = params["errorText"].as_str().unwrap_or("").to_string();
                let canceled = params["canceled"].as_bool().unwrap_or(false);
                store
                    .write()
                    .unwrap()
                    .mark_loading_failed(req_id, err_text, canceled);
                notify();
            }
        }

        "Network.webSocketFrameSent" | "Network.webSocketFrameReceived" => {
            let direction = if method.ends_with("Sent") {
                "sent"
            } else {
                "received"
            };
            let req_id = params["requestId"].as_str().unwrap_or("").to_string();
            let payload = params["response"]["payloadData"]
                .as_str()
                .unwrap_or("")
                .to_string();
            store.write().unwrap().websocket_frames.push(WsFrameRecord {
                timestamp: chrono::Utc::now().timestamp_millis(),
                request_id: req_id,
                direction: direction.into(),
                payload,
            });
            notify();
        }

        "DOMStorage.domStorageItemAdded" => {
            let sid_obj = &params["storageId"];
            let is_ls = sid_obj["isLocalStorage"].as_bool().unwrap_or(false);
            let origin = resolve_storage_origin(sid_obj);
            let key = params["key"].as_str().unwrap_or("").to_string();
            let new_val = params["newValue"].as_str().unwrap_or("").to_string();
            let mut w = store.write().unwrap();
            if is_ls {
                w.mirrored_local_storage
                    .entry(origin.clone())
                    .or_default()
                    .insert(key.clone(), new_val.clone());
            }
            w.storage_timeline.push(StorageEventRecord {
                timestamp: chrono::Utc::now().timestamp_millis(),
                action: "added".into(),
                is_local_storage: is_ls,
                origin,
                key: Some(key),
                old_value: None,
                new_value: Some(new_val),
            });
            drop(w);
            notify();
        }
        "DOMStorage.domStorageItemUpdated" => {
            let sid_obj = &params["storageId"];
            let is_ls = sid_obj["isLocalStorage"].as_bool().unwrap_or(false);
            let origin = resolve_storage_origin(sid_obj);
            let key = params["key"].as_str().unwrap_or("").to_string();
            let old_val = params["oldValue"].as_str().unwrap_or("").to_string();
            let new_val = params["newValue"].as_str().unwrap_or("").to_string();
            let mut w = store.write().unwrap();
            if is_ls {
                w.mirrored_local_storage
                    .entry(origin.clone())
                    .or_default()
                    .insert(key.clone(), new_val.clone());
            }
            w.storage_timeline.push(StorageEventRecord {
                timestamp: chrono::Utc::now().timestamp_millis(),
                action: "updated".into(),
                is_local_storage: is_ls,
                origin,
                key: Some(key),
                old_value: Some(old_val),
                new_value: Some(new_val),
            });
            drop(w);
            notify();
        }
        "DOMStorage.domStorageItemRemoved" => {
            let sid_obj = &params["storageId"];
            let is_ls = sid_obj["isLocalStorage"].as_bool().unwrap_or(false);
            let origin = resolve_storage_origin(sid_obj);
            let key = params["key"].as_str().unwrap_or("").to_string();
            let mut w = store.write().unwrap();
            if is_ls {
                if let Some(m) = w.mirrored_local_storage.get_mut(&origin) {
                    m.remove(&key);
                }
            }
            w.storage_timeline.push(StorageEventRecord {
                timestamp: chrono::Utc::now().timestamp_millis(),
                action: "removed".into(),
                is_local_storage: is_ls,
                origin,
                key: Some(key),
                old_value: None,
                new_value: None,
            });
            drop(w);
            notify();
        }
        "DOMStorage.domStorageItemsCleared" => {
            let sid_obj = &params["storageId"];
            let is_ls = sid_obj["isLocalStorage"].as_bool().unwrap_or(false);
            let origin = resolve_storage_origin(sid_obj);
            let mut w = store.write().unwrap();
            if is_ls {
                w.mirrored_local_storage.remove(&origin);
            }
            w.storage_timeline.push(StorageEventRecord {
                timestamp: chrono::Utc::now().timestamp_millis(),
                action: "cleared".into(),
                is_local_storage: is_ls,
                origin,
                key: None,
                old_value: None,
                new_value: None,
            });
            drop(w);
            notify();
        }

        "Page.loadEventFired" => {
            let _ = load_tx.try_send(());
        }

        // 接收 JS document.cookie / cookieStore.set 写入回传
        "Runtime.bindingCalled" => {
            if params["name"].as_str() == Some("__cdp_cookie_write") {
                if let Some(payload_str) = params["payload"].as_str() {
                    if let Ok(p) = serde_json::from_str::<JsCookieWritePayload>(payload_str) {
                        store.write().unwrap().record_js_cookie_write(
                            p.api,
                            p.page_url,
                            p.raw,
                            p.stack,
                        );
                        notify();
                    }
                }
            }
        }

        _ => {}
    }
}

pub async fn run_cdp_recorder(
    port: u16,
    target_url: String,
    store: SharedStore,
    mut cmd_rx: mpsc::Receiver<RecorderCmd>,
    on_update: Option<NotifyFn>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let notify: Arc<dyn Fn() + Send + Sync> = on_update.unwrap_or_else(|| Arc::new(|| {}));

    {
        let mut s = store.write().unwrap();
        s.status_text = format!("正在连接 CDP 127.0.0.1:{port}...");
    }
    notify();

    let ws_url = fetch_browser_ws_url(port, 15).await?;

    let ws_cfg = WebSocketConfig::default()
        .max_message_size(None)
        .max_frame_size(None);
    let (ws_stream, _) =
        tokio_tungstenite::connect_async_with_config(ws_url, Some(ws_cfg), false).await?;
    let (mut ws_sink, mut ws_source) = ws_stream.split();

    let (ws_tx, mut ws_rx) = mpsc::unbounded_channel::<String>();
    let pending: Arc<StdMutex<HashMap<u64, oneshot::Sender<Result<Value, String>>>>> =
        Arc::new(StdMutex::new(HashMap::new()));

    let cdp = CdpClient {
        next_id: Arc::new(AtomicU64::new(1)),
        tx: ws_tx,
        pending: pending.clone(),
    };

    tokio::spawn(async move {
        while let Some(text) = ws_rx.recv().await {
            if ws_sink.send(Message::text(text)).await.is_err() {
                break;
            }
        }
    });

    let (first_page_tx, first_page_rx) = oneshot::channel::<String>();
    let tracker = SessionTracker::new(first_page_tx);
    let (load_tx, mut load_rx) = mpsc::channel::<()>(8);
    let (cdp_closed_tx, mut cdp_closed_rx) = oneshot::channel::<()>();

    {
        let cdp_r = cdp.clone();
        let tracker_r = tracker.clone();
        let store_r = store.clone();
        let notify_r = notify.clone();
        let pending_r = pending.clone();
        tokio::spawn(async move {
            while let Some(Ok(msg)) = ws_source.next().await {
                if let Message::Text(text) = msg {
                    let Ok(val) = serde_json::from_str::<Value>(text.as_str()) else {
                        continue;
                    };
                    if let Some(id) = val.get("id").and_then(|v| v.as_u64()) {
                        if let Some(tx) = pending_r.lock().unwrap().remove(&id) {
                            if let Some(err) = val.get("error") {
                                let _ = tx.send(Err(err.to_string()));
                            } else {
                                let _ = tx.send(Ok(val
                                    .get("result")
                                    .cloned()
                                    .unwrap_or(Value::Null)));
                            }
                        }
                    } else if let Some(method) = val.get("method").and_then(|v| v.as_str()) {
                        let sid = val
                            .get("sessionId")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string());
                        let params = val.get("params").cloned().unwrap_or(Value::Null);
                        dispatch_event(
                            &cdp_r, &tracker_r, &store_r, &notify_r, &load_tx, sid, method, params,
                        );
                    }
                } else if matches!(msg, Message::Close(_)) {
                    break;
                }
            }
            pending_r.lock().unwrap().clear();
            let _ = cdp_closed_tx.send(());
        });
    }

    let _ = cdp
        .send(
            None,
            "Target.setDiscoverTargets",
            json!({ "discover": true }),
        )
        .await;
    let _ = cdp
        .send(
            None,
            "Target.setAutoAttach",
            json!({
                "autoAttach": true,
                "waitForDebuggerOnStart": true,
                "flatten": true
            }),
        )
        .await;

    if let Ok(targets_res) = cdp.send(None, "Target.getTargets", json!({})).await {
        if let Some(infos) = targets_res["targetInfos"].as_array() {
            for info in infos {
                let ttype = info["type"].as_str().unwrap_or("");
                let tid = info["targetId"].as_str().unwrap_or("");
                if !tid.is_empty()
                    && matches!(
                        ttype,
                        "page" | "iframe" | "worker" | "service_worker" | "shared_worker"
                    )
                    && !tracker.attached_targets.read().unwrap().contains(tid)
                {
                    if let Ok(att) = cdp
                        .send(
                            None,
                            "Target.attachToTarget",
                            json!({ "targetId": tid, "flatten": true }),
                        )
                        .await
                    {
                        if let Some(sid) = att["sessionId"].as_str() {
                            setup_attached_session(
                                cdp.clone(),
                                tracker.clone(),
                                sid.to_string(),
                                tid.to_string(),
                                ttype.to_string(),
                                false,
                            );
                        }
                    }
                }
            }
        }
    }

    let main_page_sid = tokio::time::timeout(Duration::from_secs(10), first_page_rx)
        .await
        .map_err(|_| "等待主页面 Target 附着超时")?
        .map_err(|_| "主页面附着通道已关闭")?;

    {
        let mut s = store.write().unwrap();
        s.is_recording = true;
        s.status_text = format!("录制中 (全 Target 直连 CDP :{port})");
    }
    notify();

    let trimmed_url = target_url.trim();
    if !trimmed_url.is_empty() && trimmed_url != "about:blank" {
        let nav_url = if trimmed_url.contains("://") {
            trimmed_url.to_string()
        } else {
            format!("https://{trimmed_url}")
        };
        let _ = cdp
            .send(
                Some(&main_page_sid),
                "Page.navigate",
                json!({ "url": nav_url }),
            )
            .await;
    }

    let capture_snapshot = || async {
        let mut changed = false;

        if let Ok(res) = cdp.send(None, "Storage.getCookies", json!({})).await {
            if let Some(cookies) = res.get("cookies") {
                let mut w = store.write().unwrap();
                if w.final_cookies != *cookies {
                    w.final_cookies = cookies.clone();
                    changed = true;
                }
            }
        }

        let page_sids: Vec<String> = tracker.page_sessions.read().unwrap().clone();
        for sid in page_sids {
            if let Ok(res) = cdp
                .send(
                    Some(&sid),
                    "Runtime.evaluate",
                    json!({
                        "expression": READ_LOCAL_STORAGE_JS,
                        "returnByValue": true
                    }),
                )
                .await
            {
                if let Some(json_str) = res["result"]["value"].as_str() {
                    if !json_str.is_empty() {
                        if let Ok(payload) = serde_json::from_str::<PageStoragePayload>(json_str) {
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