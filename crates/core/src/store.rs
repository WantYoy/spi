use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, RwLock};

#[derive(Debug, Default, Serialize, Clone)]
pub struct NetworkRecord {
    pub seq: u64,
    pub timestamp: i64,
    pub request_id: String,
    pub url: String,
    pub method: String,
    pub resource_type: String,
    pub request_headers: serde_json::Value,
    pub post_data: Option<String>,
    pub initiator: serde_json::Value,
    pub status: Option<i64>,
    pub error_text: Option<String>,
    pub response_headers: Option<serde_json::Value>,
    pub mime_type: Option<String>,
    pub response_body: Option<String>,
    pub is_base64_body: bool,
}

impl NetworkRecord {
    /// 提取域名 (host)
    pub fn host(&self) -> String {
        let rest = self
            .url
            .split_once("://")
            .map(|(_, r)| r)
            .unwrap_or(&self.url);
        let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
        authority.to_string()
    }

    /// 紧凑展示路径（保留 blob:/data: 前缀，省略普通 http(s)://）
    pub fn compact_url(&self) -> String {
        if self.url.starts_with("blob:") || self.url.starts_with("data:") {
            return self.url.clone();
        }
        self.url
            .split_once("://")
            .map(|(_, r)| r.to_string())
            .unwrap_or_else(|| self.url.clone())
    }

    /// 简短资源类型标签（大小写不敏感）
    pub fn short_type(&self) -> &str {
        match self.resource_type.to_ascii_lowercase().as_str() {
            "xhr" => "XHR",
            "fetch" => "Fetch",
            "document" => "Doc",
            "script" => "JS",
            "stylesheet" => "CSS",
            "image" => "Img",
            "font" => "Font",
            "websocket" => "WS",
            "media" => "Media",
            "" => "-",
            _ => self.resource_type.as_str(),
        }
    }

    /// 是否为 XHR 或 Fetch 接口请求
    pub fn is_xhr_or_fetch(&self) -> bool {
        matches!(
            self.resource_type.to_ascii_lowercase().as_str(),
            "xhr" | "fetch"
        )
    }

    /// 判断是否为常见静态资源
    pub fn is_static_asset(&self) -> bool {
        let rt = self.resource_type.to_ascii_lowercase();
        if matches!(rt.as_str(), "image" | "font" | "stylesheet" | "media") {
            return true;
        }
        let mime = self.mime_type.as_deref().unwrap_or("").to_lowercase();
        mime.starts_with("image/")
            || mime.starts_with("font/")
            || mime.starts_with("audio/")
            || mime.starts_with("video/")
            || mime.contains("text/css")
    }

    /// 搜索匹配（支持 #ID / URL / Method / 状态码 / POST / Response Body）
    pub fn matches_query(&self, query: &str) -> bool {
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return true;
        }
        if let Some(num_str) = trimmed.strip_prefix('#') {
            if let Ok(id) = num_str.parse::<u64>() {
                return self.seq == id;
            }
        }
        let q = trimmed.to_lowercase();
        self.url.to_lowercase().contains(&q)
            || self.method.to_lowercase().contains(&q)
            || self.seq.to_string() == q
            || self
                .status
                .map(|s| s.to_string().contains(&q))
                .unwrap_or(false)
            || self
                .post_data
                .as_deref()
                .map(|b| b.to_lowercase().contains(&q))
                .unwrap_or(false)
            || self
                .response_body
                .as_deref()
                .map(|b| b.to_lowercase().contains(&q))
                .unwrap_or(false)
    }

    /// 一键生成 cURL 命令
    pub fn to_curl(&self) -> String {
        let esc = |s: &str| s.replace('\'', "'\\''");
        let mut parts = vec![format!("curl -X {} '{}'", self.method, esc(&self.url))];
        if let Some(obj) = self.request_headers.as_object() {
            for (k, v) in obj {
                if k.starts_with(':') {
                    continue;
                }
                let val = v
                    .as_str()
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| v.to_string());
                parts.push(format!("  -H '{}: {}'", esc(k), esc(&val)));
            }
        }
        if let Some(data) = &self.post_data {
            parts.push(format!("  --data-raw '{}'", esc(data)));
        }
        parts.join(" \\\n")
    }
}

#[derive(Debug, Serialize, Clone)]
pub struct StorageEventRecord {
    pub timestamp: i64,
    pub action: String,
    pub is_local_storage: bool,
    pub origin: String,
    pub key: Option<String>,
    pub old_value: Option<String>,
    pub new_value: Option<String>,
}

#[derive(Debug, Serialize, Clone)]
pub struct WsFrameRecord {
    pub timestamp: i64,
    pub request_id: String,
    pub direction: String,
    pub payload: String,
}

#[derive(Debug, Serialize, Clone, PartialEq, Eq)]
#[serde(tag = "kind")]
pub enum CookieOrigin {
    /// 服务端通过 HTTP Set-Cookie 响应头下发
    ServerSetCookie {
        timestamp: i64,
        seq: u64,
        request_id: String,
        method: String,
        url: String,
        status: Option<i64>,
        raw_set_cookie: String,
    },
    /// 前端 JS 通过 document.cookie / cookieStore.set 写入
    JsWrite {
        timestamp: i64,
        api: String,
        page_url: String,
        raw_cookie: String,
        script_url: Option<String>,
        line: Option<u32>,
        col: Option<u32>,
        stack: String,
    },
}

/// 供 GUI 表格直接渲染的结构化 Cookie 项
#[derive(Debug, Clone)]
pub struct CookieEntry {
    pub name: String,
    pub value: String,
    pub domain: String,
    pub path: String,
    pub expires: Option<f64>,
    pub http_only: bool,
    pub secure: bool,
    pub same_site: String,
}

#[derive(Debug, Default, Serialize, Clone)]
pub struct ExportDump {
    pub network: Vec<NetworkRecord>,
    pub websocket_frames: Vec<WsFrameRecord>,
    pub storage_timeline: Vec<StorageEventRecord>,
    pub mirrored_local_storage: HashMap<String, HashMap<String, String>>,
    pub final_cookies: serde_json::Value,
    pub final_page_local_storage: serde_json::Value,
    pub cookie_origins: HashMap<String, Vec<CookieOrigin>>,
}

#[derive(Debug, Default)]
pub struct RecorderState {
    pub next_seq: u64,
    pub network: Vec<NetworkRecord>,
    pub deleted_ids: HashSet<String>,
    pub pending_req_extra: HashMap<String, serde_json::Value>,
    pub pending_resp_extra: HashMap<String, (serde_json::Value, i64)>,
    pub pending_resp_body: HashMap<String, (String, bool)>,
    pub websocket_frames: Vec<WsFrameRecord>,
    pub storage_timeline: Vec<StorageEventRecord>,
    pub mirrored_local_storage: HashMap<String, HashMap<String, String>>,
    pub final_cookies: serde_json::Value,
    pub final_page_local_storage: serde_json::Value,
    pub cookie_origins: HashMap<String, Vec<CookieOrigin>>,
    pub status_text: String,
    pub is_recording: bool,
}

/// 大小写不敏感合并 HTTP Headers（保留 Set-Cookie / Cookie）
fn merge_header_maps(target: &mut serde_json::Value, incoming: &serde_json::Value) {
    let Some(in_obj) = incoming.as_object() else {
        return;
    };
    if !target.is_object() {
        *target = serde_json::Value::Object(serde_json::Map::new());
    }
    let out_obj = target.as_object_mut().unwrap();
    for (k, v) in in_obj {
        let lower = k.to_ascii_lowercase();
        let existing_key = out_obj
            .keys()
            .find(|ek| ek.to_ascii_lowercase() == lower)
            .cloned();
        if let Some(old_k) = existing_key {
            if old_k != *k {
                out_obj.remove(&old_k);
            }
        }
        out_obj.insert(k.clone(), v.clone());
    }
}

/// 将 Fetch.getResponseBody 返回的 Base64 文本自动解码为可读 UTF-8
fn try_decode_base64_utf8(input: &str) -> Option<String> {
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut buf: u32 = 0;
    let mut bits: u8 = 0;
    for b in input.bytes() {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'=' => break,
            b'\r' | b'\n' | b' ' | b'\t' => continue,
            _ => return None,
        };
        buf = (buf << 6) | (val as u32);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xFF) as u8);
        }
    }
    let text = String::from_utf8(out).ok()?;
    if text.contains('\0') {
        return None;
    }
    Some(text)
}

fn normalize_body(body: String, base64: bool) -> (String, bool) {
    if base64 {
        if let Some(decoded) = try_decode_base64_utf8(&body) {
            return (decoded, false);
        }
    }
    (body, base64)
}

fn extract_cookie_name(raw: &str) -> Option<String> {
    let first_pair = raw.split(';').next()?.trim();
    let (name, _) = first_pair.split_once('=')?;
    let name = name.trim();
    if name.is_empty() {
        return None;
    }
    Some(name.to_string())
}

/// 从 V8 Error.stack 中提取第一个业务脚本帧的 (url, line, col)
fn parse_first_js_frame(stack: &str) -> (Option<String>, Option<u32>, Option<u32>) {
    for line in stack.lines().skip(1) {
        let trimmed = line.trim();
        if trimmed.contains("__cdp_cookie_write") || trimmed.contains("<anonymous>") {
            continue;
        }
        let loc = if let (Some(l), Some(r)) = (trimmed.rfind('('), trimmed.rfind(')')) {
            if r > l {
                &trimmed[l + 1..r]
            } else {
                trimmed
            }
        } else {
            trimmed.strip_prefix("at ").unwrap_or(trimmed)
        };

        let mut parts = loc.rsplitn(3, ':');
        let col = parts.next().and_then(|s| s.parse::<u32>().ok());
        let line_no = parts.next().and_then(|s| s.parse::<u32>().ok());
        let url_part = parts.next().map(|s| s.trim().to_string());
        if let Some(u) = url_part {
            if !u.is_empty()
                && (u.starts_with("http") || u.starts_with("blob:") || u.contains('/'))
            {
                return (Some(u), line_no, col);
            }
        }
    }
    (None, None, None)
}

impl RecorderState {
    fn index_set_cookie_from_idx(&mut self, idx: usize) {
        let Some(rec) = self.network.get(idx) else {
            return;
        };
        let Some(headers_obj) = rec.response_headers.as_ref().and_then(|v| v.as_object()) else {
            return;
        };

        let mut raw_lines = Vec::new();
        for (k, v) in headers_obj {
            if k.eq_ignore_ascii_case("set-cookie") {
                if let Some(s) = v.as_str() {
                    for line in s.lines() {
                        let t = line.trim();
                        if !t.is_empty() {
                            raw_lines.push(t.to_string());
                        }
                    }
                }
            }
        }
        if raw_lines.is_empty() {
            return;
        }

        let seq = rec.seq;
        let request_id = rec.request_id.clone();
        let method = rec.method.clone();
        let url = rec.url.clone();
        let status = rec.status;
        let ts = rec.timestamp;

        for raw in raw_lines {
            let Some(name) = extract_cookie_name(&raw) else {
                continue;
            };
            let list = self.cookie_origins.entry(name).or_default();
            let dup = list.iter().any(|o| {
                matches!(
                    o,
                    CookieOrigin::ServerSetCookie {
                        seq: s,
                        raw_set_cookie: r,
                        ..
                    } if *s == seq && *r == raw
                )
            });
            if !dup {
                list.push(CookieOrigin::ServerSetCookie {
                    timestamp: ts,
                    seq,
                    request_id: request_id.clone(),
                    method: method.clone(),
                    url: url.clone(),
                    status,
                    raw_set_cookie: raw,
                });
            }
        }
    }

    pub fn push_request(&mut self, mut rec: NetworkRecord) {
        if self.deleted_ids.contains(&rec.request_id) {
            return;
        }
        if let Some(extra_h) = self.pending_req_extra.remove(&rec.request_id) {
            merge_header_maps(&mut rec.request_headers, &extra_h);
        }
        if let Some((resp_extra_h, st_code)) = self.pending_resp_extra.remove(&rec.request_id) {
            if rec.status.is_none() {
                rec.status = Some(st_code);
            }
            let target = rec
                .response_headers
                .get_or_insert_with(|| serde_json::json!({}));
            merge_header_maps(target, &resp_extra_h);
        }
        if let Some((body, is_b64)) = self.pending_resp_body.remove(&rec.request_id) {
            rec.response_body = Some(body);
            rec.is_base64_body = is_b64;
        }
        self.next_seq += 1;
        rec.seq = self.next_seq;
        self.network.push(rec);
        let idx = self.network.len() - 1;
        self.index_set_cookie_from_idx(idx);
    }

    pub fn update_post_data(&mut self, request_id: &str, post_data: String) {
        if self.deleted_ids.contains(request_id) {
            return;
        }
        if let Some(rec) = self
            .network
            .iter_mut()
            .rev()
            .find(|r| r.request_id == request_id)
        {
            rec.post_data = Some(post_data);
        }
    }

    pub fn update_response(
        &mut self,
        request_id: &str,
        status: i64,
        mime: String,
        headers: Option<serde_json::Value>,
        resource_type: Option<String>,
    ) {
        if self.deleted_ids.contains(request_id) {
            return;
        }
        if let Some(idx) = self
            .network
            .iter()
            .rposition(|r| r.request_id == request_id)
        {
            let rec = &mut self.network[idx];
            rec.status = Some(status);
            if !mime.is_empty() {
                rec.mime_type = Some(mime);
            }
            if let Some(h) = headers {
                if let Some(existing) = rec.response_headers.as_mut() {
                    let mut merged = h;
                    merge_header_maps(&mut merged, existing);
                    rec.response_headers = Some(merged);
                } else {
                    rec.response_headers = Some(h);
                }
            }
            if rec.resource_type.is_empty() {
                if let Some(rt) = resource_type {
                    rec.resource_type = rt;
                }
            }
            self.index_set_cookie_from_idx(idx);
        }
    }

    pub fn merge_request_extra_info(&mut self, request_id: &str, headers: serde_json::Value) {
        if self.deleted_ids.contains(request_id) {
            return;
        }
        if let Some(rec) = self
            .network
            .iter_mut()
            .rev()
            .find(|r| r.request_id == request_id)
        {
            merge_header_maps(&mut rec.request_headers, &headers);
        } else {
            self.pending_req_extra
                .insert(request_id.to_string(), headers);
        }
    }

    pub fn merge_response_extra_info(
        &mut self,
        request_id: &str,
        status_code: i64,
        headers: serde_json::Value,
    ) {
        if self.deleted_ids.contains(request_id) {
            return;
        }
        let target_idx = self
            .network
            .iter()
            .rposition(|r| r.request_id == request_id && r.status == Some(status_code))
            .or_else(|| {
                self.network
                    .iter()
                    .rposition(|r| r.request_id == request_id && r.status.is_none())
            })
            .or_else(|| self.network.iter().rposition(|r| r.request_id == request_id));

        if let Some(idx) = target_idx {
            let rec = &mut self.network[idx];
            if rec.status.is_none() {
                rec.status = Some(status_code);
            }
            let dst = rec
                .response_headers
                .get_or_insert_with(|| serde_json::json!({}));
            merge_header_maps(dst, &headers);
            self.index_set_cookie_from_idx(idx);
        } else {
            self.pending_resp_extra
                .insert(request_id.to_string(), (headers, status_code));
        }
    }

    pub fn update_body(&mut self, request_id: &str, body: String, base64: bool) {
        if self.deleted_ids.contains(request_id) {
            return;
        }
        let (final_body, is_b64) = normalize_body(body, base64);
        if let Some(rec) = self
            .network
            .iter_mut()
            .rev()
            .find(|r| r.request_id == request_id)
        {
            rec.response_body = Some(final_body);
            rec.is_base64_body = is_b64;
        } else {
            self.pending_resp_body
                .insert(request_id.to_string(), (final_body, is_b64));
        }
    }

    pub fn update_body_by_url(&mut self, url: &str, body: String, base64: bool) {
        let (final_body, is_b64) = normalize_body(body, base64);
        if let Some(rec) = self
            .network
            .iter_mut()
            .rev()
            .find(|r| r.url == url && r.response_body.is_none())
        {
            rec.response_body = Some(final_body);
            rec.is_base64_body = is_b64;
        }
    }

    pub fn has_body(&self, request_id: &str) -> bool {
        self.network
            .iter()
            .rev()
            .find(|r| r.request_id == request_id)
            .and_then(|r| r.response_body.as_ref())
            .is_some()
    }

    pub fn mark_loading_failed(&mut self, request_id: &str, error_text: String, canceled: bool) {
        if self.deleted_ids.contains(request_id) {
            return;
        }
        if let Some(rec) = self
            .network
            .iter_mut()
            .rev()
            .find(|r| r.request_id == request_id)
        {
            let msg = if canceled && error_text.is_empty() {
                "CANCELED".to_string()
            } else if canceled {
                format!("CANCELED ({error_text})")
            } else {
                error_text
            };
            rec.error_text = Some(msg);
        }
    }

    pub fn record_js_cookie_write(
        &mut self,
        api: String,
        page_url: String,
        raw_cookie: String,
        stack: String,
    ) {
        let Some(name) = extract_cookie_name(&raw_cookie) else {
            return;
        };
        let (script_url, line, col) = parse_first_js_frame(&stack);
        self.cookie_origins
            .entry(name)
            .or_default()
            .push(CookieOrigin::JsWrite {
                timestamp: chrono::Utc::now().timestamp_millis(),
                api,
                page_url,
                raw_cookie,
                script_url,
                line,
                col,
                stack,
            });
    }

    pub fn parsed_cookies(&self) -> Vec<CookieEntry> {
        let Some(arr) = self.final_cookies.as_array() else {
            return Vec::new();
        };
        let mut list: Vec<CookieEntry> = arr
            .iter()
            .filter_map(|v| {
                let name = v["name"].as_str()?.to_string();
                Some(CookieEntry {
                    name,
                    value: v["value"].as_str().unwrap_or("").to_string(),
                    domain: v["domain"].as_str().unwrap_or("").to_string(),
                    path: v["path"].as_str().unwrap_or("/").to_string(),
                    expires: v["expires"].as_f64().filter(|&e| e > 0.0),
                    http_only: v["httpOnly"].as_bool().unwrap_or(false),
                    secure: v["secure"].as_bool().unwrap_or(false),
                    same_site: v["sameSite"].as_str().unwrap_or("").to_string(),
                })
            })
            .collect();
        list.sort_by(|a, b| a.domain.cmp(&b.domain).then_with(|| a.name.cmp(&b.name)));
        list
    }

    pub fn find_cookie_origins(&self, name: &str, domain: &str) -> Vec<CookieOrigin> {
        let Some(all) = self.cookie_origins.get(name) else {
            return Vec::new();
        };
        let norm_domain = domain.trim_start_matches('.').to_ascii_lowercase();
        if norm_domain.is_empty() {
            return all.clone();
        }
        let matched: Vec<CookieOrigin> = all
            .iter()
            .filter(|o| match o {
                CookieOrigin::ServerSetCookie { url, .. } => {
                    url.to_ascii_lowercase().contains(&norm_domain)
                }
                CookieOrigin::JsWrite { page_url, .. } => {
                    page_url.to_ascii_lowercase().contains(&norm_domain)
                }
            })
            .cloned()
            .collect();
        if matched.is_empty() {
            all.clone()
        } else {
            matched
        }
    }

    pub fn find_seq_by_script_url(&self, script_url: &str) -> Option<u64> {
        self.network
            .iter()
            .rev()
            .find(|r| r.url == script_url || r.url.starts_with(script_url))
            .map(|r| r.seq)
    }

    pub fn sync_origin_local_storage(
        &mut self,
        origin: String,
        latest: HashMap<String, String>,
    ) -> bool {
        if origin.is_empty() || origin == "null" {
            return false;
        }
        let prev = self
            .mirrored_local_storage
            .get(&origin)
            .cloned()
            .unwrap_or_default();

        if prev == latest {
            return false;
        }

        let now = chrono::Utc::now().timestamp_millis();

        for (k, v) in &latest {
            match prev.get(k) {
                None => {
                    self.storage_timeline.push(StorageEventRecord {
                        timestamp: now,
                        action: "snapshot_added".into(),
                        is_local_storage: true,
                        origin: origin.clone(),
                        key: Some(k.clone()),
                        old_value: None,
                        new_value: Some(v.clone()),
                    });
                }
                Some(old) if old != v => {
                    self.storage_timeline.push(StorageEventRecord {
                        timestamp: now,
                        action: "snapshot_updated".into(),
                        is_local_storage: true,
                        origin: origin.clone(),
                        key: Some(k.clone()),
                        old_value: Some(old.clone()),
                        new_value: Some(v.clone()),
                    });
                }
                _ => {}
            }
        }

        for (k, old) in &prev {
            if !latest.contains_key(k) {
                self.storage_timeline.push(StorageEventRecord {
                    timestamp: now,
                    action: "snapshot_removed".into(),
                    is_local_storage: true,
                    origin: origin.clone(),
                    key: Some(k.clone()),
                    old_value: Some(old.clone()),
                    new_value: None,
                });
            }
        }

        self.mirrored_local_storage.insert(origin, latest);
        true
    }

    pub fn remove_by_seq(&mut self, seq: u64) {
        if let Some(pos) = self.network.iter().position(|r| r.seq == seq) {
            let rec = self.network.remove(pos);
            self.deleted_ids.insert(rec.request_id);
        }
    }

    pub fn remove_by_host(&mut self, host: &str) {
        for r in &self.network {
            if r.host() == host {
                self.deleted_ids.insert(r.request_id.clone());
            }
        }
        self.network.retain(|r| r.host() != host);
    }

    pub fn keep_only_host(&mut self, host: &str) {
        for r in &self.network {
            if r.host() != host {
                self.deleted_ids.insert(r.request_id.clone());
            }
        }
        self.network.retain(|r| r.host() == host);
    }

    pub fn remove_static_assets(&mut self) {
        for r in &self.network {
            if r.is_static_asset() {
                self.deleted_ids.insert(r.request_id.clone());
            }
        }
        self.network.retain(|r| !r.is_static_asset());
    }

    pub fn keep_only_matching(&mut self, query: &str, only_xhr: bool, hide_static: bool) {
        let mut removed = Vec::new();
        self.network.retain(|r| {
            let keep = r.matches_query(query)
                && (!only_xhr || r.is_xhr_or_fetch())
                && (!hide_static || !r.is_static_asset());
            if !keep {
                removed.push(r.request_id.clone());
            }
            keep
        });
        for id in removed {
            self.deleted_ids.insert(id);
        }
    }

    pub fn clear_storage_snapshots(&mut self) {
        self.mirrored_local_storage.clear();
        self.storage_timeline.clear();
        self.cookie_origins.clear();
        self.final_cookies = serde_json::Value::Null;
        self.final_page_local_storage = serde_json::Value::Null;
    }

    pub fn clear_all(&mut self) {
        self.network.clear();
        self.deleted_ids.clear();
        self.pending_req_extra.clear();
        self.pending_resp_extra.clear();
        self.pending_resp_body.clear();
        self.websocket_frames.clear();
        self.storage_timeline.clear();
        self.cookie_origins.clear();
        self.next_seq = 0;
    }

    pub fn to_export_dump(&self) -> ExportDump {
        ExportDump {
            network: self.network.clone(),
            websocket_frames: self.websocket_frames.clone(),
            storage_timeline: self.storage_timeline.clone(),
            mirrored_local_storage: self.mirrored_local_storage.clone(),
            final_cookies: self.final_cookies.clone(),
            final_page_local_storage: self.final_page_local_storage.clone(),
            cookie_origins: self.cookie_origins.clone(),
        }
    }

    pub fn export_to_file(&self, path: &Path) -> std::io::Result<()> {
        let json = serde_json::to_string_pretty(&self.to_export_dump())
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
        std::fs::write(path, json)
    }
}

pub type SharedStore = Arc<RwLock<RecorderState>>;

pub fn new_shared_store() -> SharedStore {
    Arc::new(RwLock::new(RecorderState {
        status_text: "就绪".into(),
        ..Default::default()
    }))
}