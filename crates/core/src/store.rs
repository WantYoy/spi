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

    /// 紧凑展示路径（省略协议头，列表更清晰）
    pub fn compact_url(&self) -> String {
        self.url
            .split_once("://")
            .map(|(_, r)| r.to_string())
            .unwrap_or_else(|| self.url.clone())
    }

    /// 简短资源类型标签（兼容 Xhr / XHR 等各种大小写）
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

    /// 是否为 XHR 或 Fetch 接口请求（大小写不敏感）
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

    /// 一键生成 cURL 命令方便复现测试
    pub fn to_curl(&self) -> String {
        let esc = |s: &str| s.replace('\'', "'\\''");
        let mut parts = vec![format!("curl -X {} '{}'", self.method, esc(&self.url))];
        if let Some(obj) = self.request_headers.as_object() {
            for (k, v) in obj {
                if k.starts_with(':') {
                    continue;
                }
                let val = v.as_str().map(|s| s.to_string()).unwrap_or_else(|| v.to_string());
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

#[derive(Debug, Default, Serialize, Clone)]
pub struct ExportDump {
    pub network: Vec<NetworkRecord>,
    pub websocket_frames: Vec<WsFrameRecord>,
    pub storage_timeline: Vec<StorageEventRecord>,
    pub mirrored_local_storage: HashMap<String, HashMap<String, String>>,
    pub final_cookies: serde_json::Value,
    pub final_page_local_storage: serde_json::Value,
}

#[derive(Debug, Default)]
pub struct RecorderState {
    pub next_seq: u64,
    pub network: Vec<NetworkRecord>,
    pub deleted_ids: HashSet<String>,
    pub websocket_frames: Vec<WsFrameRecord>,
    pub storage_timeline: Vec<StorageEventRecord>,
    pub mirrored_local_storage: HashMap<String, HashMap<String, String>>,
    pub final_cookies: serde_json::Value,
    pub final_page_local_storage: serde_json::Value,
    pub status_text: String,
    pub is_recording: bool,
}

impl RecorderState {
    pub fn push_request(&mut self, mut rec: NetworkRecord) {
        if self.deleted_ids.contains(&rec.request_id) {
            return;
        }
        self.next_seq += 1;
        rec.seq = self.next_seq;
        self.network.push(rec);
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
        if let Some(rec) = self
            .network
            .iter_mut()
            .rev()
            .find(|r| r.request_id == request_id)
        {
            rec.status = Some(status);
            rec.mime_type = Some(mime);
            rec.response_headers = headers;
            if rec.resource_type.is_empty() {
                if let Some(rt) = resource_type {
                    rec.resource_type = rt;
                }
            }
        }
    }

    /// 将页面实抓的某 origin 完整 localStorage 与本地镜像合并，并自动补齐差异时间线
    /// 返回是否有实际变更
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

        // 新增 / 更新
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

        // 删除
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

    pub fn update_body(&mut self, request_id: &str, body: String, base64: bool) {
        if self.deleted_ids.contains(request_id) {
            return;
        }
        if let Some(rec) = self
            .network
            .iter_mut()
            .rev()
            .find(|r| r.request_id == request_id)
        {
            rec.response_body = Some(body);
            rec.is_base64_body = base64;
        }
    }

    /// 按 #ID 删除单条记录
    pub fn remove_by_seq(&mut self, seq: u64) {
        if let Some(pos) = self.network.iter().position(|r| r.seq == seq) {
            let rec = self.network.remove(pos);
            self.deleted_ids.insert(rec.request_id);
        }
    }

    /// 删除指定域名的全部请求
    pub fn remove_by_host(&mut self, host: &str) {
        for r in &self.network {
            if r.host() == host {
                self.deleted_ids.insert(r.request_id.clone());
            }
        }
        self.network.retain(|r| r.host() != host);
    }

    /// 仅保留指定域名的请求
    pub fn keep_only_host(&mut self, host: &str) {
        for r in &self.network {
            if r.host() != host {
                self.deleted_ids.insert(r.request_id.clone());
            }
        }
        self.network.retain(|r| r.host() == host);
    }

    /// 批量清理所有静态资源记录
    pub fn remove_static_assets(&mut self) {
        for r in &self.network {
            if r.is_static_asset() {
                self.deleted_ids.insert(r.request_id.clone());
            }
        }
        self.network.retain(|r| !r.is_static_asset());
    }

    /// 仅保留匹配当前过滤条件的记录，其余全部删除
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

    pub fn clear_all(&mut self) {
        self.network.clear();
        self.deleted_ids.clear();
        self.websocket_frames.clear();
        self.storage_timeline.clear();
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