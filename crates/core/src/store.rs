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
    /// 判断是否为常见静态资源（方便 GUI 一键隐藏或清理）
    pub fn is_static_asset(&self) -> bool {
        let rt = self.resource_type.as_str();
        if matches!(rt, "Image" | "Font" | "Stylesheet" | "Media") {
            return true;
        }
        let mime = self.mime_type.as_deref().unwrap_or("").to_lowercase();
        mime.starts_with("image/")
            || mime.starts_with("font/")
            || mime.starts_with("audio/")
            || mime.starts_with("video/")
            || mime.contains("text/css")
    }

    /// 搜索匹配（URL / Method / 状态码 / POST / Response Body）
    pub fn matches_query(&self, query: &str) -> bool {
        if query.is_empty() {
            return true;
        }
        let q = query.to_lowercase();
        self.url.to_lowercase().contains(&q)
            || self.method.to_lowercase().contains(&q)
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

    pub fn update_response(
        &mut self,
        request_id: &str,
        status: i64,
        mime: String,
        headers: Option<serde_json::Value>,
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
        }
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

    /// 删除单条无关网络请求
    pub fn remove_request(&mut self, request_id: &str) {
        self.deleted_ids.insert(request_id.to_string());
        self.network.retain(|r| r.request_id != request_id);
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

    /// 仅保留匹配当前过滤条件的记录，其余直接删除
    pub fn keep_only_matching(&mut self, query: &str, only_xhr: bool, hide_static: bool) {
        let mut removed = Vec::new();
        self.network.retain(|r| {
            let keep = r.matches_query(query)
                && (!only_xhr || matches!(r.resource_type.as_str(), "XHR" | "Fetch"))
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

    /// 清空全部记录
    pub fn clear_all(&mut self) {
        self.network.clear();
        self.deleted_ids.clear();
        self.websocket_frames.clear();
        self.storage_timeline.clear();
    }

    /// 生成导出结构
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
