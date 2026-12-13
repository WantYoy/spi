use std::net::TcpListener;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchEngine {
    /// 系统 Chrome/Edge 普通模式
    SystemNormal,
    /// 系统 Chrome/Edge --app 无地址栏模式
    SystemApp,
    /// Windows 内置 WebView2 窗口
    #[cfg(target_os = "windows")]
    WindowsEmbedded,
}

pub fn pick_free_port(preferred: u16) -> u16 {
    if preferred != 0 {
        return preferred;
    }
    TcpListener::bind("127.0.0.1:0")
        .expect("无法分配本地端口")
        .local_addr()
        .unwrap()
        .port()
}

pub fn detect_system_browser() -> Option<PathBuf> {
    #[cfg(target_os = "windows")]
    let candidates: Vec<PathBuf> = {
        let local_app = std::env::var("LOCALAPPDATA").unwrap_or_default();
        vec![
            PathBuf::from(r"C:\Program Files\Google\Chrome\Application\chrome.exe"),
            PathBuf::from(r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe"),
            PathBuf::from(format!(r"{local_app}\Google\Chrome\Application\chrome.exe")),
            PathBuf::from(r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"),
            PathBuf::from(r"C:\Program Files\Microsoft\Edge\Application\msedge.exe"),
        ]
    };
    #[cfg(target_os = "macos")]
    let candidates: Vec<PathBuf> = vec![
        PathBuf::from("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"),
        PathBuf::from("/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge"),
    ];
    #[cfg(target_os = "linux")]
    let candidates: Vec<PathBuf> = vec![
        PathBuf::from("/usr/bin/google-chrome"),
        PathBuf::from("/usr/bin/microsoft-edge"),
        PathBuf::from("/usr/bin/chromium"),
    ];
    candidates.into_iter().find(|p| p.exists())
}

/// 启动系统 Chrome/Edge 进程，返回 Child 句柄
pub fn spawn_system_browser(
    url: &str,
    port: u16,
    profile_dir: &Path,
    app_mode: bool,
    custom_path: Option<&Path>,
) -> Result<std::process::Child, Box<dyn std::error::Error + Send + Sync>> {
    let exe = custom_path
        .map(PathBuf::from)
        .or_else(detect_system_browser)
        .ok_or("未检测到系统 Chrome / Edge，请手动指定路径")?;

    std::fs::create_dir_all(profile_dir)?;
    let abs_profile = std::fs::canonicalize(profile_dir).unwrap_or_else(|_| profile_dir.to_path_buf());

    let mut cmd = std::process::Command::new(exe);
    cmd.arg(format!("--remote-debugging-port={port}"))
        .arg("--remote-allow-origins=*")
        .arg(format!("--user-data-dir={}", abs_profile.display()))
        .arg("--no-first-run")
        .arg("--no-default-browser-check");

    if app_mode {
        cmd.arg(format!("--app={url}"));
    } else {
        cmd.arg(url);
    }

    Ok(cmd.spawn()?)
}

/// Windows 专属：在独立线程中启动内置 WebView2 窗口（兼容 GUI 主线程已运行 eframe 的场景）
#[cfg(target_os = "windows")]
pub fn spawn_windows_embedded_thread(
    url: String,
    port: u16,
    profile_dir: PathBuf,
    on_window_closed: Option<Box<dyn FnOnce() + Send>>,
) {
    std::thread::spawn(move || {
        use tao::event::{Event, WindowEvent};
        use tao::event_loop::{ControlFlow, EventLoopBuilder};
        use tao::platform::windows::EventLoopBuilderExtWindows;
        use tao::window::WindowBuilder;
        use wry::{WebContext, WebViewBuilder, WebViewBuilderExtWindows};

        let _ = std::fs::create_dir_all(&profile_dir);
        let abs_profile = std::fs::canonicalize(&profile_dir).unwrap_or(profile_dir);

        // 关键：允许在非主线程创建 Windows 事件循环
        let event_loop = EventLoopBuilder::new().with_any_thread(true).build();
        let window = WindowBuilder::new()
            .with_title(format!("内置浏览器 (WebView2 | CDP :{port})"))
            .build(&event_loop)
            .expect("创建 WebView2 窗口失败");

        let mut web_context = WebContext::new(Some(abs_profile));
        let _webview = WebViewBuilder::new_with_web_context(&mut web_context)
            .with_url(&url)
            .with_devtools(true)
            .with_additional_browser_args(format!(
                "--remote-debugging-port={port} --remote-allow-origins=*"
            ))
            .build(&window)
            .expect("初始化 WebView2 失败");

        let mut on_closed = on_window_closed;
        event_loop.run(move |event, _, control_flow| {
            *control_flow = ControlFlow::Wait;
            if let Event::WindowEvent {
                event: WindowEvent::CloseRequested,
                ..
            } = event
            {
                if let Some(cb) = on_closed.take() {
                    cb();
                }
                *control_flow = ControlFlow::Exit;
            }
        });
    });
}
