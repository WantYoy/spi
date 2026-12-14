use std::net::TcpListener;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchEngine {
    /// 系统 Chrome/Edge 普通模式
    SystemNormal,
    /// 系统 Chrome/Edge --app 无地址栏模式
    SystemApp,
    /// Windows 内置 WebView2 窗口（独立子进程安全运行）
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

/// 生成干净的绝对路径，避开 Windows canonicalize 产生的 `\\?\` 前缀（WebView2/Chrome 不兼容）
pub fn clean_abs_path(path: &Path) -> std::io::Result<PathBuf> {
    std::fs::create_dir_all(path)?;
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let s = abs.to_string_lossy();
    if let Some(stripped) = s.strip_prefix(r"\\?\") {
        Ok(PathBuf::from(stripped))
    } else {
        Ok(abs)
    }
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
        .ok_or("未检测到系统 Chrome / Edge，请确认已安装浏览器")?;

    let abs_profile = clean_abs_path(profile_dir)?;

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

/// Windows 专属：以独立子进程启动内置 WebView2（返回标准 Child 句柄，彻底隔离 GUI 与 WebView2）
#[cfg(target_os = "windows")]
pub fn spawn_windows_embedded_process(
    url: &str,
    port: u16,
    profile_dir: &Path,
) -> Result<std::process::Child, Box<dyn std::error::Error + Send + Sync>> {
    let exe = std::env::current_exe()?;
    let abs_profile = clean_abs_path(profile_dir)?;

    let child = std::process::Command::new(exe)
        .arg("--internal-webview")
        .arg("--wv-url")
        .arg(url)
        .arg("--wv-port")
        .arg(port.to_string())
        .arg("--wv-profile")
        .arg(abs_profile)
        .spawn()?;

    Ok(child)
}

/// Windows 专属：在 main() 最开头调用，检测是否作为内置 WebView2 子进程启动
/// 如果命中，直接在真正的主线程接管运行 tao + WebView2，并返回 true
#[cfg(target_os = "windows")]
pub fn maybe_run_internal_webview() -> bool {
    let args: Vec<String> = std::env::args().collect();
    if !args.iter().any(|a| a == "--internal-webview") {
        return false;
    }

    let get_arg = |flag: &str| -> Option<String> {
        args.iter()
            .position(|a| a == flag)
            .and_then(|i| args.get(i + 1))
            .cloned()
    };

    let url = get_arg("--wv-url").unwrap_or_else(|| "https://example.com".into());
    let port: u16 = get_arg("--wv-port")
        .and_then(|s| s.parse().ok())
        .unwrap_or(9222);
    let profile_dir = get_arg("--wv-profile")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("./browser_profile_wv2"));

    run_windows_webview_main_thread(url, port, profile_dir);
    true
}

#[cfg(target_os = "windows")]
fn run_windows_webview_main_thread(url: String, port: u16, profile_dir: PathBuf) {
    use tao::dpi::LogicalSize;
    use tao::event::{Event, WindowEvent};
    use tao::event_loop::{ControlFlow, EventLoop};
    use tao::window::WindowBuilder;
    use wry::{WebContext, WebViewBuilder, WebViewBuilderExtWindows};

    let abs_profile = clean_abs_path(&profile_dir).unwrap_or(profile_dir);

    let event_loop = EventLoop::new();
    let window = WindowBuilder::new()
        .with_title(format!("内置分析浏览器 (WebView2 | CDP :{port})"))
        .with_inner_size(LogicalSize::new(1180.0, 780.0))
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
        .expect("初始化 WebView2 失败（请确认系统已安装 Microsoft Edge WebView2 Runtime）");

    event_loop.run(move |event, _, control_flow| {
        *control_flow = ControlFlow::Wait;
        if let Event::WindowEvent {
            event: WindowEvent::CloseRequested,
            ..
        } = event
        {
            *control_flow = ControlFlow::Exit;
        }
    });
}

/// 彻底关闭浏览器进程（Windows 下结束整个进程树，防止子进程残留占用 profile 文件锁）
pub fn kill_browser_process(child: &mut std::process::Child) {
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let pid = child.id();
        let _ = std::process::Command::new("taskkill")
            .args(["/F", "/T", "/PID", &pid.to_string()])
            .creation_flags(CREATE_NO_WINDOW)
            .output();
    }
    let _ = child.kill();
    let _ = child.wait();
}

/// 将浏览器恢复至全新初始状态（清空全部 Cookie / localStorage / IndexedDB / 缓存）
pub fn reset_profile_dir(profile_dir: &Path) -> Result<(), String> {
    let target = clean_abs_path(profile_dir).map_err(|e| e.to_string())?;
    if !target.exists() {
        std::fs::create_dir_all(&target).map_err(|e| e.to_string())?;
        return Ok(());
    }

    // Windows 下浏览器进程退出后文件锁释放可能有 100~500ms 延迟，做短暂重试
    let mut last_err = None;
    for _ in 0..10 {
        match std::fs::remove_dir_all(&target) {
            Ok(_) => {
                std::fs::create_dir_all(&target).map_err(|e| e.to_string())?;
                return Ok(());
            }
            Err(e) => {
                last_err = Some(e);
                std::thread::sleep(std::time::Duration::from_millis(200));
            }
        }
    }

    Err(format!(
        "清空浏览器目录失败（可能仍有浏览器窗口未关闭）: {}",
        last_err.map(|e| e.to_string()).unwrap_or_default()
    ))
}