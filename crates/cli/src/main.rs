use clap::{Parser, ValueEnum};
use inspector_core::{
    launcher::{kill_browser_process, pick_free_port, reset_profile_dir, spawn_system_browser}, recorder::{RecorderCmd, run_cdp_recorder}, store::new_shared_store,
};
use std::path::PathBuf;
use tokio::sync::mpsc;

#[derive(Debug, Clone, ValueEnum)]
enum Mode {
    System,
    #[cfg(target_os = "windows")]
    Embedded,
}

#[derive(Parser)]
#[command(about = "CDP 抓包录制 CLI 工具")]
struct Cli {
    #[arg(short, long, default_value = "https://example.com")]
    url: String,

    #[arg(short, long, value_enum, default_value_t = Mode::System)]
    mode: Mode,

    #[arg(long, default_value_t = false)]
    app_mode: bool,

    #[arg(long)]
    browser_path: Option<PathBuf>,

    #[arg(long, default_value = "./browser_profile")]
    profile_dir: PathBuf,

    #[arg(short, long, default_value = "session_dump.json")]
    output: PathBuf,

    #[arg(short, long, default_value_t = 0)]
    port: u16,

    /// 导出时自动过滤掉图片/字体/CSS等静态资源
    #[arg(long, default_value_t = false)]
    no_static: bool,

    /// 启动前将浏览器恢复至初始状态（清空全部 Cookie / localStorage / 缓存）
    #[arg(long, default_value_t = false)]
    clean: bool,
}

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Windows 内置 WebView2 子进程入口（必须在 Tokio 启动前接管主线程）
    #[cfg(target_os = "windows")]
    if inspector_core::launcher::maybe_run_internal_webview() {
        return Ok(());
    }

    let cli = Cli::parse();
    let rt = tokio::runtime::Runtime::new()?;
    if cli.clean {
        println!("[*] 正在重置浏览器环境（清空 Cookie / Storage / 缓存）...");
        reset_profile_dir(&cli.profile_dir)?;
    }
    rt.block_on(run_cli(cli))
}

async fn run_cli(cli: Cli) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let port = pick_free_port(cli.port);
    let store = new_shared_store();
    let (cmd_tx, cmd_rx) = mpsc::channel::<RecorderCmd>(8);

    let mut child = match cli.mode {
        Mode::System => spawn_system_browser(
            "about:blank",
            port,
            &cli.profile_dir,
            cli.app_mode,
            cli.browser_path.as_deref(),
        )?,
        #[cfg(target_os = "windows")]
        Mode::Embedded => inspector_core::launcher::spawn_windows_embedded_process(
            "about:blank",
            port,
            &cli.profile_dir,
        )?,
    };

    let store_bg = store.clone();
    let target_url = cli.url.clone();
    let mut rec_handle = tokio::spawn(async move {
        if let Err(e) = run_cdp_recorder(port, target_url, store_bg, cmd_rx, None).await {
            eprintln!("[!] CDP 错误: {e}");
        }
    });

    println!("[*] 已启动录制 (CDP :{port})，按 Ctrl+C 或直接关闭浏览器窗口即可自动导出...");

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            println!("\n[*] 收到 Ctrl+C，正在抓取最终快照并导出...");
            let _ = cmd_tx.send(RecorderCmd::Stop).await;
            let _ = rec_handle.await;
            kill_browser_process(&mut child);
        }
        _ = &mut rec_handle => {
            println!("\n[*] 检测到浏览器已关闭，自动停止录制并导出...");
        }
    }

    let mut state = store.write().unwrap();
    if cli.no_static {
        state.remove_static_assets();
    }
    state.export_to_file(&cli.output)?;
    println!(
        "[+] 导出成功: {}（共保留 {} 条网络请求）",
        cli.output.display(),
        state.network.len()
    );

    Ok(())
}
