//! RustIOT 命令行入口。
//!
//! 无参数启动内置仿真环境；`--config <FILE>` 可加载真实设备/外部 Broker 的 JSON 配置。

use std::ffi::OsString;
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use tracing::info;
use tracing_subscriber::EnvFilter;

use rustiot::config::{self, AppConfig};
use rustiot::gateway::Gateway;

#[derive(Debug, PartialEq, Eq)]
enum Launch {
    Run(Option<PathBuf>),
    Help,
    Version,
}

fn usage() -> String {
    format!(
        concat!(
            "RustIOT {} — 轻量级 Modbus TCP ↔ MQTT ↔ WebSocket 边缘网关\n\n",
            "用法:\n",
            "  rustiot                         启动内置仿真环境（默认）\n",
            "  rustiot --simulation            显式启动内置仿真环境\n",
            "  rustiot --config <FILE>         从 JSON 文件加载配置\n",
            "  rustiot -h | --help             显示此帮助\n",
            "  rustiot -V | --version          显示版本\n\n",
            "也可以写成 --config=<FILE>。环境变量 RUST_LOG 可调整日志级别（默认 info）。"
        ),
        env!("CARGO_PKG_VERSION")
    )
}

/// 解析命令行参数；不依赖外部参数解析库，便于在离线环境构建。
fn parse_args(args: impl IntoIterator<Item = OsString>) -> Result<Launch> {
    let mut config = None;
    let mut simulation = false;
    let mut args = args.into_iter();
    while let Some(raw) = args.next() {
        let arg = raw.to_string_lossy();
        match arg.as_ref() {
            "-h" | "--help" => return Ok(Launch::Help),
            "-V" | "--version" => return Ok(Launch::Version),
            "--simulation" => simulation = true,
            "--config" => {
                let path = args.next().ok_or_else(|| {
                    anyhow::anyhow!("--config 需要一个文件路径；使用 --help 查看用法")
                })?;
                if config.replace(PathBuf::from(path)).is_some() {
                    bail!("--config 只能指定一次");
                }
            }
            other if other.starts_with("--config=") => {
                let value = &other["--config=".len()..];
                if value.is_empty() {
                    bail!("--config= 后的文件路径不能为空");
                }
                if config.replace(PathBuf::from(value)).is_some() {
                    bail!("--config 只能指定一次");
                }
            }
            other => bail!("未知参数 '{other}'；使用 --help 查看用法"),
        }
    }
    if simulation && config.is_some() {
        bail!("--simulation 不能与 --config 同时使用");
    }
    Ok(Launch::Run(config))
}

fn init_tracing() {
    // 默认 info；可用 RUST_LOG=rustiot=debug 等环境变量细调。
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .try_init();
}

#[tokio::main]
async fn main() -> Result<()> {
    let launch = match parse_args(std::env::args_os().skip(1)) {
        Ok(launch) => launch,
        Err(err) => {
            eprintln!("参数错误: {err}\n\n{}", usage());
            std::process::exit(2);
        }
    };
    let config_path = match launch {
        Launch::Help => {
            println!("{}", usage());
            return Ok(());
        }
        Launch::Version => {
            println!("rustiot {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        Launch::Run(path) => path,
    };
    init_tracing();
    let config = match config_path {
        Some(path) => AppConfig::load(&path)?,
        None => AppConfig::simulation(),
    };
    info!(
        arch = std::env::consts::ARCH,
        vendor = std::env::consts::OS,
        pointer_width = usize::BITS,
        "starting RustIOT"
    );
    if usize::BITS < 64 {
        tracing::warn!(
            pointer_width = usize::BITS,
            "this build targets a 32-bit environment"
        );
    }
    info!(
        mode = if config.simulation.enabled {
            "simulation"
        } else {
            "production"
        },
        mappings = config.modbus.mappings.len(),
        poll_interval_ms = config.modbus.poll_interval_ms,
        "configuration validated"
    );
    let gateway = Gateway::start(config).await?;
    let browse_host = match gateway.http_addr.ip() {
        std::net::IpAddr::V4(ip) if ip.is_unspecified() => "127.0.0.1".to_string(),
        std::net::IpAddr::V6(ip) if ip.is_unspecified() => "[::1]".to_string(),
        std::net::IpAddr::V6(ip) => format!("[{ip}]"),
        std::net::IpAddr::V4(ip) => ip.to_string(),
    };
    info!(
        url = %format!("http://{browse_host}:{}", gateway.http_addr.port()),
        "open the debug dashboard in a browser (Ctrl+C to stop)"
    );
    tokio::select! {
        signal = config::shutdown_signal() => {
            signal.context("wait for shutdown signal")?;
            info!("shutdown signal received; stopping gateway");
            // gateway 被丢弃时 JoinSet 自动中止全部组件与连接任务。
        }
        result = gateway.run() => {
            result?;
        }
    }
    Ok(())
}
