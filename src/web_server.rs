//! 内置 HTTP 调试页面服务。
//!
//! 页面与 API 说明均通过 rust-embed 嵌入可执行文件；`/api/config` 只暴露
//! 点位、轮询周期等公开信息，绝不返回 MQTT 用户名/密码或其他凭据。

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::{Context, Result};
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use rust_embed::Embed;
use serde::Serialize;
use tracing::info;

use crate::config::AppConfig;
use crate::protocol::ModbusDataType;

/// 编译期嵌入的静态资源目录（相对 crate 根目录）。
#[derive(Embed)]
#[folder = "src/assets/"]
struct Assets;

#[derive(Debug, Clone, Serialize)]
pub struct WebMapping {
    pub name: String,
    pub slave: u8,
    pub address: u16,
    pub len: u16,
    /// `coil` / `holding_register` / `discrete_input` / `input_register`
    pub kind: &'static str,
    pub data_type: ModbusDataType,
    pub writable: bool,
    pub topic: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct WebUiConfig {
    pub simulation: bool,
    pub ws_port: u16,
    pub modbus_host: String,
    pub modbus_port: u16,
    pub poll_interval_ms: u64,
    pub mappings: Vec<WebMapping>,
}

impl WebUiConfig {
    /// 从已校验的应用配置生成前端可见信息。
    pub fn from_app_config(config: &AppConfig) -> Self {
        let mappings = config
            .modbus
            .mappings
            .iter()
            .map(|m| WebMapping {
                name: m.name.clone(),
                slave: m.slave,
                address: m.address,
                len: m.len,
                kind: match m.data_type {
                    crate::protocol::ModbusReadKind::Coil => "coil",
                    crate::protocol::ModbusReadKind::DiscreteInput => "discrete_input",
                    crate::protocol::ModbusReadKind::HoldingRegister => "holding_register",
                    crate::protocol::ModbusReadKind::InputRegister => "input_register",
                },
                data_type: m.data_type.data_type(),
                writable: m.is_writable(),
                topic: m.topic.clone(),
            })
            .collect();
        Self {
            simulation: config.simulation.enabled,
            ws_port: config.websocket.port,
            modbus_host: config.modbus.host.clone(),
            modbus_port: config.modbus.port,
            poll_interval_ms: config.modbus.poll_interval_ms,
            mappings,
        }
    }
}

/// HTTP 调试页面服务器。
pub struct WebServer {
    bind: SocketAddr,
    ui: Arc<WebUiConfig>,
}

impl WebServer {
    pub fn new(bind: SocketAddr, ui: WebUiConfig) -> Self {
        Self {
            bind,
            ui: Arc::new(ui),
        }
    }

    pub async fn run(self) -> Result<()> {
        let app = Router::new()
            .route("/", get(index_html))
            .route("/favicon.ico", get(favicon))
            .route("/api/health", get(health))
            .route("/api/config", get(config))
            .with_state(self.ui);
        let listener = tokio::net::TcpListener::bind(self.bind)
            .await
            .with_context(|| format!("bind web {}", self.bind))?;
        info!(addr = %self.bind, "HTTP debug server listening at http://{}", self.bind);
        axum::serve(listener, app)
            .await
            .context("HTTP server failed")?;
        Ok(())
    }
}

async fn index_html() -> Response {
    match Assets::get("index.html") {
        Some(content) => (
            [
                (header::CONTENT_TYPE, "text/html; charset=utf-8"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            content.data,
        )
            .into_response(),
        None => (StatusCode::INTERNAL_SERVER_ERROR, "index.html is missing").into_response(),
    }
}

async fn favicon() -> StatusCode {
    StatusCode::NO_CONTENT
}

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({ "status": "ok", "service": "rustiot" }))
}

async fn config(State(ui): State<Arc<WebUiConfig>>) -> Response {
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(ui.as_ref().clone()),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_index_exists_and_config_hides_credentials() {
        assert!(Assets::get("index.html").is_some());
        let mut config = AppConfig::simulation();
        config.mqtt.username = Some("secret-user".into());
        config.mqtt.password = Some("secret-pass".into());
        let ui = WebUiConfig::from_app_config(&config);
        let json = serde_json::to_string(&ui).unwrap();
        assert!(!json.contains("secret-user"));
        assert!(!json.contains("secret-pass"));
        assert!(json.contains("pump_running"));
    }
}
