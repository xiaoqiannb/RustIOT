//! 应用配置：可从 JSON 文件加载，也内置了生产与仿真的默认配置。

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

use crate::modbus_client::ModbusPollerConfig;
use crate::protocol::{ModbusReadKind, ModbusRegisterMapping, MqttConfig};

/// 一个监听地址（HTTP 或 WebSocket）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BindConfig {
    pub host: String,
    pub port: u16,
}

impl BindConfig {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
        }
    }

    /// 将配置中的 host/port 解析为可直接 bind 的 SocketAddr。
    pub fn socket_addr(&self) -> Result<SocketAddr> {
        format!("{}:{}", self.host, self.port)
            .parse::<SocketAddr>()
            .with_context(|| {
                format!(
                    "invalid bind address '{}:{}' (use an IP literal, e.g. 127.0.0.1)",
                    self.host, self.port
                )
            })
    }
}

/// 内置仿真器开关。开启后主程序会自行启动 Modbus TCP 从站和 MQTT Broker，
/// 不需要额外安装任何外部服务。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulationConfig {
    #[serde(default)]
    pub enabled: bool,
}

/// 完整的应用配置。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppConfig {
    pub modbus: ModbusPollerConfig,
    #[serde(default)]
    pub mqtt: MqttConfig,
    pub http: BindConfig,
    pub websocket: BindConfig,
    #[serde(default)]
    pub simulation: SimulationConfig,
}

impl AppConfig {
    /// 面向真实设备/外部 Broker 的生产配置（常用地址的默认值）。
    pub fn production() -> Self {
        Self {
            modbus: ModbusPollerConfig {
                host: "127.0.0.1".into(),
                port: 502,
                mappings: builtin_mappings(),
                ..ModbusPollerConfig::default()
            },
            mqtt: MqttConfig::default(),
            http: BindConfig::new("0.0.0.0", 8080),
            websocket: BindConfig::new("0.0.0.0", 9001),
            simulation: SimulationConfig { enabled: false },
        }
    }

    /// 本机 64 位仿真配置：只监听回环地址，使用高位端口，避免与系统服务冲突。
    pub fn simulation() -> Self {
        Self {
            modbus: ModbusPollerConfig {
                host: "127.0.0.1".into(),
                port: 15_020,
                mappings: builtin_mappings(),
                ..ModbusPollerConfig::default()
            },
            mqtt: MqttConfig {
                broker: "127.0.0.1".into(),
                port: 18_830,
                client_id: "rustiot-simulator".into(),
                subscribe_topics: vec!["modbus/+/+/cmd".into()],
                ..MqttConfig::default()
            },
            http: BindConfig::new("127.0.0.1", 18_080),
            websocket: BindConfig::new("127.0.0.1", 18_081),
            simulation: SimulationConfig { enabled: true },
        }
    }

    /// 从 JSON 文件加载并校验。
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("read config file {}", path.display()))?;
        Self::from_json(&text).with_context(|| format!("invalid config file {}", path.display()))
    }

    /// 从 JSON 字符串解析并校验。
    pub fn from_json(text: &str) -> Result<Self> {
        let config: Self = serde_json::from_str(text).context("parse JSON config")?;
        config.validate()?;
        Ok(config)
    }

    /// 启动前校验所有关键字段，尽早暴露配置错误而不是等到运行时报错。
    pub fn validate(&self) -> Result<()> {
        self.modbus.validate()?;

        ensure!(
            !self.mqtt.broker.trim().is_empty(),
            "mqtt.broker must not be empty"
        );
        ensure!(self.mqtt.port != 0, "mqtt.port must not be 0");
        ensure!(
            !self.mqtt.client_id.trim().is_empty(),
            "mqtt.client_id must not be empty"
        );
        ensure!(
            self.mqtt.client_id.len() <= 23 || self.mqtt.client_id.starts_with("rustiot"),
            "mqtt.client_id is too long for strict MQTT 3.1.1 brokers (max 23 bytes)"
        );
        ensure!(
            !self.mqtt.subscribe_topics.is_empty(),
            "mqtt.subscribe_topics must contain at least one topic filter"
        );
        for topic in &self.mqtt.subscribe_topics {
            ensure!(
                rumqttc::valid_filter(topic),
                "invalid MQTT topic filter '{}'",
                topic
            );
        }
        ensure!(
            self.mqtt.username.is_some() == self.mqtt.password.is_some(),
            "mqtt.username and mqtt.password must be set together"
        );
        ensure!(
            !self.http.host.trim().is_empty() && self.http.port != 0,
            "http requires a non-empty host and a non-zero port"
        );
        ensure!(
            !self.websocket.host.trim().is_empty() && self.websocket.port != 0,
            "websocket requires a non-empty host and a non-zero port"
        );
        let http_addr = self.http.socket_addr().context("invalid http address")?;
        let ws_addr = self
            .websocket
            .socket_addr()
            .context("invalid websocket address")?;
        ensure!(
            http_addr.port() != ws_addr.port(),
            "http.port and websocket.port must differ (HTTP {} / WebSocket {})",
            http_addr.port(),
            ws_addr.port()
        );
        if self.simulation.enabled {
            ensure!(
                format!("{}:{}", self.modbus.host, self.modbus.port)
                    .parse::<SocketAddr>()
                    .is_ok(),
                "simulation requires modbus.host to be an IP literal (got '{}')",
                self.modbus.host
            );
            ensure!(
                format!("{}:{}", self.mqtt.broker, self.mqtt.port)
                    .parse::<SocketAddr>()
                    .is_ok(),
                "simulation requires mqtt.broker to be an IP literal (got '{}')",
                self.mqtt.broker
            );
            let modbus_port = self.modbus.port;
            let mqtt_port = self.mqtt.port;
            ensure!(
                modbus_port != mqtt_port
                    && modbus_port != http_addr.port()
                    && modbus_port != ws_addr.port()
                    && mqtt_port != http_addr.port()
                    && mqtt_port != ws_addr.port(),
                "simulation endpoints must use distinct ports (modbus {}, mqtt {}, http {}, websocket {})",
                modbus_port,
                mqtt_port,
                http_addr.port(),
                ws_addr.port()
            );
        }
        Ok(())
    }
}

/// 仿真设备与默认配置共用的四个点位，覆盖 Modbus 的四种地址空间：
///
/// | 点位 | 类型 | 地址 | 长度 | MQTT 上报 topic |
/// |---|---|---|---|---|
/// | temperature | HoldingRegister（可写） | 0 | 2 | factory/line1/temperature |
/// | pressure | InputRegister（只读） | 0 | 2 | factory/line1/pressure |
/// | pump_running | Coil（可写） | 0 | 1 | factory/line1/pump_running |
/// | door_closed | DiscreteInput（只读） | 0 | 1 | factory/line1/door_closed |
pub fn builtin_mappings() -> Vec<ModbusRegisterMapping> {
    vec![
        ModbusRegisterMapping {
            name: "temperature".into(),
            slave: 1,
            address: 0,
            len: 2,
            data_type: ModbusReadKind::HoldingRegister,
            topic: "factory/line1/temperature".into(),
        },
        ModbusRegisterMapping {
            name: "pressure".into(),
            slave: 1,
            address: 0,
            len: 2,
            data_type: ModbusReadKind::InputRegister,
            topic: "factory/line1/pressure".into(),
        },
        ModbusRegisterMapping {
            name: "pump_running".into(),
            slave: 1,
            address: 0,
            len: 1,
            data_type: ModbusReadKind::Coil,
            topic: "factory/line1/pump_running".into(),
        },
        ModbusRegisterMapping {
            name: "door_closed".into(),
            slave: 1,
            address: 0,
            len: 1,
            data_type: ModbusReadKind::DiscreteInput,
            topic: "factory/line1/door_closed".into(),
        },
    ]
}

/// 监听配置使用的标准退出信号（Ctrl-C）；Unix 上同时处理 SIGTERM。
pub async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            r = tokio::signal::ctrl_c() => r?,
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await?;
    }
    Ok(())
}

/// 轮询周期辅助校验。
pub(crate) fn validate_timeout(name: &str, ms: u64) -> Result<Duration> {
    if ms == 0 {
        bail!("{name} must be greater than 0 ms");
    }
    if ms > 3_600_000 {
        bail!("{name} is unreasonably large ({ms} ms)");
    }
    Ok(Duration::from_millis(ms))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builtin_configs_are_valid() {
        AppConfig::production().validate().unwrap();
        AppConfig::simulation().validate().unwrap();
        assert!(!AppConfig::production().simulation.enabled);
        assert!(AppConfig::simulation().simulation.enabled);
    }

    #[test]
    fn builtin_mappings_cover_four_modbus_tables() {
        let mappings = builtin_mappings();
        ModbusRegisterMapping::validate_all(&mappings).unwrap();
        assert_eq!(mappings.len(), 4);
        assert!(mappings.iter().any(|m| m.data_type == ModbusReadKind::Coil));
        assert!(
            mappings
                .iter()
                .any(|m| m.data_type == ModbusReadKind::DiscreteInput)
        );
        assert!(
            mappings
                .iter()
                .any(|m| m.data_type == ModbusReadKind::HoldingRegister)
        );
        assert!(
            mappings
                .iter()
                .any(|m| m.data_type == ModbusReadKind::InputRegister)
        );
    }

    #[test]
    fn config_round_trip_json() {
        let config = AppConfig::simulation();
        let text = serde_json::to_string_pretty(&config).unwrap();
        let parsed = AppConfig::from_json(&text).unwrap();
        assert_eq!(parsed, config);
    }

    #[test]
    fn shipped_production_example_is_valid() {
        let config: AppConfig =
            serde_json::from_str(include_str!("../config.example.json")).unwrap();
        config.validate().unwrap();
        assert!(!config.simulation.enabled);
        assert_eq!(config.modbus.mappings.len(), 4);
        assert_eq!(config.mqtt.port, 1883);
        assert_eq!(config.http.port, 8080);
        assert_eq!(config.websocket.port, 9001);
    }

    #[test]
    fn rejects_port_conflicts_and_bad_timeouts() {
        let mut config = AppConfig::simulation();
        config.websocket.port = config.http.port;
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("must differ")
        );

        let mut config = AppConfig::simulation();
        config.modbus.poll_interval_ms = 0;
        assert!(config.validate().is_err());

        let mut config = AppConfig::simulation();
        config.modbus.mappings[0].len = 0;
        assert!(config.validate().is_err());

        let mut config = AppConfig::simulation();
        config.mqtt.subscribe_topics = vec!["modbus/#/bad".into()];
        assert!(config.validate().is_err());
    }
}
