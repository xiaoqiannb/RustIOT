//! 网关组件装配与统一生命周期管理。

use std::net::SocketAddr;

use anyhow::{Context, Result, bail};
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinSet;
use tracing::{debug, error, info};

use crate::config::AppConfig;
use crate::modbus_client::{ModbusCommand, ModbusPoller};
use crate::mqtt_client::MqttService;
use crate::protocol::BridgeMessage;
use crate::simulator::Simulator;
use crate::web_server::{WebServer, WebUiConfig};
use crate::ws_server::WsServer;

/// 主广播总线容量（每条读数/写入结果占用一个槽位）。
const EVENT_BUS_CAPACITY: usize = 256;
/// Modbus 写入命令队列容量；满队列时接口返回明确的拒绝结果。
const COMMAND_QUEUE_CAPACITY: usize = 64;

/// 已启动网关的句柄。内部任务由 `JoinSet` 管理：drop 本句柄（或中止
/// [`Gateway::run`] future）会中止全部子任务及其连接任务，测试中不遗留后台任务。
pub struct Gateway {
    tasks: JoinSet<Result<()>>,
    pub http_addr: SocketAddr,
    pub ws_addr: SocketAddr,
    pub modbus_addr: SocketAddr,
    pub mqtt_addr: SocketAddr,
    pub simulation_enabled: bool,
}

impl Gateway {
    /// 校验配置、绑定仿真端口（如启用）并启动全部组件。
    pub async fn start(config: AppConfig) -> Result<Self> {
        config.validate().context("invalid gateway configuration")?;
        let http_addr = config.http.socket_addr()?;
        let ws_addr = config.websocket.socket_addr()?;
        let modbus_addr: SocketAddr = format!("{}:{}", config.modbus.host, config.modbus.port)
            .parse()
            .context("modbus.host must be an IP literal")?;
        let mqtt_addr: SocketAddr = format!("{}:{}", config.mqtt.broker, config.mqtt.port)
            .parse()
            .context("mqtt.broker must be an IP literal")?;

        let (bus_tx, _) = broadcast::channel::<BridgeMessage>(EVENT_BUS_CAPACITY);
        let (command_tx, command_rx) = mpsc::channel::<ModbusCommand>(COMMAND_QUEUE_CAPACITY);
        let mut tasks = JoinSet::new();

        // 先完成仿真端口绑定，端口冲突直接让 start 失败而不是产生一个半启动的网关。
        if config.simulation.enabled {
            let simulator = Simulator::start(modbus_addr, mqtt_addr)
                .await
                .context("start built-in simulator")?;
            debug!(modbus = %simulator.modbus_addr, mqtt = %simulator.mqtt_addr, "built-in simulator started");
            tasks.spawn(async move {
                simulator
                    .run()
                    .await
                    .context("built-in simulator stopped unexpectedly")
            });
        }

        let poller = ModbusPoller::new(config.modbus.clone(), bus_tx.clone(), command_rx);
        tasks.spawn(async move { poller.run().await.context("Modbus poller stopped") });

        let mqtt = MqttService::new(
            config.mqtt.clone(),
            bus_tx.clone(),
            bus_tx.subscribe(),
            command_tx.clone(),
        );
        tasks.spawn(async move { mqtt.run().await.context("MQTT service stopped") });

        let ws = WsServer::new(ws_addr, bus_tx.clone(), command_tx.clone());
        tasks.spawn(async move { ws.run().await.context("WebSocket server stopped") });

        let ui = WebUiConfig::from_app_config(&config);
        let web = WebServer::new(http_addr, ui);
        tasks.spawn(async move { web.run().await.context("HTTP debug server stopped") });

        // MQTT/WS 已各持有一个克隆；释放装配阶段的根 sender，使关闭链路可以传播。
        drop(command_tx);
        drop(bus_tx);

        info!(
            http = %http_addr,
            websocket = %ws_addr,
            modbus = %modbus_addr,
            mqtt = %mqtt_addr,
            simulation = config.simulation.enabled,
            "RustIOT gateway components started"
        );
        Ok(Self {
            tasks,
            http_addr,
            ws_addr,
            modbus_addr,
            mqtt_addr,
            simulation_enabled: config.simulation.enabled,
        })
    }

    /// 持续运行直到任一必要组件异常退出；出错时立即中止其余组件。
    pub async fn run(mut self) -> Result<()> {
        match self.tasks.join_next().await {
            Some(Ok(Ok(()))) => {
                self.tasks.abort_all();
                bail!("a gateway component exited unexpectedly without an error")
            }
            Some(Ok(Err(err))) => {
                error!(error = ?err, "gateway component failed; stopping all components");
                self.tasks.abort_all();
                Err(err)
            }
            Some(Err(join_err)) => {
                self.tasks.abort_all();
                if join_err.is_cancelled() {
                    bail!("a gateway component was cancelled unexpectedly");
                }
                bail!("a gateway component task failed: {join_err}")
            }
            None => bail!("gateway has no running components"),
        }
    }
}
