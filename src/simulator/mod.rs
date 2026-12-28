//! 内置仿真设备：Modbus TCP 从站与最小 MQTT 3.1.1 Broker。
//!
//! 仅用于本机联调，不模拟真实设备的安全模型；默认只绑定回环地址。

pub mod modbus;
pub mod mqtt;

use std::net::SocketAddr;

use anyhow::{Context, Result, bail};
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tracing::info;

/// 同时管理仿真 Modbus 从站和 MQTT Broker 的后台任务。
///
/// 句柄被 drop 时 `JoinSet` 会自动中止全部任务；调用 [`Simulator::run`]
/// 可以在任意一个仿真组件异常退出时立即返回错误，供网关统一处理。
pub struct Simulator {
    pub modbus_addr: SocketAddr,
    pub mqtt_addr: SocketAddr,
    tasks: JoinSet<Result<()>>,
}

impl Simulator {
    /// 立即绑定两个仿真端口，使端口冲突在启动阶段就能报告给调用方。
    pub async fn start(modbus_addr: SocketAddr, mqtt_addr: SocketAddr) -> Result<Self> {
        let modbus_listener = TcpListener::bind(modbus_addr)
            .await
            .with_context(|| format!("bind simulated Modbus slave at {modbus_addr}"))?;
        let mqtt_listener = TcpListener::bind(mqtt_addr)
            .await
            .with_context(|| format!("bind simulated MQTT broker at {mqtt_addr}"))?;
        let modbus_addr = modbus_listener.local_addr()?;
        let mqtt_addr = mqtt_listener.local_addr()?;
        info!(addr = %modbus_addr, "Simulated Modbus TCP slave listening");
        info!(addr = %mqtt_addr, "Simulated MQTT 3.1.1 broker listening");

        let mut tasks = JoinSet::new();
        tasks.spawn(modbus::serve(modbus_listener));
        tasks.spawn(mqtt::serve(mqtt_listener));
        Ok(Self {
            modbus_addr,
            mqtt_addr,
            tasks,
        })
    }

    /// 等待仿真组件结束；任一组件返回错误或意外退出都会终止其余组件并上报警告。
    pub async fn run(mut self) -> Result<()> {
        while let Some(joined) = self.tasks.join_next().await {
            match joined {
                Ok(Ok(())) => self.tasks.abort_all(),
                Ok(Err(err)) => {
                    self.tasks.abort_all();
                    return Err(err);
                }
                Err(err) if err.is_cancelled() => {}
                Err(err) => {
                    self.tasks.abort_all();
                    bail!("simulator task failed: {err}");
                }
            }
        }
        Ok(())
    }
}
