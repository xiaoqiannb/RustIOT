//! Modbus TCP 主站轮询器。
//!
//! 一个独立的 tokio 任务独占一条 Modbus TCP 连接：周期性读取所有点位并广播到事件总线，
//! 同时从有界命令队列接收写入请求。这样轮询与写入不会并发争用同一连接，
//! 连接断开后自动重连，写失败也不会终止轮询任务。

use std::io::ErrorKind;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::time::{Instant, MissedTickBehavior, timeout};
use tokio_modbus::client::Context as ModbusContext;
use tokio_modbus::client::tcp;
use tokio_modbus::prelude::{Reader, Slave, SlaveContext, Writer};
use tracing::{debug, info, warn};

use crate::config::validate_timeout;
use crate::protocol::{
    BridgeMessage, ModbusReadResult, ModbusRegisterMapping, ModbusValue, ModbusWriteRequest,
    ModbusWriteResult,
};

/// Modbus TCP 轮询与连接参数。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ModbusPollerConfig {
    /// 从站/网关地址（可以是 IP 或主机名）
    pub host: String,
    /// Modbus TCP 端口（通常 502）
    pub port: u16,
    /// 轮询周期（毫秒）
    pub poll_interval_ms: u64,
    /// 单次 Modbus 请求超时（毫秒）
    pub request_timeout_ms: u64,
    /// 建立 TCP 连接与握手超时（毫秒）
    pub connect_timeout_ms: u64,
    /// 连接失败/断开后的重连等待时间（毫秒）
    pub reconnect_delay_ms: u64,
    /// 点位映射表
    pub mappings: Vec<ModbusRegisterMapping>,
}

impl Default for ModbusPollerConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".into(),
            port: 502,
            poll_interval_ms: 1_000,
            request_timeout_ms: 1_000,
            connect_timeout_ms: 2_000,
            reconnect_delay_ms: 2_000,
            mappings: Vec::new(),
        }
    }
}

impl ModbusPollerConfig {
    /// 校验连接参数、超时与点位映射。
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.host.trim().is_empty(),
            "modbus.host must not be empty"
        );
        ensure!(self.port != 0, "modbus.port must not be 0");
        validate_timeout("modbus.poll_interval_ms", self.poll_interval_ms)?;
        validate_timeout("modbus.request_timeout_ms", self.request_timeout_ms)?;
        validate_timeout("modbus.connect_timeout_ms", self.connect_timeout_ms)?;
        validate_timeout("modbus.reconnect_delay_ms", self.reconnect_delay_ms)?;
        ModbusRegisterMapping::validate_all(&self.mappings)
    }

    fn poll_interval(&self) -> Duration {
        Duration::from_millis(self.poll_interval_ms)
    }

    fn request_timeout(&self) -> Duration {
        Duration::from_millis(self.request_timeout_ms)
    }

    fn connect_timeout(&self) -> Duration {
        Duration::from_millis(self.connect_timeout_ms)
    }

    fn reconnect_delay(&self) -> Duration {
        Duration::from_millis(self.reconnect_delay_ms)
    }
}

/// 发给轮询任务的写入命令。结果由轮询任务通过 [`BridgeMessage::ModbusWriteResult`]
/// 广播，并同时通过 `reply` 返回给发起方。
#[derive(Debug)]
pub enum ModbusCommand {
    Write {
        request: ModbusWriteRequest,
        reply: oneshot::Sender<ModbusWriteResult>,
    },
}

/// 写操作结果：区分可恢复的设备拒绝与需要重连的传输故障。
enum WriteOutcome {
    Ok,
    /// 校验失败或从站明确返回 Modbus 异常码；连接仍然可用。
    Rejected(String),
    /// 超时、连接关闭或 I/O 错误；需要丢弃当前连接。
    Transport(String),
}

pub struct ModbusPoller {
    config: ModbusPollerConfig,
    tx: broadcast::Sender<BridgeMessage>,
    command_rx: mpsc::Receiver<ModbusCommand>,
}

impl ModbusPoller {
    pub fn new(
        config: ModbusPollerConfig,
        tx: broadcast::Sender<BridgeMessage>,
        command_rx: mpsc::Receiver<ModbusCommand>,
    ) -> Self {
        Self {
            config,
            tx,
            command_rx,
        }
    }

    /// 运行轮询主循环。`command_rx` 关闭或广播总线无接收者时正常退出。
    pub async fn run(mut self) -> Result<()> {
        self.config.validate()?;
        let mut interval = tokio::time::interval(self.config.poll_interval());
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut connection: Option<ModbusContext> = None;
        // 使用 tokio 的 Instant 以兼容启用了 test-util 的虚拟时间。
        let mut next_connect = Instant::now();

        loop {
            tokio::select! {
                biased;
                command = self.command_rx.recv() => {
                    match command {
                        Some(command) => {
                            self.handle_command(&mut connection, &mut next_connect, command).await;
                        }
                        None => {
                            info!("write command queue closed; stopping Modbus poller");
                            break;
                        }
                    }
                }
                _ = interval.tick() => {
                    let now = Instant::now();
                    if connection.is_none() && now >= next_connect {
                        match self.connect().await {
                            Ok(ctx) => {
                                connection = Some(ctx);
                                info!(host = %self.config.host, port = self.config.port, "Modbus TCP connected");
                            }
                            Err(err) => {
                                next_connect = Instant::now() + self.config.reconnect_delay();
                                warn!(host = %self.config.host, port = self.config.port, error = %format!("{err:#}"), "Modbus connect failed; will retry");
                                // 未连接期间也要及时响应写入命令，失败结果立即返回。
                                continue;
                            }
                        }
                    }

                    let Some(mut ctx) = connection.take() else {
                        continue;
                    };
                    match self.poll_all(&mut ctx).await {
                        Ok(results) => {
                            connection = Some(ctx);
                            for result in results {
                                debug!(mapping = %result.mapping_name, "Modbus poll succeeded");
                                if self.tx.send(BridgeMessage::ModbusReadResult(result)).is_err() {
                                    info!("event bus has no receivers; stopping Modbus poller");
                                    return Ok(());
                                }
                            }
                        }
                        Err(err) => {
                            next_connect = Instant::now() + self.config.reconnect_delay();
                            warn!(error = %format!("{err:#}"), "Modbus poll failed; dropping connection and retrying");
                        }
                    }
                }
            }
        }

        // Context 的 Drop 会关闭连接；这里显式 drop 让意图更清晰。
        drop(connection);
        Ok(())
    }

    async fn connect(&self) -> Result<ModbusContext> {
        let host = &self.config.host;
        let port = self.config.port;
        let socket_addr = tokio::net::lookup_host((host.as_str(), port))
            .await
            .with_context(|| format!("resolve Modbus TCP server {host}:{port}"))?
            .next()
            .ok_or_else(|| anyhow!("Modbus TCP server {host}:{port} resolved to no address"))?;
        let connect = tcp::connect(socket_addr);
        let ctx = timeout(self.config.connect_timeout(), connect)
            .await
            .map_err(|_| {
                anyhow!(
                    "connect timed out after {} ms",
                    self.config.connect_timeout_ms
                )
            })?
            .with_context(|| format!("connect to Modbus TCP server {host}:{port}"))?;
        Ok(ctx)
    }

    /// 顺序读取所有点位。任一读取失败则整轮失败，避免广播不完整/不确定的数据。
    async fn poll_all(&self, ctx: &mut ModbusContext) -> Result<Vec<ModbusReadResult>> {
        let mut results = Vec::with_capacity(self.config.mappings.len());
        for mapping in &self.config.mappings {
            let value = self
                .read_mapping(ctx, mapping)
                .await
                .with_context(|| format!("poll mapping '{}'", mapping.name))?;
            results.push(ModbusReadResult::with_topic(
                mapping.name.clone(),
                mapping.slave,
                mapping.topic.clone(),
                value,
            ));
        }
        Ok(results)
    }

    async fn read_mapping(
        &self,
        ctx: &mut ModbusContext,
        mapping: &ModbusRegisterMapping,
    ) -> Result<ModbusValue> {
        ctx.set_slave(Slave(mapping.slave));
        let address = mapping.address;
        let len = mapping.len;
        let label = format!(
            "read {:?} slave={} address={} len={}",
            mapping.data_type, mapping.slave, address, len
        );

        // 每个协议请求单独计时；外层超时取消后连接状态不可信，由调用者丢弃整个连接。
        let value = match mapping.data_type {
            crate::protocol::ModbusReadKind::Coil => {
                let response = timeout(self.config.request_timeout(), ctx.read_coils(address, len))
                    .await
                    .map_err(|_| anyhow!("{label} timed out"))?
                    .with_context(|| format!("{label} I/O error or Modbus exception"))?;
                ensure!(
                    response.len() == usize::from(len),
                    "{label}: expected {len} coil(s), got {}",
                    response.len()
                );
                ModbusValue {
                    register: address,
                    data_type: mapping.data_type.data_type(),
                    coils: response,
                    registers: Vec::new(),
                }
            }
            crate::protocol::ModbusReadKind::DiscreteInput => {
                let response = timeout(
                    self.config.request_timeout(),
                    ctx.read_discrete_inputs(address, len),
                )
                .await
                .map_err(|_| anyhow!("{label} timed out"))?
                .with_context(|| format!("{label} I/O error or Modbus exception"))?;
                ensure!(
                    response.len() == usize::from(len),
                    "{label}: expected {len} discrete input(s), got {}",
                    response.len()
                );
                ModbusValue {
                    register: address,
                    data_type: mapping.data_type.data_type(),
                    coils: response,
                    registers: Vec::new(),
                }
            }
            crate::protocol::ModbusReadKind::HoldingRegister => {
                let response = timeout(
                    self.config.request_timeout(),
                    ctx.read_holding_registers(address, len),
                )
                .await
                .map_err(|_| anyhow!("{label} timed out"))?
                .with_context(|| format!("{label} I/O error or Modbus exception"))?;
                ensure!(
                    response.len() == usize::from(len),
                    "{label}: expected {len} register(s), got {}",
                    response.len()
                );
                ModbusValue {
                    register: address,
                    data_type: mapping.data_type.data_type(),
                    coils: Vec::new(),
                    registers: response,
                }
            }
            crate::protocol::ModbusReadKind::InputRegister => {
                let response = timeout(
                    self.config.request_timeout(),
                    ctx.read_input_registers(address, len),
                )
                .await
                .map_err(|_| anyhow!("{label} timed out"))?
                .with_context(|| format!("{label} I/O error or Modbus exception"))?;
                ensure!(
                    response.len() == usize::from(len),
                    "{label}: expected {len} register(s), got {}",
                    response.len()
                );
                ModbusValue {
                    register: address,
                    data_type: mapping.data_type.data_type(),
                    coils: Vec::new(),
                    registers: response,
                }
            }
        };
        Ok(value)
    }

    async fn handle_command(
        &self,
        connection: &mut Option<ModbusContext>,
        next_connect: &mut Instant,
        command: ModbusCommand,
    ) {
        let ModbusCommand::Write { request, reply } = command;
        let outcome = self.execute_write(connection, &request).await;
        let (result, should_broadcast) = match outcome {
            WriteOutcome::Ok => (ModbusWriteResult::success(&request), true),
            WriteOutcome::Rejected(message) => {
                warn!(mapping = %request.mapping_name, error = %message, "Modbus write rejected");
                (ModbusWriteResult::failure(&request, message), true)
            }
            WriteOutcome::Transport(message) => {
                warn!(mapping = %request.mapping_name, error = %message, "Modbus write failed at transport level; dropping connection");
                *connection = None;
                *next_connect = Instant::now() + self.config.reconnect_delay();
                (ModbusWriteResult::failure(&request, message), true)
            }
        };
        if should_broadcast {
            // 忽略“没有订阅者”，写结果仍通过 reply 返回给调用方。
            let _ = self
                .tx
                .send(BridgeMessage::ModbusWriteResult(result.clone()));
        }
        if reply.send(result.clone()).is_err() {
            debug!(mapping = %request.mapping_name, "write requester dropped before result");
        }
    }

    async fn execute_write(
        &self,
        connection: &mut Option<ModbusContext>,
        request: &ModbusWriteRequest,
    ) -> WriteOutcome {
        let Some(mapping) = self
            .config
            .mappings
            .iter()
            .find(|m| m.name == request.mapping_name)
        else {
            return WriteOutcome::Rejected(format!("unknown mapping '{}'", request.mapping_name));
        };
        if let Err(err) = request.validate_against(mapping) {
            return WriteOutcome::Rejected(err.to_string());
        }
        let Some(ctx) = connection.as_mut() else {
            return WriteOutcome::Rejected("Modbus device is not connected".into());
        };
        ctx.set_slave(Slave(mapping.slave));
        let address = mapping.address;
        let label = format!(
            "write {:?} slave={} address={}",
            mapping.data_type, mapping.slave, address
        );
        let timeout_duration = self.config.request_timeout();

        // 所有写分支的结果类型一致：外层超时 -> 内层 I/O -> 最内层从站响应。
        let response = match mapping.data_type {
            crate::protocol::ModbusReadKind::Coil if mapping.len == 1 => {
                timeout(
                    timeout_duration,
                    ctx.write_single_coil(address, request.coils[0]),
                )
                .await
            }
            crate::protocol::ModbusReadKind::Coil => {
                timeout(
                    timeout_duration,
                    ctx.write_multiple_coils(address, &request.coils),
                )
                .await
            }
            crate::protocol::ModbusReadKind::HoldingRegister if mapping.len == 1 => {
                timeout(
                    timeout_duration,
                    ctx.write_single_register(address, request.registers[0]),
                )
                .await
            }
            crate::protocol::ModbusReadKind::HoldingRegister => {
                timeout(
                    timeout_duration,
                    ctx.write_multiple_registers(address, &request.registers),
                )
                .await
            }
            _ => {
                return WriteOutcome::Rejected(
                    "only coils and holding registers can be written".into(),
                );
            }
        };

        match response {
            Err(_) => WriteOutcome::Transport(format!(
                "{label} timed out after {} ms",
                self.config.request_timeout_ms
            )),
            Ok(Err(io)) if io.kind() == ErrorKind::Other => {
                // tokio-modbus 0.7 把从站 Modbus 异常（MPDU）包装成 ErrorKind::Other。
                // 这类拒绝表示设备已应答且连接仍然同步，不应为此丢弃 TCP 连接。
                WriteOutcome::Rejected(format!("{label} rejected by Modbus slave: {io}"))
            }
            Ok(Err(io)) => WriteOutcome::Transport(format!("{label} I/O error: {io}")),
            Ok(Ok(())) => WriteOutcome::Ok,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid_once_mappings_are_present() {
        let mut config = ModbusPollerConfig::default();
        assert!(
            config.validate().is_err(),
            "empty mappings must be rejected"
        );
        config.mappings = crate::config::builtin_mappings();
        config.validate().unwrap();

        config.port = 0;
        assert!(config.validate().is_err());
        config.port = 502;
        config.poll_interval_ms = 0;
        assert!(config.validate().is_err());
        config.poll_interval_ms = 1_000;
        config.reconnect_delay_ms = u64::MAX;
        assert!(config.validate().is_err());
    }
}
