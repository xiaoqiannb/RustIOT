//! MQTT 客户端服务。
//!
//! 职责：
//! 1. 连接 Broker，订阅配置中的下行 topic，并在每次重连成功后重新订阅；
//! 2. 把入站 JSON 解析为 [`ModbusWriteRequest`]，通过命令队列交给 Modbus 轮询任务；
//! 3. 监听事件总线，把 Modbus 读取结果发布到点位配置的 topic，把写入结果发布到确认 topic。

use std::time::Duration;

use anyhow::{Context, Result};
use rumqttc::{AsyncClient, Event, EventLoop, MqttOptions, Packet, QoS};
use serde_json::Value;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, error, info, warn};

use crate::modbus_client::ModbusCommand;
use crate::protocol::{BridgeMessage, ModbusWriteRequest, MqttConfig, MqttMessage};

/// 当 `run` future 被取消或返回时，自动中止其内部的事件循环任务，避免后台任务泄漏。
struct AbortOnDrop(Option<JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

/// MQTT 服务。
///
/// - `tx`：将 MQTT 入站消息注入总线；
/// - `rx`：从总线接收桥接消息并发布到 Broker；
/// - `command_tx`：把下行写命令交给 Modbus 轮询任务。
pub struct MqttService {
    config: MqttConfig,
    tx: broadcast::Sender<BridgeMessage>,
    rx: broadcast::Receiver<BridgeMessage>,
    command_tx: mpsc::Sender<ModbusCommand>,
}

impl MqttService {
    pub fn new(
        config: MqttConfig,
        tx: broadcast::Sender<BridgeMessage>,
        rx: broadcast::Receiver<BridgeMessage>,
        command_tx: mpsc::Sender<ModbusCommand>,
    ) -> Self {
        Self {
            config,
            tx,
            rx,
            command_tx,
        }
    }

    /// 启动 MQTT 服务。
    ///
    /// 事件循环运行在独立任务中（否则发布或订阅等待会阻塞入站接收），
    /// 本 future 轮询事件循环与订阅任务，同时运行发布循环；返回时中止事件循环任务。
    pub async fn run(self) -> Result<()> {
        let mut opts = MqttOptions::new(
            &self.config.client_id,
            &self.config.broker,
            self.config.port,
        );
        opts.set_keep_alive(Duration::from_secs(30));
        opts.set_clean_session(true);
        if let (Some(username), Some(password)) = (&self.config.username, &self.config.password) {
            opts.set_credentials(username.clone(), password.clone());
        }

        // 请求队列容量 10：发布循环使用 try_publish，Broker 暂时不可用时丢弃并告警，避免无限堆积。
        let (client, eventloop) = AsyncClient::new(opts, 10);
        let topics = self.config.subscribe_topics.clone();
        let tx = self.tx.clone();
        let command_tx = self.command_tx.clone();
        let subscribe_client = client.clone();

        info!(
            broker = %self.config.broker,
            port = self.config.port,
            client_id = %self.config.client_id,
            "MQTT client starting (automatic reconnect enabled)"
        );

        let event_task = tokio::spawn(async move {
            handle_event_loop(eventloop, subscribe_client, topics, tx, command_tx).await
        });
        let _guard = AbortOnDrop(Some(event_task));

        publish_loop(client, self.rx).await
    }
}

/// 处理 rumqttc 事件循环。它会自动重连，因此连接错误只需记录并等待片刻，
/// 后续 `poll` 会重新建立连接。订阅与入站处理都不在此处阻塞等待。
async fn handle_event_loop(
    mut eventloop: EventLoop,
    client: AsyncClient,
    topics: Vec<String>,
    tx: broadcast::Sender<BridgeMessage>,
    command_tx: mpsc::Sender<ModbusCommand>,
) {
    let mut subscriptions = JoinSet::new();

    loop {
        let polled = if subscriptions.is_empty() {
            eventloop.poll().await
        } else {
            tokio::select! {
                result = eventloop.poll() => result,
                joined = subscriptions.join_next() => {
                    match joined {
                        Some(Err(err)) if !err.is_cancelled() => warn!(error = %err, "MQTT subscription task failed"),
                        Some(Err(_)) => {}
                        Some(Ok(())) | None => {}
                    }
                    continue;
                }
            }
        };

        match polled {
            Ok(Event::Incoming(Packet::ConnAck(_))) => {
                info!(broker_topics = ?topics, "MQTT connected; subscribing to configured topics");
                // 取消上一次连接遗留的、可能仍在等待入队的旧订阅，避免重连后重复订阅。
                subscriptions.abort_all();
                while subscriptions.try_join_next().is_some() {}
                for topic in &topics {
                    let subscribe_client = client.clone();
                    let topic = topic.clone();
                    subscriptions.spawn(async move {
                        // subscribe().await 只等待本地请求队列有空间，不等待 SUBACK。
                        match subscribe_client
                            .subscribe(topic.clone(), QoS::AtLeastOnce)
                            .await
                        {
                            Ok(()) => info!(topic = %topic, "MQTT subscribe request queued"),
                            Err(err) => {
                                warn!(topic = %topic, error = %err, "MQTT subscribe request failed")
                            }
                        }
                    });
                }
            }
            Ok(Event::Incoming(Packet::Publish(publish))) => {
                let msg = MqttMessage {
                    topic: publish.topic.clone(),
                    payload: publish.payload.to_vec(),
                    qos: publish.qos as u8,
                    retain: publish.retain,
                };
                info!(
                    topic = %msg.topic,
                    bytes = msg.payload.len(),
                    "MQTT incoming message"
                );

                // 仅尝试把 payload 解析为写请求；普通遥测/状态消息不当作命令。
                match serde_json::from_slice::<ModbusWriteRequest>(&publish.payload) {
                    Ok(request) => {
                        let (reply_tx, reply_rx) = oneshot::channel();
                        let command = ModbusCommand::Write {
                            request,
                            reply: reply_tx,
                        };
                        match command_tx.try_send(command) {
                            Ok(()) => {
                                // 写结果由 Modbus 轮询任务广播并发布到 ack topic；
                                // 这里不保留 reply_rx，轮询任务会忽略发送失败的响应。
                                drop(reply_rx);
                                debug!(topic = %msg.topic, "MQTT write command accepted");
                            }
                            Err(mpsc::error::TrySendError::Full(command)) => {
                                warn!(topic = %msg.topic, "Modbus write queue is full; rejected MQTT command");
                                drop(command);
                            }
                            Err(mpsc::error::TrySendError::Closed(command)) => {
                                warn!(topic = %msg.topic, "Modbus poller stopped; rejected MQTT command");
                                drop(command);
                            }
                        }
                    }
                    Err(err) => {
                        debug!(topic = %msg.topic, error = %err, "MQTT payload is not a Modbus write request");
                    }
                }
                let _ = tx.send(BridgeMessage::MqttIncoming(msg));
            }
            Ok(_) => {}
            Err(err) => {
                error!(error = %err, "MQTT eventloop error; reconnecting after backoff");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    }
}

/// 发布循环：从广播总线接收消息并尝试发布到 Broker。
async fn publish_loop(
    client: AsyncClient,
    mut rx: broadcast::Receiver<BridgeMessage>,
) -> Result<()> {
    loop {
        match rx.recv().await {
            Ok(BridgeMessage::ModbusReadResult(result)) => {
                let topic = result.topic.clone();
                let payload =
                    serde_json::to_vec(&result).context("serialize Modbus read result")?;
                try_publish(&client, topic, payload);
            }
            Ok(BridgeMessage::ModbusWriteResult(result)) => {
                let topic = format!("modbus/{}/{}/ack", result.slave, result.mapping_name);
                let payload =
                    serde_json::to_vec(&result).context("serialize Modbus write result")?;
                try_publish(&client, topic, payload);
            }
            // 入站消息和内部日志不回发到 MQTT。
            Ok(BridgeMessage::MqttIncoming(_)) | Ok(BridgeMessage::Log(_)) => {}
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                warn!(
                    skipped,
                    "MQTT publish bus lagged; some messages were dropped"
                );
            }
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }
    Ok(())
}

/// 非阻塞发布：队列满或事件循环未运行时记录告警并丢弃该条消息，保持有界内存。
fn try_publish(client: &AsyncClient, topic: String, payload: Vec<u8>) {
    match client.try_publish(topic.clone(), QoS::AtLeastOnce, false, payload) {
        Ok(()) => debug!(topic = %topic, "MQTT publish queued"),
        Err(err) => warn!(topic = %topic, error = %err, "MQTT publish rejected/dropped"),
    }
}

/// 尝试将 MQTT payload 解析为任意 JSON 值。
pub fn parse_mqtt_to_value(payload: &[u8]) -> Option<Value> {
    serde_json::from_slice::<Value>(payload).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::ModbusReadResult;

    #[test]
    fn json_helpers_accept_normal_payloads() {
        assert!(parse_mqtt_to_value(br#"{"a":1}"#).is_some());
        assert!(parse_mqtt_to_value(b"not-json").is_none());
        let payload = br#"{"mapping_name":"pump_running","slave":1,"address":0,"coils":[true]}"#;
        assert!(serde_json::from_slice::<ModbusWriteRequest>(payload).is_ok());
        // 普通读数 JSON 不应被当作写命令。
        let reading = serde_json::to_vec(&ModbusReadResult::new(
            "pressure",
            1,
            crate::protocol::ModbusValue {
                register: 0,
                data_type: crate::protocol::ModbusDataType::InputRegister,
                coils: vec![],
                registers: vec![1013],
            },
        ))
        .unwrap();
        assert!(serde_json::from_slice::<ModbusWriteRequest>(&reading).is_err());
    }

    #[test]
    fn abort_guard_drops_handle_safely() {
        let guard = AbortOnDrop(None);
        drop(guard);
    }
}
