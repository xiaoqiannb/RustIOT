//! WebSocket 实时数据与写入服务。
//!
//! 每个客户端连接拥有独立的有界发送队列：
//! - 订阅主事件总线，把 Modbus 读取结果与写入结果实时推送给客户端；
//! - 接收客户端的 `{"type":"write", ...}` JSON 写入请求，转成 [`ModbusCommand`]；
//! - 广播总线慢客户端不会阻塞其他客户端或轮询任务；
//! - 队列满或 JSON 非法时只向该客户端返回 `error` 帧，不会错误地广播拒绝结果。

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

use crate::modbus_client::ModbusCommand;
use crate::protocol::{BridgeMessage, ModbusWriteRequest, ModbusWriteResult, WsDataFrame};

/// 单个客户端的出站队列容量（按帧计）。
const CLIENT_QUEUE_CAPACITY: usize = 256;
/// WebSocket 服务关闭时等待写出任务收尾的上限。
const WRITER_SHUTDOWN_GRACE: Duration = Duration::from_millis(200);

/// WebSocket 服务：只持有广播总线的发送端与写入命令队列的发送端，
/// 每个新连接通过 `tx.subscribe()` 获得自己的接收端，无需共享注册表锁。
pub struct WsServer {
    bind: SocketAddr,
    bus_tx: broadcast::Sender<BridgeMessage>,
    command_tx: mpsc::Sender<ModbusCommand>,
}

impl WsServer {
    pub fn new(
        bind: SocketAddr,
        bus_tx: broadcast::Sender<BridgeMessage>,
        command_tx: mpsc::Sender<ModbusCommand>,
    ) -> Self {
        Self {
            bind,
            bus_tx,
            command_tx,
        }
    }

    /// 启动监听循环。返回时（或此 future 被取消时）`JoinSet` 自动中止所有连接任务。
    pub async fn run(self) -> Result<()> {
        let listener = TcpListener::bind(self.bind)
            .await
            .with_context(|| format!("bind websocket {}", self.bind))?;
        info!(addr = %self.bind, "WebSocket server listening");
        let mut connections = JoinSet::new();

        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (stream, peer) = accepted.context("accept WebSocket connection")?;
                    debug!(peer = %peer, "WebSocket TCP accepted");
                    connections.spawn(handle_connection(
                        stream,
                        peer,
                        self.bus_tx.clone(),
                        self.command_tx.clone(),
                    ));
                }
                joined = connections.join_next(), if !connections.is_empty() => {
                    if let Some(Err(err)) = joined
                        && !err.is_cancelled()
                    {
                        warn!(error = %err, "WebSocket connection task failed");
                    }
                }
            }
        }
    }
}

/// 持有写出任务句柄；连接处理 future 被取消/退出时自动中止写出任务。
struct WriterGuard(Option<JoinHandle<()>>);

impl Drop for WriterGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

#[derive(Serialize)]
struct WsWriteFrame<'a> {
    kind: &'static str,
    #[serde(flatten)]
    result: &'a ModbusWriteResult,
}

/// 将总线事件转为前端帧；返回 `None` 表示该事件不推送给 WebSocket 客户端。
fn encode_bridge_message(message: BridgeMessage) -> Option<String> {
    match message {
        BridgeMessage::ModbusReadResult(result) => {
            serde_json::to_string(&WsDataFrame::from(result)).ok()
        }
        BridgeMessage::ModbusWriteResult(result) => serde_json::to_string(&WsWriteFrame {
            kind: "write_result",
            result: &result,
        })
        .ok(),
        BridgeMessage::MqttIncoming(_) | BridgeMessage::Log(_) => None,
    }
}

fn error_frame(message: impl Into<String>, request_id: Option<String>) -> Message {
    let mut frame = json!({
        "kind": "error",
        "message": message.into(),
    });
    if let Some(request_id) = request_id {
        frame["request_id"] = Value::String(request_id);
    }
    Message::Text(frame.to_string())
}

fn write_result_frame(result: &ModbusWriteResult) -> Message {
    let frame = match serde_json::to_string(&WsWriteFrame {
        kind: "write_result",
        result,
    }) {
        Ok(frame) => frame,
        Err(err) => {
            warn!(error = %err, "serialize WebSocket write_result failed");
            return error_frame(
                "failed to serialize write result",
                result.request_id.clone(),
            );
        }
    };
    Message::Text(frame)
}

/// 解析前端写入请求并提交到有界命令队列。
///
/// 成功入队后实际执行结果由轮询任务广播（携带 `request_id`）。
/// 如果命令队列满载或轮询任务已停止，则只回给当前客户端失败结果。
async fn handle_client_text(
    text: &str,
    command_tx: &mpsc::Sender<ModbusCommand>,
    client_tx: &mpsc::Sender<Message>,
) {
    let mut value: Value = match serde_json::from_str(text) {
        Ok(value) => value,
        Err(err) => {
            let _ = client_tx
                .send(error_frame(format!("invalid JSON: {err}"), None))
                .await;
            return;
        }
    };
    let request_id = value
        .get("request_id")
        .and_then(Value::as_str)
        .map(str::to_owned);

    let Some(object) = value.as_object_mut() else {
        let _ = client_tx
            .send(error_frame(
                "WebSocket request must be a JSON object",
                request_id,
            ))
            .await;
        return;
    };
    let Some(kind) = object.remove("type") else {
        let _ = client_tx
            .send(error_frame(
                "missing field `type` (expected \"write\")",
                request_id,
            ))
            .await;
        return;
    };
    if kind.as_str() != Some("write") {
        let got = kind.as_str().unwrap_or("<non-string>");
        let _ = client_tx
            .send(error_frame(
                format!("unknown WebSocket request type '{got}'"),
                request_id,
            ))
            .await;
        return;
    }

    let remaining = Value::Object(std::mem::take(object));
    let request = match serde_json::from_value::<ModbusWriteRequest>(remaining) {
        Ok(request) => request,
        Err(err) => {
            let _ = client_tx
                .send(error_frame(
                    format!("invalid write request: {err}"),
                    request_id,
                ))
                .await;
            return;
        }
    };

    let (reply_tx, reply_rx) = oneshot::channel();
    let command = ModbusCommand::Write {
        request,
        reply: reply_tx,
    };
    match command_tx.try_send(command) {
        Ok(()) => {
            // 结果由总线广播，无需在此等待 oneshot。
            drop(reply_rx);
        }
        Err(mpsc::error::TrySendError::Full(ModbusCommand::Write { request, .. })) => {
            warn!(mapping = %request.mapping_name, "WebSocket write queue is full; command rejected");
            let result = ModbusWriteResult::failure(
                &request,
                "Modbus write queue is full; command rejected",
            );
            let _ = client_tx.send(write_result_frame(&result)).await;
        }
        Err(mpsc::error::TrySendError::Closed(ModbusCommand::Write { request, .. })) => {
            warn!(mapping = %request.mapping_name, "WebSocket write rejected: Modbus poller stopped");
            let result =
                ModbusWriteResult::failure(&request, "Modbus poller stopped; command rejected");
            let _ = client_tx.send(write_result_frame(&result)).await;
        }
    }
}

async fn handle_connection(
    stream: TcpStream,
    peer: SocketAddr,
    bus_tx: broadcast::Sender<BridgeMessage>,
    command_tx: mpsc::Sender<ModbusCommand>,
) -> Result<()> {
    let ws = accept_async(stream)
        .await
        .with_context(|| format!("WebSocket handshake with {peer} failed"))?;
    info!(peer = %peer, "WebSocket connected");
    let (mut write, mut read) = ws.split();
    let (client_tx, mut client_rx) = mpsc::channel::<Message>(CLIENT_QUEUE_CAPACITY);

    // 独立的写出任务：socket 发送变慢时只阻塞本客户端的出站队列。
    let mut writer = WriterGuard(Some(tokio::spawn(async move {
        while let Some(message) = client_rx.recv().await {
            if let Err(err) = write.send(message).await {
                debug!(peer = %peer, error = %err, "WebSocket write failed; closing writer");
                break;
            }
        }
    })));

    // 每个连接独立订阅主总线；慢客户端只会让自己收到 Lagged 而不是拖住别人。
    let mut bus_rx = bus_tx.subscribe();
    loop {
        tokio::select! {
            incoming = read.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        handle_client_text(text.as_str(), &command_tx, &client_tx).await;
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if client_tx.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(frame))) => {
                        debug!(peer = %peer, ?frame, "WebSocket close frame received");
                        break;
                    }
                    Some(Ok(Message::Binary(_))) => {
                        let _ = client_tx
                            .send(error_frame("binary frames are not supported; send UTF-8 JSON text", None))
                            .await;
                    }
                    Some(Ok(_)) => {}
                    Some(Err(err)) => {
                        debug!(peer = %peer, error = %err, "WebSocket read error");
                        break;
                    }
                    None => break,
                }
            }
            message = bus_rx.recv() => {
                match message {
                    Ok(message) => {
                        if let Some(frame) = encode_bridge_message(message)
                            && client_tx.send(Message::Text(frame)).await.is_err()
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        warn!(peer = %peer, skipped, "WebSocket client lagged; dropping oldest frames for it");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }

    // 正常退出时尽量发一个 Close 帧；随后丢弃队列并中止写出任务。
    let _ = client_tx.try_send(Message::Close(None));
    drop(client_tx);
    if let Some(handle) = writer.0.take() {
        let mut handle = handle;
        if tokio::time::timeout(WRITER_SHUTDOWN_GRACE, &mut handle)
            .await
            .is_err()
        {
            handle.abort();
        }
    }
    info!(peer = %peer, "WebSocket disconnected");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_request() -> ModbusWriteRequest {
        ModbusWriteRequest {
            mapping_name: "pump_running".into(),
            slave: 1,
            address: 0,
            registers: vec![],
            coils: vec![true],
            request_id: Some("req-1".into()),
        }
    }

    #[tokio::test]
    async fn invalid_text_only_reports_to_sender() {
        let (command_tx, mut command_rx) = mpsc::channel::<ModbusCommand>(4);
        let (client_tx, mut client_rx) = mpsc::channel::<Message>(4);

        handle_client_text("not json", &command_tx, &client_tx).await;
        let Message::Text(error) = client_rx.recv().await.unwrap() else {
            panic!("expected text")
        };
        let error: Value = serde_json::from_str(error.as_str()).unwrap();
        assert_eq!(error["kind"], "error");
        assert!(error["message"].as_str().unwrap().contains("invalid JSON"));
        assert!(command_rx.try_recv().is_err());

        handle_client_text(
            r#"{"type":"read","request_id":"x"}"#,
            &command_tx,
            &client_tx,
        )
        .await;
        let Message::Text(error) = client_rx.recv().await.unwrap() else {
            panic!("expected text")
        };
        let error: Value = serde_json::from_str(error.as_str()).unwrap();
        assert_eq!(error["kind"], "error");
        assert_eq!(error["request_id"], "x");
        assert!(command_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn valid_write_is_queued_once() {
        let (command_tx, mut command_rx) = mpsc::channel::<ModbusCommand>(4);
        let (client_tx, mut client_rx) = mpsc::channel::<Message>(4);
        let json = json!({
            "type": "write",
            "mapping_name": "pump_running",
            "slave": 1,
            "address": 0,
            "coils": [true],
            "request_id": "req-1",
        })
        .to_string();
        handle_client_text(&json, &command_tx, &client_tx).await;
        let ModbusCommand::Write { request, reply } = command_rx.try_recv().unwrap();
        assert_eq!(request, valid_request());
        assert!(
            client_rx.try_recv().is_err(),
            "no immediate response for accepted write"
        );
        drop(reply);
    }

    #[tokio::test]
    async fn full_queue_rejects_only_to_sender() {
        let (command_tx, mut command_rx) = mpsc::channel::<ModbusCommand>(1);
        let (_blocker_tx, blocker_rx) = oneshot::channel();
        command_tx
            .try_send(ModbusCommand::Write {
                request: valid_request(),
                reply: _blocker_tx,
            })
            .unwrap();
        let (client_tx, mut client_rx) = mpsc::channel::<Message>(4);
        let json = json!({
            "type": "write",
            "mapping_name": "pump_running",
            "slave": 1,
            "address": 0,
            "coils": [true],
            "request_id": "req-2",
        })
        .to_string();
        handle_client_text(&json, &command_tx, &client_tx).await;
        let Message::Text(frame) = client_rx.recv().await.unwrap() else {
            panic!("expected text")
        };
        let frame: Value = serde_json::from_str(frame.as_str()).unwrap();
        assert_eq!(frame["kind"], "write_result");
        assert_eq!(frame["success"], false);
        assert_eq!(frame["request_id"], "req-2");
        assert!(frame["error"].as_str().unwrap().contains("queue is full"));
        assert!(command_rx.try_recv().is_ok());
        assert!(command_rx.try_recv().is_err());
        drop(blocker_rx);
    }

    #[test]
    fn bridge_frames_flatten_results() {
        let read = BridgeMessage::ModbusReadResult(crate::protocol::ModbusReadResult::with_topic(
            "temperature",
            1,
            "factory/line1/temperature",
            crate::protocol::ModbusValue {
                register: 0,
                data_type: crate::protocol::ModbusDataType::HoldingRegister,
                coils: vec![],
                registers: vec![2350, 0],
            },
        ));
        let frame = encode_bridge_message(read).unwrap();
        let frame: Value = serde_json::from_str(&frame).unwrap();
        assert_eq!(frame["kind"], "data");
        assert_eq!(frame["mapping"], "temperature");
        assert_eq!(frame["registers"], json!([2350, 0]));

        let write = BridgeMessage::ModbusWriteResult(ModbusWriteResult::success(&valid_request()));
        let frame = encode_bridge_message(write).unwrap();
        let frame: Value = serde_json::from_str(&frame).unwrap();
        assert_eq!(frame["kind"], "write_result");
        assert_eq!(frame["success"], true);
        assert_eq!(frame["request_id"], "req-1");

        assert!(encode_bridge_message(BridgeMessage::Log("hi".into())).is_none());
        assert!(
            encode_bridge_message(BridgeMessage::MqttIncoming(
                crate::protocol::MqttMessage::new("t", vec![])
            ))
            .is_none()
        );
    }
}
