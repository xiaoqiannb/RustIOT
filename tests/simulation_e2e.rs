//! 64 位本机仿真的端到端回归测试。
//!
//! 每个测试都在独立的高位端口启动完整网关（仿真 Modbus 从站 + MQTT Broker +
//! 轮询器 + WebSocket + HTTP），通过真实 TCP / WebSocket / MQTT 客户端验证数据面，
//! 而不是只调用内部函数。

use std::net::{SocketAddr, TcpListener};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rustiot::config::AppConfig;
use rustiot::gateway::Gateway;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

const IO_TIMEOUT: Duration = Duration::from_secs(6);

type ClientWs = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// 同时占用四个临时端口后再释放，操作系统不会在同批分配中给出重复端口。
fn four_distinct_ports() -> [u16; 4] {
    let listeners: Vec<TcpListener> = (0..4)
        .map(|_| TcpListener::bind(("127.0.0.1", 0)).expect("reserve ephemeral port"))
        .collect();
    let first = listeners[0].local_addr().unwrap().port();
    let second = listeners[1].local_addr().unwrap().port();
    let third = listeners[2].local_addr().unwrap().port();
    let fourth = listeners[3].local_addr().unwrap().port();
    drop(listeners);
    [first, second, third, fourth]
}

async fn start_simulation() -> Gateway {
    let ports = four_distinct_ports();
    let mut config = AppConfig::simulation();
    config.modbus.port = ports[0];
    config.mqtt.port = ports[1];
    config.http.port = ports[2];
    config.websocket.port = ports[3];
    // 缩短测试轮询周期，同时保留足够宽裕的超时。
    config.modbus.poll_interval_ms = 80;
    config.modbus.request_timeout_ms = 800;
    config.modbus.connect_timeout_ms = 800;
    config.modbus.reconnect_delay_ms = 80;
    Gateway::start(config)
        .await
        .expect("start in-process simulation gateway")
}

async fn connect_ws(addr: SocketAddr) -> ClientWs {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        match connect_async(format!("ws://{addr}")).await {
            Ok((stream, _response)) => return stream,
            Err(err) if tokio::time::Instant::now() < deadline => {
                let _ = err;
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            Err(err) => panic!("connect WebSocket {addr}: {err}"),
        }
    }
}

async fn async_next_ws(ws: &mut ClientWs, waiting_for: &str) -> Value {
    loop {
        let message = match timeout(IO_TIMEOUT, ws.next()).await {
            Ok(Some(Ok(message))) => message,
            Ok(Some(Err(err))) => {
                panic!("WebSocket read error while waiting for {waiting_for}: {err}")
            }
            Ok(None) => panic!("WebSocket closed while waiting for {waiting_for}"),
            Err(_) => panic!("timed out waiting for WebSocket {waiting_for}"),
        };
        match message {
            Message::Text(text) => {
                return serde_json::from_str(&text.to_string())
                    .unwrap_or_else(|err| panic!("non-JSON WebSocket text '{text}': {err}"));
            }
            Message::Ping(_) | Message::Pong(_) => continue,
            Message::Close(frame) => {
                panic!("unexpected WebSocket close while waiting for {waiting_for}: {frame:?}")
            }
            other => {
                panic!("unexpected WebSocket frame while waiting for {waiting_for}: {other:?}")
            }
        }
    }
}

async fn ws_until(
    ws: &mut ClientWs,
    waiting_for: &str,
    predicate: impl Fn(&Value) -> bool,
) -> Value {
    loop {
        let value = async_next_ws(ws, waiting_for).await;
        if predicate(&value) {
            return value;
        }
    }
}

async fn ws_send_json(ws: &mut ClientWs, value: &Value) {
    ws.send(Message::Text(value.to_string()))
        .await
        .expect("send WebSocket JSON frame");
}

/// 订阅了一个或多个 MQTT 主题的测试观察者。
struct MqttProbe {
    client: rumqttc::AsyncClient,
    publishes: mpsc::UnboundedReceiver<rumqttc::Publish>,
    pump: JoinHandle<()>,
}

impl Drop for MqttProbe {
    fn drop(&mut self) {
        self.pump.abort();
    }
}

impl MqttProbe {
    async fn subscribe(addr: SocketAddr, client_id: &str, filters: &[&str]) -> Self {
        let mut options = rumqttc::MqttOptions::new(client_id, addr.ip().to_string(), addr.port());
        options.set_keep_alive(Duration::from_secs(10));
        options.set_clean_session(true);
        let (client, mut eventloop) = rumqttc::AsyncClient::new(options, 64);
        let (sender, publishes) = mpsc::unbounded_channel();
        let pump = tokio::spawn(async move {
            loop {
                match eventloop.poll().await {
                    Ok(rumqttc::Event::Incoming(rumqttc::Packet::Publish(publish))) => {
                        if sender.send(publish).is_err() {
                            break;
                        }
                    }
                    Ok(_) => {}
                    Err(err) => {
                        eprintln!("test MQTT observer eventloop stopped: {err}");
                        break;
                    }
                }
            }
        });
        for filter in filters {
            client
                .subscribe(*filter, rumqttc::QoS::AtLeastOnce)
                .await
                .expect("queue test MQTT subscription");
        }
        Self {
            client,
            publishes,
            pump,
        }
    }

    async fn publish_json(&self, topic: &str, payload: &Value) {
        self.client
            .publish(
                topic,
                rumqttc::QoS::AtLeastOnce,
                false,
                serde_json::to_vec(payload).unwrap(),
            )
            .await
            .expect("queue test MQTT publish");
    }

    async fn until_json(
        &mut self,
        waiting_for: &str,
        predicate: impl Fn(&str, &Value) -> bool,
    ) -> (String, Value) {
        let deadline = tokio::time::sleep(IO_TIMEOUT);
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                _ = &mut deadline => panic!("timed out waiting for MQTT {waiting_for}"),
                publish = self.publishes.recv() => {
                    let Some(publish) = publish else {
                        panic!("MQTT observer stopped while waiting for {waiting_for}");
                    };
                    let Ok(value) = serde_json::from_slice::<Value>(&publish.payload) else {
                        continue;
                    };
                    if predicate(&publish.topic, &value) {
                        return (publish.topic, value);
                    }
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simulation_polls_all_four_tables_over_websocket_and_mqtt() {
    let gateway = start_simulation().await;
    let mut ws = connect_ws(gateway.ws_addr).await;
    let mut mqtt =
        MqttProbe::subscribe(gateway.mqtt_addr, "rustiot-read-observer", &["factory/#"]).await;

    // --- WebSocket: 每个点位都应周期性收到扁平化的 data 帧。
    let mut seen = std::collections::HashSet::new();
    while seen.len() < 4 {
        let value = async_next_ws(&mut ws, "all four polled mappings").await;
        if value["kind"] != "data" {
            continue;
        }
        let mapping = value["mapping"]
            .as_str()
            .expect("mapping name in WsDataFrame")
            .to_owned();
        match mapping.as_str() {
            "temperature" => {
                assert_eq!(value["data_type"], "HoldingRegister");
                assert_eq!(value["register"], 0);
                assert_eq!(value["registers"], json!([2350, 0]));
                assert_eq!(value["coils"], json!([]));
                assert_eq!(value["slave"], 1);
                assert!(value["timestamp_ms"].as_i64().unwrap() > 0);
            }
            "pressure" => {
                assert_eq!(value["data_type"], "InputRegister");
                assert_eq!(value["registers"], json!([1013, 0]));
                assert_eq!(value["coils"], json!([]));
            }
            "pump_running" => {
                assert_eq!(value["data_type"], "Coil");
                assert_eq!(value["coils"], json!([true]));
                assert_eq!(value["registers"], json!([]));
            }
            "door_closed" => {
                assert_eq!(value["data_type"], "DiscreteInput");
                assert_eq!(value["coils"], json!([true]));
                assert_eq!(value["registers"], json!([]));
            }
            other => panic!("unexpected mapping from WebSocket: {other}"),
        }
        seen.insert(mapping);
    }

    // --- MQTT: 同样四张表的读数都应真正送达外部订阅者，而不只是“已入队”。
    for (topic, mapping, kind, coils, registers) in [
        (
            "factory/line1/temperature",
            "temperature",
            "HoldingRegister",
            json!([]),
            json!([2350, 0]),
        ),
        (
            "factory/line1/pressure",
            "pressure",
            "InputRegister",
            json!([]),
            json!([1013, 0]),
        ),
        (
            "factory/line1/pump_running",
            "pump_running",
            "Coil",
            json!([true]),
            json!([]),
        ),
        (
            "factory/line1/door_closed",
            "door_closed",
            "DiscreteInput",
            json!([true]),
            json!([]),
        ),
    ] {
        let (received_topic, payload) = mqtt
            .until_json(&format!("{topic} telemetry"), |received, payload| {
                received == topic && payload["mapping_name"] == mapping
            })
            .await;
        assert_eq!(received_topic, topic);
        assert_eq!(payload["slave"], 1);
        assert_eq!(payload["topic"], topic);
        assert_eq!(payload["value"]["data_type"], kind);
        assert_eq!(payload["value"]["coils"], coils);
        assert_eq!(payload["value"]["registers"], registers);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_and_mqtt_writes_update_device_and_acknowledge() {
    let gateway = start_simulation().await;
    let mut ws = connect_ws(gateway.ws_addr).await;
    let mut observer = MqttProbe::subscribe(
        gateway.mqtt_addr,
        "rustiot-write-observer",
        &["factory/#", "modbus/#"],
    )
    .await;

    // 先确认仿真的 MQTT 上行链路和 WebSocket 推送都在工作，再发写命令。
    let _ = async_next_ws(&mut ws, "initial WebSocket telemetry").await;
    observer
        .until_json("initial MQTT telemetry", |topic, _| {
            topic == "factory/line1/temperature"
        })
        .await;

    // --- 写路径 1: WebSocket -> Modbus 保持寄存器多字写入 -> MQTT 遥测/确认 + WS 结果。
    let write_temperature = json!({
        "type": "write",
        "mapping_name": "temperature",
        "slave": 1,
        "address": 0,
        "registers": [2500, 1],
        "request_id": "ws-temperature-1"
    });
    ws_send_json(&mut ws, &write_temperature).await;

    let ws_result = ws_until(&mut ws, "temperature write_result", |frame| {
        frame["kind"] == "write_result" && frame["request_id"] == "ws-temperature-1"
    })
    .await;
    assert_eq!(
        ws_result["success"], true,
        "unexpected WS result: {ws_result}"
    );
    assert_eq!(ws_result["mapping_name"], "temperature");
    assert_eq!(ws_result["registers"], json!([2500, 1]));
    assert!(ws_result.get("error").is_none());

    let ws_telemetry = ws_until(&mut ws, "updated temperature data", |frame| {
        frame["kind"] == "data" && frame["mapping"] == "temperature"
    })
    .await;
    assert_eq!(ws_telemetry["registers"], json!([2500, 1]));

    let (ack_topic, ack) = observer
        .until_json("temperature MQTT ack", |topic, payload| {
            topic == "modbus/1/temperature/ack" && payload["request_id"] == "ws-temperature-1"
        })
        .await;
    assert_eq!(ack_topic, "modbus/1/temperature/ack");
    assert_eq!(ack["success"], true);
    assert_eq!(ack["registers"], json!([2500, 1]));
    assert_eq!(ack["slave"], 1);
    assert_eq!(ack["address"], 0);
    assert!(ack.get("error").is_none());

    let (_, mqtt_telemetry) = observer
        .until_json("updated temperature MQTT telemetry", |topic, payload| {
            topic == "factory/line1/temperature"
                && payload["value"]["registers"] == json!([2500, 1])
        })
        .await;
    assert_eq!(mqtt_telemetry["value"]["data_type"], "HoldingRegister");

    // --- 写路径 2: 外部 MQTT 客户端 -> 订阅通配符 -> Modbus 线圈 -> WS 推送 + MQTT 遥测/确认。
    let write_pump = json!({
        "mapping_name": "pump_running",
        "slave": 1,
        "address": 0,
        "coils": [false],
        "request_id": "mqtt-pump-1"
    });
    observer
        .publish_json("modbus/1/pump_running/cmd", &write_pump)
        .await;

    let ws_write_result = ws_until(&mut ws, "pump MQTT write_result broadcast", |frame| {
        frame["kind"] == "write_result" && frame["request_id"] == "mqtt-pump-1"
    })
    .await;
    assert_eq!(
        ws_write_result["success"], true,
        "unexpected pump result: {ws_write_result}"
    );
    assert_eq!(ws_write_result["coils"], json!([false]));

    let ws_pump = ws_until(&mut ws, "updated pump_running data", |frame| {
        frame["kind"] == "data" && frame["mapping"] == "pump_running"
    })
    .await;
    assert_eq!(ws_pump["coils"], json!([false]));
    assert_eq!(ws_pump["data_type"], "Coil");

    let (pump_ack_topic, pump_ack) = observer
        .until_json("pump MQTT ack", |topic, payload| {
            topic == "modbus/1/pump_running/ack" && payload["request_id"] == "mqtt-pump-1"
        })
        .await;
    assert_eq!(pump_ack_topic, "modbus/1/pump_running/ack");
    assert_eq!(pump_ack["success"], true);
    assert_eq!(pump_ack["coils"], json!([false]));
    assert_eq!(pump_ack["registers"], json!([]));

    let (_, pump_telemetry) = observer
        .until_json("updated pump_running MQTT telemetry", |topic, payload| {
            topic == "factory/line1/pump_running" && payload["value"]["coils"] == json!([false])
        })
        .await;
    assert_eq!(pump_telemetry["mapping_name"], "pump_running");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_and_read_only_commands_are_rejected_without_corrupting_state() {
    let gateway = start_simulation().await;
    let mut ws = connect_ws(gateway.ws_addr).await;
    let mut observer = MqttProbe::subscribe(
        gateway.mqtt_addr,
        "rustiot-invalid-observer",
        &["factory/#", "modbus/#"],
    )
    .await;

    // 确认两路通道都已建立。
    let _ = async_next_ws(&mut ws, "initial WebSocket telemetry").await;
    observer
        .until_json("initial MQTT telemetry", |topic, _| {
            topic == "factory/line1/temperature"
        })
        .await;

    // WebSocket 非法 JSON：只回给发送者一个 error 帧。
    ws.send(Message::Text("{not-json".to_owned()))
        .await
        .unwrap();
    let parse_error = ws_until(&mut ws, "WS invalid JSON error", |frame| {
        frame["kind"] == "error"
    })
    .await;
    assert!(
        parse_error["message"]
            .as_str()
            .unwrap()
            .contains("invalid JSON"),
        "unexpected WS error: {parse_error}"
    );
    assert!(parse_error.get("request_id").is_none());

    // WebSocket 写只读离散输入：由轮询器校验点位并返回失败结果，不能改动实际线圈。
    let bad_ws_write = json!({
        "type": "write",
        "mapping_name": "door_closed",
        "slave": 1,
        "address": 0,
        "coils": [false],
        "request_id": "ws-read-only-1"
    });
    ws_send_json(&mut ws, &bad_ws_write).await;
    let rejected = ws_until(&mut ws, "WS read-only rejection", |frame| {
        frame["kind"] == "write_result" && frame["request_id"] == "ws-read-only-1"
    })
    .await;
    assert_eq!(rejected["success"], false);
    assert!(
        rejected["error"].as_str().unwrap().contains("read-only"),
        "unexpected rejection: {rejected}"
    );

    // MQTT 下发同一只读点位，写结果应发布到对应 ack 主题且 success=false。
    let bad_mqtt_write = json!({
        "mapping_name": "door_closed",
        "slave": 1,
        "address": 0,
        "coils": [false],
        "request_id": "mqtt-read-only-1"
    });
    observer
        .publish_json("modbus/1/door_closed/cmd", &bad_mqtt_write)
        .await;
    let (topic, ack) = observer
        .until_json("read-only MQTT rejection", |topic, payload| {
            topic == "modbus/1/door_closed/ack" && payload["request_id"] == "mqtt-read-only-1"
        })
        .await;
    assert_eq!(topic, "modbus/1/door_closed/ack");
    assert_eq!(ack["success"], false);
    assert!(ack.get("coils").unwrap().as_array().unwrap().is_empty());
    assert!(ack.get("registers").unwrap().as_array().unwrap().is_empty());
    assert!(
        ack["error"].as_str().unwrap().contains("read-only"),
        "unexpected rejection: {ack}"
    );

    // 后续轮询必须仍成功，并且只读点位保持默认 true；也证明一次业务拒绝没有弄坏 Modbus 连接。
    let unchanged = ws_until(
        &mut ws,
        "door_closed still true after rejected writes",
        |frame| frame["kind"] == "data" && frame["mapping"] == "door_closed",
    )
    .await;
    assert_eq!(unchanged["coils"], json!([true]));
    let (_, pump_telemetry) = observer
        .until_json("valid telemetry after rejected writes", |topic, payload| {
            topic == "factory/line1/door_closed" && payload["value"]["coils"] == json!([true])
        })
        .await;
    assert_eq!(pump_telemetry["mapping_name"], "door_closed");
}

async fn http_get(addr: SocketAddr, path: &str) -> (u16, String, String) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut stream = loop {
        match TcpStream::connect(addr).await {
            Ok(stream) => break stream,
            Err(_) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            Err(err) => panic!("connect HTTP {addr}: {err}"),
        }
    };
    let request =
        format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nAccept: */*\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    timeout(IO_TIMEOUT, stream.read_to_end(&mut response))
        .await
        .expect("HTTP response timeout")
        .expect("read HTTP response");
    let response = String::from_utf8(response).expect("HTTP response must be UTF-8");
    let (head, body) = response
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("malformed HTTP response: {response}"));
    let mut lines = head.lines();
    let status_line = lines.next().expect("HTTP status line");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("bad HTTP status line: {status_line}"));
    (
        status,
        lines.collect::<Vec<_>>().join("\n"),
        body.to_owned(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_dashboard_and_config_are_served_from_the_running_gateway() {
    let gateway = start_simulation().await;
    let expected_ws_port = gateway.ws_addr.port();
    let expected_modbus_port = gateway.modbus_addr.port();

    let (status, headers, body) = http_get(gateway.http_addr, "/").await;
    assert_eq!(status, 200);
    assert!(
        headers
            .to_ascii_lowercase()
            .contains("content-type: text/html"),
        "{headers}"
    );
    assert!(body.contains("<!DOCTYPE html>"));
    assert!(
        body.contains("RustIOT"),
        "dashboard title should be embedded"
    );
    assert!(
        body.len() > 10_000,
        "dashboard should be the complete embedded page"
    );
    assert!(
        !body.contains("http://cdn"),
        "dashboard should not depend on an external CDN"
    );
    assert!(
        !body.contains("https://cdn"),
        "dashboard should not depend on an external CDN"
    );

    let (status, headers, body) = http_get(gateway.http_addr, "/api/health").await;
    assert_eq!(status, 200);
    assert!(
        headers
            .to_ascii_lowercase()
            .contains("content-type: application/json"),
        "{headers}"
    );
    let health: Value = serde_json::from_str(&body).expect("/api/health must be valid JSON");
    assert_eq!(health, json!({ "status": "ok", "service": "rustiot" }));

    let (status, headers, body) = http_get(gateway.http_addr, "/api/config").await;
    assert_eq!(status, 200);
    assert!(
        headers
            .to_ascii_lowercase()
            .contains("content-type: application/json"),
        "{headers}"
    );
    let config: Value = serde_json::from_str(&body).expect("/api/config must be valid JSON");
    assert_eq!(config["simulation"], true);
    assert_eq!(config["ws_port"], expected_ws_port);
    assert_eq!(config["modbus_port"], expected_modbus_port);
    assert_eq!(config["mappings"].as_array().unwrap().len(), 4);
    assert!(config.get("mqtt").is_none());
    assert!(config.get("password").is_none());
    assert!(config.get("username").is_none());
    let text = config.to_string().to_ascii_lowercase();
    assert!(
        !text.contains("password"),
        "config API must not expose credentials: {text}"
    );
}
