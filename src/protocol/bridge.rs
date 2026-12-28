//! 组件间桥接消息定义。
//!
//! RustIOT 内部使用 `tokio::sync::broadcast` 作为事件总线，
//! 各组件（Modbus 轮询器、MQTT 客户端、WebSocket 服务）
//! 通过 [`BridgeMessage`] 相互解耦、协作；写入命令通过有界 `mpsc` 发给 Modbus 任务。

use serde::{Deserialize, Serialize};

use super::modbus::{ModbusDataType, ModbusValue, ModbusWriteRequest};
use super::mqtt::MqttMessage;

/// 广播总线上流转的统一消息类型。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum BridgeMessage {
    /// Modbus 读取结果（上报方向：Modbus → MQTT / WebSocket）
    ModbusReadResult(ModbusReadResult),
    /// Modbus 写入执行结果（带成功/失败信息）
    ModbusWriteResult(ModbusWriteResult),
    /// 收到的 MQTT 消息（供 WebSocket 调试面板展示）
    MqttIncoming(MqttMessage),
    /// 日志/提示文本
    Log(String),
}

/// 一次 Modbus 读取的完整结果，附带时间戳、点位名和上报 topic。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModbusReadResult {
    /// 点位名称（对应 [`ModbusRegisterMapping::name`](super::ModbusRegisterMapping::name)）
    pub mapping_name: String,
    /// 采集时间戳（毫秒，UNIX epoch）
    pub timestamp_ms: i64,
    /// 从站地址
    pub slave: u8,
    /// 读取到的值
    pub value: ModbusValue,
    /// 上报到 MQTT 时使用的 topic
    pub topic: String,
}

impl ModbusReadResult {
    /// 构造函数，topic 使用兼容的默认值 `modbus/{slave}/{name}`。
    pub fn new(mapping_name: impl Into<String>, slave: u8, value: ModbusValue) -> Self {
        let mapping_name = mapping_name.into();
        let topic = format!("modbus/{slave}/{mapping_name}");
        Self::with_topic(mapping_name, slave, topic, value)
    }

    /// 带显式上报 topic 的构造函数。
    pub fn with_topic(
        mapping_name: impl Into<String>,
        slave: u8,
        topic: impl Into<String>,
        value: ModbusValue,
    ) -> Self {
        Self {
            mapping_name: mapping_name.into(),
            timestamp_ms: now_ms(),
            slave,
            value,
            topic: topic.into(),
        }
    }
}

/// 一次 Modbus 写入的结果，供 WebSocket、MQTT 确认主题和调用方关联。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModbusWriteResult {
    /// 点位名称
    pub mapping_name: String,
    /// 结果时间戳（毫秒，UNIX epoch）
    pub timestamp_ms: i64,
    /// 目标从站
    pub slave: u8,
    /// 起始地址
    pub address: u16,
    /// 请求标识（如果调用方提供）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// 写入是否成功
    pub success: bool,
    /// 失败原因（成功时为 None）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// 写入成功的线圈值
    pub coils: Vec<bool>,
    /// 写入成功的保持寄存器值
    pub registers: Vec<u16>,
}

impl ModbusWriteResult {
    /// 构造成功结果。
    pub fn success(request: &ModbusWriteRequest) -> Self {
        Self {
            mapping_name: request.mapping_name.clone(),
            timestamp_ms: now_ms(),
            slave: request.slave,
            address: request.address,
            request_id: request.request_id.clone(),
            success: true,
            error: None,
            coils: request.coils.clone(),
            registers: request.registers.clone(),
        }
    }

    /// 构造失败结果（回显请求中的定位信息）。
    pub fn failure(request: &ModbusWriteRequest, error: impl Into<String>) -> Self {
        Self {
            success: false,
            error: Some(error.into()),
            coils: Vec::new(),
            registers: Vec::new(),
            ..Self::success(request)
        }
    }
}

/// 推送给 WebSocket 客户端的数据帧。
/// 与 [`BridgeMessage`] 相比字段更扁平，方便前端直接消费。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WsDataFrame {
    /// 帧类型，固定为 "data"
    pub kind: String,
    /// 点位名称
    pub mapping: String,
    /// 从站地址
    pub slave: u8,
    /// 采集时间戳（毫秒）
    pub timestamp_ms: i64,
    /// 起始寄存器/线圈地址
    pub register: u16,
    /// 数据类型
    pub data_type: ModbusDataType,
    /// 线圈值
    pub coils: Vec<bool>,
    /// 寄存器值
    pub registers: Vec<u16>,
}

impl From<ModbusReadResult> for WsDataFrame {
    fn from(r: ModbusReadResult) -> Self {
        Self {
            kind: "data".into(),
            mapping: r.mapping_name,
            slave: r.slave,
            timestamp_ms: r.timestamp_ms,
            register: r.value.register,
            data_type: r.value.data_type,
            coils: r.value.coils,
            registers: r.value.registers,
        }
    }
}

/// 获取当前时间的 UNIX epoch 毫秒数。
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
