//! RustIOT：基于 Rust 的轻量级 Modbus TCP ↔ MQTT ↔ WebSocket 边缘网关。
//!
//! 主要组件：
//! - [`modbus_client::ModbusPoller`]：定时采集 Modbus 点位并串行处理写入；
//! - [`mqtt_client::MqttService`]：将读数上报 MQTT、订阅写入命令并回传执行结果；
//! - [`ws_server::WsServer`]：向前端实时推送数据并接收写入请求；
//! - [`web_server::WebServer`]：内嵌、离线可用的调试面板与只读配置 API；
//! - [`gateway::Gateway`]：以上服务的生命周期与错误汇总；
//! - [`simulator`]：可选的进程内 Modbus TCP 从站和 MQTT 3.1.1 Broker，供离线仿真。

pub mod config;
pub mod gateway;
pub mod modbus_client;
pub mod mqtt_client;
pub mod protocol;
pub mod simulator;
pub mod web_server;
pub mod ws_server;
