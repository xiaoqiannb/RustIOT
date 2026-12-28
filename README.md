# RustIOT

轻量级工业物联网边缘网关：**Modbus TCP ↔ MQTT 3.1.1 ↔ WebSocket / HTTP**。

当前版本已经能在 **64 位 x86_64 主机**上用纯软件仿真完整跑通：
程序自己启动 Modbus TCP 从站和 MQTT Broker，再通过同一套真实网络协议采集四个点位，
并把数据和写入结果推送到 WebSocket 与 MQTT、显示在内置网页上。

## 快速开始（内置仿真）

要求：Rust stable（edition 2024）、Windows / Linux / macOS。

```powershell
# 默认即仿真模式；建议用 release 跑长时间测试
cargo run --release -- --simulation

# 也可以不带参数
cargo run --release
```

启动后只需打开浏览器：

**<http://127.0.0.1:18080/>**

页面是编译进可执行文件里的离线仪表盘，会显示仿真点位实时值；可写点位可以在页面上修改。
不需要另装 Mosquitto、Modbus Slave 或数据库。

仿真模式只监听 `127.0.0.1`，所有端口均为非特权高位端口：

| 服务 | 地址 | 说明 |
|---|---|---|
| HTTP 仪表盘 | `http://127.0.0.1:18080/` | 内置离线网页；`/api/health`、`/api/config` |
| WebSocket | `ws://127.0.0.1:18081` | 实时推送 + 写命令 |
| MQTT Broker（内置仿真） | `mqtt://127.0.0.1:18830` | 程序内置，仅用于本地仿真 |
| Modbus TCP 从站（内置仿真） | `127.0.0.1:15020` | 程序内置，从站号 `1` |

启动日志会打印 `arch="x86_64"`、`pointer_width=64`、`mode="simulation"`；
按 `Ctrl-C` 优雅退出。

### 仿真点位

| 映射名 | Modbus 区域 | 地址 / 数量 | 初始值 | MQTT 遥测 topic | 可写 |
|---|---|---|---|---|---|
| `temperature` | HoldingRegister | 0 / 2 个寄存器 | `[2350, 0]` | `factory/line1/temperature` | 是 |
| `pressure` | InputRegister | 0 / 2 个寄存器 | `[1013, 0]` | `factory/line1/pressure` | 否 |
| `pump_running` | Coil | 0 / 1 位 | `[true]` | `factory/line1/pump_running` | 是 |
| `door_closed` | DiscreteInput | 0 / 1 位 | `[true]` | `factory/line1/door_closed` | 否 |

仿真状态保存在内存中，重启即恢复初始值。默认每 `1000 ms` 轮询全部点位。

## 真实设备 / 外部 Broker

```powershell
cargo run --release -- --config config.example.json
```

仓库里的 [`config.example.json`](config.example.json) 是一份可直接改地址后使用的完整配置，
默认连接 `192.168.1.50:502` 的 Modbus TCP 设备与 `127.0.0.1:1883` 的外部 MQTT Broker。
`simulation.enabled=false` 时程序不会启动内置从站或内置 Broker。
`mqtt.username` / `mqtt.password` 可省略，若需要认证则两者成对设置；`/api/config` 不会返回凭据。

其他命令行参数：

| 命令 | 作用 |
|---|---|
| `rustiot -h` / `--help` | 查看用法 |
| `rustiot -V` / `--version` | 查看版本 |
| `rustiot --config FILE` 或 `--config=FILE` | 加载 JSON 配置；启动前校验，不合法直接报错退出 |

`RUST_LOG=rustiot=debug` 可查看每次轮询与发布详情。

## 已实现的协议与边界

### Modbus TCP（主站）

- 轮询读取 Coils、Discrete Inputs、Holding Registers、Input Registers 四种区域。
- 写入支持 Holding Register（多个 16 位寄存器）和 Coil（多个位）；只读点位收到写请求会明确拒绝，不会改动设备。
- 建立连接、单次请求均有超时；连接失败或轮询失败后自动断开并在 `reconnect_delay_ms` 后重连。
- **尚未实现 Modbus RTU / 串口**，仅支持 Modbus TCP。

### MQTT 3.1.1

- 使用 `rumqttc` 客户端，异常断开自动重连并重新订阅。
- 每次成功读取后向对应点位 `topic` 发布 JSON 遥测，QoS 1（AtLeastOnce）。
- 每次写入后向 `modbus/{slave}/{mapping_name}/ack` 发布写入结果（QoS 1）。
- 订阅 `mqtt.subscribe_topics`（默认 `modbus/+/+/cmd`）；收到的合法写入请求会进入与 WebSocket 共用的 Modbus 命令队列。
- **不提供 MQTT 5 特性、TLS、持久会话或断网期间落盘缓存**；broker 长时间不可用时的消息不保证补发。
- 内置 Broker 是面向本地仿真的最小实现：明文 TCP、内存会话、不支持认证/TLS/持久化，请勿用作生产 Broker。

### WebSocket 实时推送

连接 `ws://<host>:<port>` 后服务端主动推送 JSON 文本帧，无需订阅消息：

- `kind: "data"`：读取结果，字段为 `mapping`、`slave`、`timestamp_ms`、`register`、`data_type`（`Coil` / `DiscreteInput` / `HoldingRegister` / `InputRegister`）、`coils`、`registers`；
- `kind: "write_result"`：写入结果，字段为 `mapping_name`、`slave`、`address`、`request_id`（若提供）、`timestamp_ms`、`success`、`error`（成功时省略）、`coils`、`registers`；
- `kind: "error"`：请求格式错误，只返回给发送方，含 `message` 和可选 `request_id`。

发送写请求（`type` 必须为 `write`）：

```json
{
  "type": "write",
  "mapping_name": "temperature",
  "slave": 1,
  "address": 0,
  "registers": [2500, 1],
  "request_id": "demo-1"
}
```

写线圈把 `registers` 换成 `coils`：

```json
{
  "type": "write",
  "mapping_name": "pump_running",
  "slave": 1,
  "address": 0,
  "coils": [false],
  "request_id": "demo-2"
}
```

`request_id` 可选，原样回显在写入结果中。写入结果会广播给所有 WebSocket 客户端，并发布到 MQTT 的 ack topic。
每个客户端有独立有界发送队列，慢客户端不会阻塞 Modbus 轮询或其他客户端；积压时会丢弃该客户端最旧的未发帧并继续推送最新数据。

### HTTP

- `GET /`：离线仪表盘（无外部 CDN 依赖）。
- `GET /api/config`：当前非敏感配置（仿真模式、端口、点位表、轮询周期）。
- `GET /api/health`：`{"status":"ok","service":"rustiot"}`。
- 当前没有鉴权、HTTPS、在线编辑配置或持久化日志 API；对外暴露时请放在受控内网/反向代理后。

## 64 位仿真验证

```powershell
cargo test --offline
```

测试既包含协议/配置单元测试，也包含真实网络端到端测试（[`tests/simulation_e2e.rs`](tests/simulation_e2e.rs)）：
每个用例启动完整网关，使用真实 WebSocket / MQTT 客户端和 HTTP 请求验证：

1. 四种 Modbus 区域均被采集，遥测真正到达 MQTT 订阅者并出现在 WebSocket 推送中；
2. 从 WebSocket 改保持寄存器、从 MQTT 改线圈，设备状态、WebSocket 推送、MQTT 遥测和 ack 全部一致；
3. 非法 JSON、只读点位写入被拒绝，且不会破坏后续轮询或改动设备状态；
4. 内嵌 HTTP 仪表盘与 `/api/config` 可访问且不泄露凭据。

本机实测环境：Windows x86_64（64 位），Rust 离线构建；二进制 `target/debug/RustIOT.exe` 启动后通过实测，端到端测试全部通过。
