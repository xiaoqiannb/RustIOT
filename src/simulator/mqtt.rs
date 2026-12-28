//! 最小 MQTT 3.1.1 Broker，仅用于本机仿真联调。
//!
//! 支持 CONNECT、PING、DISCONNECT、SUBSCRIBE/UNSUBSCRIBE（QoS 0/1 下行）、
//! PUBLISH QoS 0/1/2（QoS 2 接收握手），以及 `+` / `#` 通配符路由。
//! 不提供持久会话、保留消息持久化、认证鉴权或 TLS；不得作为生产 Broker 使用。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};
use bytes::BytesMut;
use rumqttc::mqttbytes::Error as MqttError;
use rumqttc::mqttbytes::QoS;
use rumqttc::mqttbytes::v4::{
    ConnAck, ConnectReturnCode, Packet, PubAck, PubComp, PubRec, Publish, SubAck,
    SubscribeReasonCode, UnsubAck,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, warn};

const BROKER_QUEUE_CAPACITY: usize = 1024;
const CLIENT_OUTBOX_CAPACITY: usize = 256;
const MAX_PACKET_SIZE: usize = 64 * 1024;

/// 持有后台任务句柄并在 drop 时中止它，避免取消监听 future 后遗留任务。
struct AbortOnDrop(Option<JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

enum BrokerCommand {
    Connected {
        client_id: u64,
        tx: mpsc::Sender<Packet>,
    },
    Packet {
        client_id: u64,
        packet: Packet,
    },
    Disconnected {
        client_id: u64,
    },
}

struct Session {
    tx: mpsc::Sender<Packet>,
    connected: bool,
    /// (topic filter, granted maximum QoS)
    filters: Vec<(String, QoS)>,
    next_packet_id: u16,
    incoming_qos2: HashSet<u16>,
}

impl Session {
    fn new(tx: mpsc::Sender<Packet>) -> Self {
        Self {
            tx,
            connected: false,
            filters: Vec::new(),
            next_packet_id: 1,
            incoming_qos2: HashSet::new(),
        }
    }

    fn allocate_packet_id(&mut self) -> u16 {
        let id = self.next_packet_id;
        self.next_packet_id = self.next_packet_id.wrapping_add(1);
        if self.next_packet_id == 0 {
            self.next_packet_id = 1;
        }
        id
    }

    fn send(&mut self, packet: Packet) -> bool {
        if self.tx.is_closed() {
            return false;
        }
        if self.tx.try_send(packet).is_err() {
            warn!(packet_id = ?self.tx.capacity(), "simulated MQTT client outbox full; dropping packet");
        }
        true
    }

    /// 让该连接的写出任务发送结束标记后退出，并清空会话状态。
    fn close(&mut self) {
        let _ = self.send(Packet::Disconnect);
        self.connected = false;
        self.filters.clear();
        self.incoming_qos2.clear();
    }
}

struct Broker {
    sessions: HashMap<u64, Session>,
}

impl Broker {
    fn new() -> Self {
        Self {
            sessions: HashMap::new(),
        }
    }

    fn handle(&mut self, command: BrokerCommand) {
        match command {
            BrokerCommand::Connected { client_id, tx } => {
                self.sessions.insert(client_id, Session::new(tx));
                debug!(client_id, "simulated MQTT connection registered");
            }
            BrokerCommand::Disconnected { client_id } => {
                self.sessions.remove(&client_id);
                debug!(client_id, "simulated MQTT connection removed");
            }
            BrokerCommand::Packet { client_id, packet } => {
                self.handle_packet(client_id, packet);
                // 写端已关闭的客户端没有保留价值。
                self.sessions.retain(|_, session| !session.tx.is_closed());
            }
        }
    }

    fn handle_packet(&mut self, client_id: u64, packet: Packet) {
        let Some(session) = self.sessions.get_mut(&client_id) else {
            return;
        };
        match packet {
            Packet::Connect(connect) => {
                if connect.protocol != rumqttc::mqttbytes::Protocol::V4 {
                    warn!(
                        client_id,
                        "simulated MQTT broker only supports MQTT 3.1.1 (protocol level 4)"
                    );
                    let _ = session.send(Packet::ConnAck(ConnAck::new(
                        ConnectReturnCode::RefusedProtocolVersion,
                        false,
                    )));
                    session.close();
                    return;
                }
                debug!(client_id, client = %connect.client_id, keep_alive = connect.keep_alive, "simulated MQTT CONNECT accepted");
                session.connected = true;
                session.filters.clear();
                session.incoming_qos2.clear();
                let _ = session.send(Packet::ConnAck(ConnAck::new(
                    ConnectReturnCode::Success,
                    false,
                )));
            }
            Packet::PingReq => {
                if session.connected {
                    let _ = session.send(Packet::PingResp);
                }
            }
            Packet::Disconnect => {
                session.close();
            }
            Packet::Subscribe(subscribe) if session.connected => {
                let mut return_codes = Vec::with_capacity(subscribe.filters.len());
                for filter in subscribe.filters {
                    if rumqttc::valid_filter(&filter.path) {
                        // 本仿真 Broker 只下行 QoS 0/1；对 QoS2 请求降级为 QoS1。
                        let granted = if filter.qos == QoS::AtMostOnce {
                            QoS::AtMostOnce
                        } else {
                            QoS::AtLeastOnce
                        };
                        session
                            .filters
                            .retain(|(existing, _)| existing != &filter.path);
                        session.filters.push((filter.path, granted));
                        return_codes.push(SubscribeReasonCode::Success(granted));
                    } else {
                        return_codes.push(SubscribeReasonCode::Failure);
                    }
                }
                let _ = session.send(Packet::SubAck(SubAck::new(subscribe.pkid, return_codes)));
            }
            Packet::Unsubscribe(unsubscribe) if session.connected => {
                session
                    .filters
                    .retain(|(filter, _)| !unsubscribe.topics.iter().any(|topic| topic == filter));
                let _ = session.send(Packet::UnsubAck(UnsubAck::new(unsubscribe.pkid)));
            }
            Packet::Publish(publish) if session.connected => {
                if !valid_publish_topic(&publish.topic) {
                    warn!(client_id, topic = %publish.topic, "simulated MQTT broker rejected invalid publish topic");
                    session.close();
                    return;
                }
                match publish.qos {
                    QoS::AtMostOnce => {
                        let packet = publish;
                        self.route(&packet);
                    }
                    QoS::AtLeastOnce => {
                        let pkid = publish.pkid;
                        let packet = publish;
                        self.route(&packet);
                        if let Some(session) = self.sessions.get_mut(&client_id) {
                            let _ = session.send(Packet::PubAck(PubAck::new(pkid)));
                        }
                    }
                    QoS::ExactlyOnce => {
                        let pkid = publish.pkid;
                        let first_delivery = session.incoming_qos2.insert(pkid);
                        let _ = session.send(Packet::PubRec(PubRec::new(pkid)));
                        if first_delivery {
                            let packet = publish;
                            self.route(&packet);
                        }
                    }
                }
            }
            Packet::PubRel(pub_rel) if session.connected => {
                session.incoming_qos2.remove(&pub_rel.pkid);
                let _ = session.send(Packet::PubComp(PubComp::new(pub_rel.pkid)));
            }
            // 本 Broker 下行最高 QoS1，收到客户端来的确认无需额外处理。
            Packet::PubAck(_) | Packet::PubRec(_) | Packet::PubComp(_) => {}
            _ => {}
        }
    }

    fn route(&mut self, publish: &Publish) {
        for session in self.sessions.values_mut() {
            if !session.connected {
                continue;
            }
            // 同一客户端被多个过滤器命中时只投递一次，取最高授予 QoS。
            let Some(granted) = session
                .filters
                .iter()
                .filter(|(filter, _)| topic_matches(filter, &publish.topic))
                .map(|(_, qos)| *qos)
                .max_by_key(|qos| u8::from(*qos != QoS::AtMostOnce))
            else {
                continue;
            };
            let qos = if publish.qos == QoS::AtMostOnce {
                QoS::AtMostOnce
            } else {
                granted
            };
            let mut delivery = Publish::new(publish.topic.clone(), qos, publish.payload.to_vec());
            delivery.retain = publish.retain;
            if qos != QoS::AtMostOnce {
                let pkid = session.allocate_packet_id();
                delivery.pkid = pkid;
            }
            if !session.send(Packet::Publish(delivery)) {
                debug!("dropped publish for closed simulated MQTT session");
            }
        }
    }
}

async fn broker_loop(mut commands: mpsc::Receiver<BrokerCommand>) {
    let mut broker = Broker::new();
    while let Some(command) = commands.recv().await {
        broker.handle(command);
    }
}

/// 合法的 PUBLISH 主题名：非空、无通配符、无 NUL。`$` 开头合法但受通配符规则限制。
fn valid_publish_topic(topic: &str) -> bool {
    !topic.is_empty()
        && !topic.contains('+')
        && !topic.contains('#')
        && !topic.contains('\0')
        && topic.len() <= u16::MAX as usize
}

/// MQTT 3.1.1 主题过滤器匹配（支持单层 `+` 与多层 `#`）。
fn topic_matches(filter: &str, topic: &str) -> bool {
    if topic.is_empty() {
        return false;
    }
    // 以 `$` 开头的系统主题不能由首层通配符匹配。
    if topic.starts_with('$') && (filter.starts_with('#') || filter.starts_with('+')) {
        return false;
    }
    let filter_levels: Vec<&str> = filter.split('/').collect();
    let topic_levels: Vec<&str> = topic.split('/').collect();
    let mut fi = 0;
    let mut ti = 0;
    while fi < filter_levels.len() {
        let part = filter_levels[fi];
        if part == "#" {
            return fi == filter_levels.len() - 1;
        }
        if ti >= topic_levels.len() {
            return false;
        }
        if part != "+" && part != topic_levels[ti] {
            return false;
        }
        fi += 1;
        ti += 1;
    }
    ti == topic_levels.len()
}

/// 监听 Broker 端口直到 future 被取消。
pub async fn serve(listener: TcpListener) -> Result<()> {
    let (command_tx, command_rx) = mpsc::channel::<BrokerCommand>(BROKER_QUEUE_CAPACITY);
    let _broker_guard = AbortOnDrop(Some(tokio::spawn(broker_loop(command_rx))));
    let next_id = Arc::new(AtomicU64::new(1));
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, peer) = accepted.context("accept simulated MQTT connection")?;
                let client_id = next_id.fetch_add(1, Ordering::Relaxed);
                let commands = command_tx.clone();
                debug!(client_id, %peer, "simulated MQTT TCP accepted");
                connections.spawn(async move {
                    if let Err(err) = serve_connection(stream, peer, client_id, commands).await {
                        debug!(client_id, %peer, error = %err, "simulated MQTT connection closed");
                    }
                });
            }
            joined = connections.join_next(), if !connections.is_empty() => {
                if let Some(Err(err)) = joined
                    && !err.is_cancelled()
                {
                    warn!(error = %err, "simulated MQTT connection task panicked");
                }
            }
        }
    }
    #[allow(unreachable_code)]
    {
        drop(_broker_guard);
        Ok(())
    }
}

async fn serve_connection(
    stream: TcpStream,
    _peer: std::net::SocketAddr,
    client_id: u64,
    commands: mpsc::Sender<BrokerCommand>,
) -> Result<()> {
    let (mut reader, mut writer_stream) = stream.into_split();
    let (out_tx, mut out_rx) = mpsc::channel::<Packet>(CLIENT_OUTBOX_CAPACITY);
    commands
        .send(BrokerCommand::Connected {
            client_id,
            tx: out_tx,
        })
        .await
        .ok()
        .context("simulated MQTT broker stopped")?;

    let writer = AbortOnDrop(Some(tokio::spawn(async move {
        while let Some(packet) = out_rx.recv().await {
            let mut bytes = BytesMut::new();
            if let Err(err) = packet.write(&mut bytes, MAX_PACKET_SIZE) {
                debug!(client_id, error = %err, "failed to encode outgoing simulated MQTT packet");
                break;
            }
            if let Err(err) = writer_stream.write_all(&bytes).await {
                debug!(client_id, error = %err, "simulated MQTT write failed");
                break;
            }
            // `Packet::Disconnect` 是 Broker 通知本连接写出任务自行关闭的哨兵；
            // 对客户端则表现为服务端关闭 TCP，不会伪装成客户端发出的 DISCONNECT。
            if matches!(packet, Packet::Disconnect) {
                break;
            }
        }
    })));

    let result = read_packets(&mut reader, client_id, &commands).await;
    let _ = commands
        .send(BrokerCommand::Disconnected { client_id })
        .await;
    drop(writer);
    result
}

async fn read_packets(
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    client_id: u64,
    commands: &mpsc::Sender<BrokerCommand>,
) -> Result<()> {
    let mut buffer = BytesMut::with_capacity(4096);
    loop {
        let read = reader.read_buf(&mut buffer).await?;
        if read == 0 {
            return Ok(());
        }
        loop {
            match Packet::read(&mut buffer, MAX_PACKET_SIZE) {
                Ok(Packet::Disconnect) => {
                    let _ = commands
                        .send(BrokerCommand::Packet {
                            client_id,
                            packet: Packet::Disconnect,
                        })
                        .await;
                    return Ok(());
                }
                Ok(packet) => {
                    let unsupported_protocol = matches!(
                        &packet,
                        Packet::Connect(connect)
                            if connect.protocol != rumqttc::mqttbytes::Protocol::V4
                    );
                    commands
                        .send(BrokerCommand::Packet { client_id, packet })
                        .await
                        .ok()
                        .context("simulated MQTT broker stopped")?;
                    if unsupported_protocol {
                        return Ok(());
                    }
                }
                Err(MqttError::InsufficientBytes(_)) => break,
                Err(err) => {
                    bail!("invalid MQTT packet from client {client_id}: {err}")
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_matching_follows_mqtt_levels() {
        assert!(topic_matches("factory/+/+/cmd", "factory/1/pump/cmd"));
        assert!(topic_matches("factory/#", "factory/line1/temperature"));
        assert!(topic_matches("factory/#", "factory"));
        assert!(topic_matches("#", "a/b/c"));
        assert!(topic_matches("+/+/+", "a/b/c"));
        assert!(topic_matches("a/+/c", "a//c"));
        assert!(!topic_matches(
            "factory/+/+/cmd",
            "factory/1/pump_running/cmd/extra"
        ));
        assert!(!topic_matches("factory/+/cmd", "factory/line1/cmd/extra"));
        assert!(!topic_matches(
            "factory/line1/temperature",
            "factory/line1/pressure"
        ));
        assert!(!topic_matches("a/b/#/c", "a/b/x/c"));
        assert!(!topic_matches("#", "$SYS/broker/load"));
        assert!(!topic_matches("+/monitor", "$SYS/monitor"));
        assert!(topic_matches("$SYS/#", "$SYS/monitor"));
        assert!(!topic_matches("a/b/+", "a/b"));
        assert!(topic_matches("a/b/+", "a/b/"));
        assert!(!topic_matches("a/b/#", "a/bx"));
    }

    #[test]
    fn publish_topic_validation() {
        assert!(valid_publish_topic("modbus/1/pump/ack"));
        assert!(valid_publish_topic("$SYS/status"));
        assert!(!valid_publish_topic(""));
        assert!(!valid_publish_topic("a/+/b"));
        assert!(!valid_publish_topic("a/#"));
        assert!(!valid_publish_topic("a\0b"));
    }

    #[test]
    fn routing_clones_payload_and_allocates_packet_ids() {
        let mut broker = Broker::new();
        let (tx_a, mut rx_a) = mpsc::channel(8);
        let (tx_b, mut rx_b) = mpsc::channel(8);
        broker.sessions.insert(1, Session::new(tx_a));
        broker.sessions.insert(2, Session::new(tx_b));
        for id in [1, 2] {
            broker.handle_packet(
                id,
                Packet::Connect(rumqttc::mqttbytes::v4::Connect::new(format!("c{id}"))),
            );
            assert!(matches!(
                rx_and_discard(if id == 1 { &mut rx_a } else { &mut rx_b }),
                Packet::ConnAck(_)
            ));
        }
        broker.handle_packet(
            1,
            Packet::Subscribe(rumqttc::mqttbytes::v4::Subscribe {
                pkid: 10,
                filters: vec![
                    rumqttc::mqttbytes::v4::SubscribeFilter::new(
                        "factory/#".into(),
                        QoS::ExactlyOnce,
                    ),
                    rumqttc::mqttbytes::v4::SubscribeFilter::new(
                        "factory/+/+".into(),
                        QoS::AtMostOnce,
                    ),
                ],
            }),
        );
        let Packet::SubAck(ack) = rx_and_discard(&mut rx_a) else {
            panic!("expected suback")
        };
        assert_eq!(
            ack.return_codes,
            vec![
                SubscribeReasonCode::Success(QoS::AtLeastOnce),
                SubscribeReasonCode::Success(QoS::AtMostOnce)
            ]
        );
        broker.handle_packet(
            2,
            Packet::Subscribe(rumqttc::mqttbytes::v4::Subscribe {
                pkid: 11,
                filters: vec![rumqttc::mqttbytes::v4::SubscribeFilter::new(
                    "other/#".into(),
                    QoS::AtLeastOnce,
                )],
            }),
        );
        let _ = rx_and_discard(&mut rx_b);
        let mut outgoing = Publish::new("factory/line1/temp", QoS::AtLeastOnce, vec![1, 2, 3]);
        outgoing.pkid = 77;
        broker.handle_packet(1, Packet::Publish(outgoing));
        // 自发布自订阅：QoS1 ack 与路由下行投递各一帧。
        let mut delivered = 0;
        for _ in 0..2 {
            match rx_and_discard(&mut rx_a) {
                Packet::PubAck(ack) => assert_eq!(ack.pkid, 77),
                Packet::Publish(publish) => {
                    delivered += 1;
                    assert_eq!(publish.topic, "factory/line1/temp");
                    assert_eq!(publish.payload.to_vec(), vec![1, 2, 3]);
                    assert_eq!(publish.qos, QoS::AtLeastOnce);
                    assert_eq!(publish.pkid, 1);
                }
                other => panic!("unexpected packet: {other:?}"),
            }
        }
        assert_eq!(delivered, 1, "multiple matching filters deliver only once");
        assert!(
            rx_b.try_recv().is_err(),
            "unrelated subscription must not receive publish"
        );
    }

    fn rx_and_discard(rx: &mut mpsc::Receiver<Packet>) -> Packet {
        rx.try_recv().expect("expected packet")
    }
}
