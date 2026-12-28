//! 面向联调的 Modbus TCP 从站。
//!
//! 支持功能码 01/02/03/04 读取、05/06/0F/10 写入，完整实现地址/数量/字节数校验
//! 与标准异常应答。一个仿真从站保存四张标准数据表，供默认点位映射直接使用。

use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};

use anyhow::Result;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tracing::{debug, warn};

const FC_READ_COILS: u8 = 0x01;
const FC_READ_DISCRETE_INPUTS: u8 = 0x02;
const FC_READ_HOLDING_REGISTERS: u8 = 0x03;
const FC_READ_INPUT_REGISTERS: u8 = 0x04;
const FC_WRITE_SINGLE_COIL: u8 = 0x05;
const FC_WRITE_SINGLE_REGISTER: u8 = 0x06;
const FC_WRITE_MULTIPLE_COILS: u8 = 0x0f;
const FC_WRITE_MULTIPLE_REGISTERS: u8 = 0x10;

const EX_ILLEGAL_FUNCTION: u8 = 0x01;
const EX_ILLEGAL_DATA_ADDRESS: u8 = 0x02;
const EX_ILLEGAL_DATA_VALUE: u8 = 0x03;

const TABLE_SIZE: usize = 65_536;
const MAX_MBAP_LENGTH: usize = 254;

#[derive(Debug, Clone)]
pub struct DeviceState {
    pub coils: Vec<bool>,
    pub discrete_inputs: Vec<bool>,
    pub holding_registers: Vec<u16>,
    pub input_registers: Vec<u16>,
}

impl Default for DeviceState {
    fn default() -> Self {
        let mut state = Self {
            coils: vec![false; TABLE_SIZE],
            discrete_inputs: vec![false; TABLE_SIZE],
            holding_registers: vec![0; TABLE_SIZE],
            input_registers: vec![0; TABLE_SIZE],
        };
        // 默认联调点位：温度 23.50 °C（原始字 2350, 0），压力 101.3 kPa（1013, 0）。
        state.holding_registers[0] = 2350;
        state.input_registers[0] = 1013;
        state.coils[0] = true;
        state.discrete_inputs[0] = true;
        state
    }
}

#[derive(Debug, Clone)]
struct SharedState {
    device: Arc<Mutex<DeviceState>>,
}

impl SharedState {
    fn new() -> Self {
        Self {
            device: Arc::new(Mutex::new(DeviceState::default())),
        }
    }

    fn lock(&self) -> MutexGuard<'_, DeviceState> {
        // 处理函数不会在持锁时 panic；即便别的任务污染了锁，仿真仍可继续服务。
        self.device
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// 监听连接直到 future 被取消或监听器发生不可恢复错误。
pub async fn serve(listener: TcpListener) -> Result<()> {
    let state = SharedState::new();
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, peer) = accepted?;
                debug!(peer = %peer, "simulated Modbus connection accepted");
                let state = state.clone();
                connections.spawn(async move {
                    if let Err(err) = serve_connection(stream, peer, state).await {
                        debug!(peer = %peer, error = %err, "simulated Modbus connection closed");
                    }
                });
            }
            joined = connections.join_next(), if !connections.is_empty() => {
                if let Some(Err(err)) = joined
                    && !err.is_cancelled()
                {
                    warn!(error = %err, "simulated Modbus connection task panicked");
                }
            }
        }
    }
}

async fn serve_connection(
    mut stream: TcpStream,
    peer: SocketAddr,
    state: SharedState,
) -> io::Result<()> {
    let mut header = [0u8; 7];
    loop {
        match stream.read_exact(&mut header).await {
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(err) => return Err(err),
        }
        let transaction_id = u16::from_be_bytes([header[0], header[1]]);
        let protocol_id = u16::from_be_bytes([header[2], header[3]]);
        let length = u16::from_be_bytes([header[4], header[5]]) as usize;
        let unit_id = header[6];
        if protocol_id != 0 || !(2..=MAX_MBAP_LENGTH).contains(&length) {
            debug!(peer = %peer, protocol_id, length, "invalid Modbus MBAP header; closing connection");
            return Ok(());
        }
        // length 包含 Unit ID（已在 header[6] 读取）+ PDU。
        let mut pdu = vec![0u8; length - 1];
        stream.read_exact(&mut pdu).await?;

        let response_pdu = handle_pdu(&pdu, &state);
        let mut response = Vec::with_capacity(7 + response_pdu.len());
        response.extend_from_slice(&transaction_id.to_be_bytes());
        response.extend_from_slice(&[0, 0]);
        response.extend_from_slice(&((response_pdu.len() + 1) as u16).to_be_bytes());
        response.push(unit_id);
        response.extend_from_slice(&response_pdu);
        stream.write_all(&response).await?;
    }
}

fn exception(function: u8, code: u8) -> Vec<u8> {
    vec![function | 0x80, code]
}

fn read_be_u16(bytes: &[u8], index: usize) -> u16 {
    u16::from_be_bytes([bytes[index], bytes[index + 1]])
}

fn checked_range(start: u16, quantity: u16) -> Option<std::ops::Range<usize>> {
    let start = usize::from(start);
    let end = start.checked_add(usize::from(quantity))?;
    (end <= TABLE_SIZE).then_some(start..end)
}

/// 处理单个 Modbus PDU 并返回响应 PDU（正常响应或异常响应）。
fn handle_pdu(pdu: &[u8], state: &SharedState) -> Vec<u8> {
    let Some(&function) = pdu.first() else {
        return exception(0, EX_ILLEGAL_DATA_VALUE);
    };
    match function {
        FC_READ_COILS | FC_READ_DISCRETE_INPUTS => {
            if pdu.len() != 5 {
                return exception(function, EX_ILLEGAL_DATA_VALUE);
            }
            let start = read_be_u16(pdu, 1);
            let quantity = read_be_u16(pdu, 3);
            if !(1..=2000).contains(&quantity) {
                return exception(function, EX_ILLEGAL_DATA_VALUE);
            }
            let Some(range) = checked_range(start, quantity) else {
                return exception(function, EX_ILLEGAL_DATA_ADDRESS);
            };
            let device = state.lock();
            let values = if function == FC_READ_COILS {
                &device.coils
            } else {
                &device.discrete_inputs
            };
            let byte_count = (usize::from(quantity)).div_ceil(8);
            let mut output = vec![0u8; 2 + byte_count];
            output[0] = function;
            output[1] = byte_count as u8;
            let payload = &mut output[2..];
            for (bit_index, address) in range.enumerate() {
                if values[address] {
                    payload[bit_index / 8] |= 1 << (bit_index % 8);
                }
            }
            output
        }
        FC_READ_HOLDING_REGISTERS | FC_READ_INPUT_REGISTERS => {
            if pdu.len() != 5 {
                return exception(function, EX_ILLEGAL_DATA_VALUE);
            }
            let start = read_be_u16(pdu, 1);
            let quantity = read_be_u16(pdu, 3);
            if !(1..=125).contains(&quantity) {
                return exception(function, EX_ILLEGAL_DATA_VALUE);
            }
            let Some(range) = checked_range(start, quantity) else {
                return exception(function, EX_ILLEGAL_DATA_ADDRESS);
            };
            let device = state.lock();
            let values = if function == FC_READ_HOLDING_REGISTERS {
                &device.holding_registers
            } else {
                &device.input_registers
            };
            let mut output = Vec::with_capacity(2 + usize::from(quantity) * 2);
            output.push(function);
            output.push((quantity * 2) as u8);
            for value in &values[range] {
                output.extend_from_slice(&value.to_be_bytes());
            }
            output
        }
        FC_WRITE_SINGLE_COIL => {
            if pdu.len() != 5 {
                return exception(function, EX_ILLEGAL_DATA_VALUE);
            }
            let address = read_be_u16(pdu, 1);
            let raw = read_be_u16(pdu, 3);
            let on = match raw {
                0xff00 => true,
                0x0000 => false,
                _ => return exception(function, EX_ILLEGAL_DATA_VALUE),
            };
            if address as usize >= TABLE_SIZE {
                return exception(function, EX_ILLEGAL_DATA_ADDRESS);
            }
            state.lock().coils[usize::from(address)] = on;
            pdu.to_vec()
        }
        FC_WRITE_SINGLE_REGISTER => {
            if pdu.len() != 5 {
                return exception(function, EX_ILLEGAL_DATA_VALUE);
            }
            let address = read_be_u16(pdu, 1);
            let value = read_be_u16(pdu, 3);
            if address as usize >= TABLE_SIZE {
                return exception(function, EX_ILLEGAL_DATA_ADDRESS);
            }
            state.lock().holding_registers[usize::from(address)] = value;
            pdu.to_vec()
        }
        FC_WRITE_MULTIPLE_COILS => {
            if pdu.len() < 6 {
                return exception(function, EX_ILLEGAL_DATA_VALUE);
            }
            let start = read_be_u16(pdu, 1);
            let quantity = read_be_u16(pdu, 3);
            if !(1..=1968).contains(&quantity) {
                return exception(function, EX_ILLEGAL_DATA_VALUE);
            }
            let expected_bytes = (usize::from(quantity)).div_ceil(8);
            if usize::from(pdu[5]) != expected_bytes || pdu.len() != 6 + expected_bytes {
                return exception(function, EX_ILLEGAL_DATA_VALUE);
            }
            let Some(range) = checked_range(start, quantity) else {
                return exception(function, EX_ILLEGAL_DATA_ADDRESS);
            };
            let mut device = state.lock();
            for (bit_index, address) in range.enumerate() {
                device.coils[address] = (pdu[6 + bit_index / 8] >> (bit_index % 8)) & 1 == 1;
            }
            let mut response = vec![function];
            response.extend_from_slice(&start.to_be_bytes());
            response.extend_from_slice(&quantity.to_be_bytes());
            response
        }
        FC_WRITE_MULTIPLE_REGISTERS => {
            if pdu.len() < 6 {
                return exception(function, EX_ILLEGAL_DATA_VALUE);
            }
            let start = read_be_u16(pdu, 1);
            let quantity = read_be_u16(pdu, 3);
            if !(1..=123).contains(&quantity) {
                return exception(function, EX_ILLEGAL_DATA_VALUE);
            }
            let expected_bytes = usize::from(quantity) * 2;
            if usize::from(pdu[5]) != expected_bytes || pdu.len() != 6 + expected_bytes {
                return exception(function, EX_ILLEGAL_DATA_VALUE);
            }
            let Some(range) = checked_range(start, quantity) else {
                return exception(function, EX_ILLEGAL_DATA_ADDRESS);
            };
            let mut device = state.lock();
            for (offset, address) in range.enumerate() {
                device.holding_registers[address] = read_be_u16(pdu, 6 + offset * 2);
            }
            let mut response = vec![function];
            response.extend_from_slice(&start.to_be_bytes());
            response.extend_from_slice(&quantity.to_be_bytes());
            response
        }
        _ => exception(function, EX_ILLEGAL_FUNCTION),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read_registers(state: &SharedState, function: u8, start: u16, quantity: u16) -> Vec<u8> {
        let mut pdu = vec![function];
        pdu.extend_from_slice(&start.to_be_bytes());
        pdu.extend_from_slice(&quantity.to_be_bytes());
        handle_pdu(&pdu, state)
    }

    #[test]
    fn reads_default_values_and_bit_tables() {
        let state = SharedState::new();
        let hold = read_registers(&state, FC_READ_HOLDING_REGISTERS, 0, 2);
        assert_eq!(hold, vec![3, 4, 0x09, 0x2e, 0, 0]);
        let input = read_registers(&state, FC_READ_INPUT_REGISTERS, 0, 2);
        assert_eq!(input, vec![4, 4, 0x03, 0xf5, 0, 0]);
        assert_eq!(
            read_registers(&state, FC_READ_COILS, 0, 1),
            vec![FC_READ_COILS, 1, 1]
        );
        assert_eq!(
            read_registers(&state, FC_READ_DISCRETE_INPUTS, 0, 1),
            vec![FC_READ_DISCRETE_INPUTS, 1, 1]
        );
    }

    #[test]
    fn single_and_multi_register_writes_round_trip() {
        let state = SharedState::new();
        let single = handle_pdu(&[6, 0, 0, 0x04, 0xd2], &state);
        assert_eq!(single, vec![6, 0, 0, 0x04, 0xd2]);
        assert_eq!(
            read_registers(&state, FC_READ_HOLDING_REGISTERS, 0, 1)[2..],
            [0x04, 0xd2]
        );
        let multiple = handle_pdu(&[0x10, 0, 0, 0, 2, 4, 0x12, 0x34, 0xab, 0xcd], &state);
        assert_eq!(multiple, vec![0x10, 0, 0, 0, 2]);
        assert_eq!(
            read_registers(&state, FC_READ_HOLDING_REGISTERS, 0, 2)[2..],
            [0x12, 0x34, 0xab, 0xcd]
        );
    }

    #[test]
    fn coils_write_and_multi_bit_order() {
        let state = SharedState::new();
        let off = handle_pdu(&[5, 0, 0, 0, 0], &state);
        assert_eq!(off, vec![5, 0, 0, 0, 0]);
        assert!(!state.lock().coils[4]);
        let multiple = handle_pdu(&[0x0f, 0, 4, 0, 10, 2, 0b01010101, 0b00000010], &state);
        assert_eq!(multiple, vec![0x0f, 0, 4, 0, 10]);
        let coils = state.lock().coils.clone();
        assert!(
            [
                true, false, true, false, true, false, true, false, false, true
            ]
            .iter()
            .enumerate()
            .all(|(i, expected)| coils[4 + i] == *expected)
        );
    }

    #[test]
    fn rejects_bad_lengths_quantities_ranges_and_functions() {
        let state = SharedState::new();
        assert_eq!(
            handle_pdu(&[3, 0, 0, 0, 0], &state),
            vec![0x83, EX_ILLEGAL_DATA_VALUE]
        );
        assert_eq!(
            handle_pdu(&[3, 0, 0, 0, 126], &state),
            vec![0x83, EX_ILLEGAL_DATA_VALUE]
        );
        assert_eq!(
            handle_pdu(&[3, 0xff, 0xff, 0, 2], &state),
            vec![0x83, EX_ILLEGAL_DATA_ADDRESS]
        );
        assert_eq!(
            handle_pdu(&[3, 0, 0], &state),
            vec![0x83, EX_ILLEGAL_DATA_VALUE]
        );
        assert_eq!(
            handle_pdu(&[5, 0, 0, 0x12, 0x34], &state),
            vec![0x85, EX_ILLEGAL_DATA_VALUE]
        );
        assert_eq!(
            handle_pdu(&[0x10, 0, 0, 0, 2, 2, 0, 1], &state),
            vec![0x90, EX_ILLEGAL_DATA_VALUE]
        );
        assert_eq!(
            handle_pdu(&[0x2b, 0, 0], &state),
            vec![0xab, EX_ILLEGAL_FUNCTION]
        );
        // 校验失败不得部分修改设备数据。
        assert_eq!(state.lock().holding_registers[0], 2350);
    }
}
