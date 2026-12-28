//! Modbus 协议相关的数据类型定义与校验逻辑。

use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};

/// Modbus 数据类型。
/// 标识寄存器/线圈的四种标准类型（对应 Modbus 四种地址空间）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModbusDataType {
    /// 线圈（读/写，1 bit）
    Coil,
    /// 离散输入（只读，1 bit）
    DiscreteInput,
    /// 保持寄存器（读/写，16 bit）
    HoldingRegister,
    /// 输入寄存器（只读，16 bit）
    InputRegister,
}

/// Modbus 读取类型。
/// 功能上等同于 [`ModbusDataType`]，但专门用于表示“读”操作的目标类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModbusReadKind {
    Coil,
    DiscreteInput,
    HoldingRegister,
    InputRegister,
}

impl ModbusReadKind {
    /// 转换为对外输出的数据类型。
    pub fn data_type(self) -> ModbusDataType {
        match self {
            Self::Coil => ModbusDataType::Coil,
            Self::DiscreteInput => ModbusDataType::DiscreteInput,
            Self::HoldingRegister => ModbusDataType::HoldingRegister,
            Self::InputRegister => ModbusDataType::InputRegister,
        }
    }

    /// 该类型是否允许主站写入。离散输入和输入寄存器是只读地址空间。
    pub fn is_writable(self) -> bool {
        matches!(self, Self::Coil | Self::HoldingRegister)
    }

    /// 单次读取的最大数量（Modbus 协议限制）。
    pub fn max_quantity(self) -> u16 {
        match self {
            Self::Coil | Self::DiscreteInput => 2000,
            Self::HoldingRegister | Self::InputRegister => 125,
        }
    }

    /// 单次写入的最大数量（Modbus 协议限制）。
    pub fn max_write_quantity(self) -> u16 {
        match self {
            Self::Coil => 1968,
            Self::HoldingRegister => 123,
            Self::DiscreteInput | Self::InputRegister => 0,
        }
    }
}

/// Modbus 写入类型。
/// 只包含可写的两种类型：线圈和保持寄存器。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModbusWriteKind {
    Coil,
    HoldingRegister,
}

/// 一次 Modbus 读取的值封装。
///
/// 根据 `data_type` 的不同，实际数据存放在不同字段中：
/// - `Coil` / `DiscreteInput` → `coils` 存布尔值列表，`registers` 为空
/// - `HoldingRegister` / `InputRegister` → `registers` 存 u16 值列表，`coils` 为空
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModbusValue {
    /// 起始寄存器/线圈地址
    pub register: u16,
    /// 数据类型
    pub data_type: ModbusDataType,
    /// 线圈/离散输入的读取结果
    pub coils: Vec<bool>,
    /// 寄存器的读取结果
    pub registers: Vec<u16>,
}

/// Modbus 寄存器映射配置。
/// 描述了“要读取哪个从站的哪个地址、读多少、属于哪个点位名、上报到哪个 MQTT topic”。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModbusRegisterMapping {
    /// 点位名称（业务标识，全局唯一）
    pub name: String,
    /// 从站地址（Modbus Slave / Unit ID）
    pub slave: u8,
    /// 起始地址
    pub address: u16,
    /// 读取长度（线圈个数或寄存器个数）
    pub len: u16,
    /// 读取类型（决定使用哪个功能码）
    pub data_type: ModbusReadKind,
    /// 上报时使用的 MQTT topic
    pub topic: String,
}

impl ModbusRegisterMapping {
    /// 校验单个点位配置，避免轮询时才发现越界或超限。
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.name.trim().is_empty(),
            "mapping name must not be empty"
        );
        ensure!(
            !self.topic.trim().is_empty(),
            "mapping '{}' has an empty MQTT topic",
            self.name
        );
        ensure!(
            !self.topic.contains('+') && !self.topic.contains('#') && !self.topic.contains('\0'),
            "mapping '{}' has an invalid publish topic '{}'",
            self.name,
            self.topic
        );
        ensure!(
            self.len > 0,
            "mapping '{}' must read at least one value",
            self.name
        );
        ensure!(
            self.len <= self.data_type.max_quantity(),
            "mapping '{}' length {} exceeds the Modbus limit {} for {:?}",
            self.name,
            self.len,
            self.data_type.max_quantity(),
            self.data_type
        );
        ensure!(
            u32::from(self.address) + u32::from(self.len) <= 65_536,
            "mapping '{}' range [{}..{}) exceeds the 16-bit Modbus address space",
            self.name,
            self.address,
            u32::from(self.address) + u32::from(self.len)
        );
        ensure!(
            self.slave != 0 && self.slave <= 247,
            "mapping '{}' has invalid slave id {} (expected 1..=247)",
            self.name,
            self.slave
        );
        Ok(())
    }

    /// 该点位是否可写。
    pub fn is_writable(&self) -> bool {
        self.data_type.is_writable()
    }

    /// 校验一组点位配置：各自合法、名称唯一、MQTT 上报 topic 不重复。
    pub fn validate_all(mappings: &[ModbusRegisterMapping]) -> Result<()> {
        ensure!(
            !mappings.is_empty(),
            "at least one Modbus mapping is required"
        );
        for (index, mapping) in mappings.iter().enumerate() {
            mapping.validate()?;
            if mappings[..index]
                .iter()
                .any(|other| other.name == mapping.name)
            {
                bail!("duplicate mapping name '{}'", mapping.name);
            }
            if mappings[..index]
                .iter()
                .any(|other| other.topic == mapping.topic)
            {
                bail!("duplicate MQTT publish topic '{}'", mapping.topic);
            }
        }
        Ok(())
    }
}

/// Modbus 写入请求（从 MQTT 或 WebSocket 下发）。
///
/// 只允许写入配置中可写的点位，并且 `slave`、`address` 必须与该点位一致；
/// 保持寄存器使用 `registers`，线圈使用 `coils`。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModbusWriteRequest {
    /// 点位名称
    pub mapping_name: String,
    /// 目标从站（必须与点位配置一致）
    pub slave: u8,
    /// 起始地址（必须与点位配置一致）
    pub address: u16,
    /// 要写入的保持寄存器值列表
    #[serde(default)]
    pub registers: Vec<u16>,
    /// 要写入的线圈值列表
    #[serde(default)]
    pub coils: Vec<bool>,
    /// 可选的请求标识，用于把写入结果和界面操作关联起来
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

impl ModbusWriteRequest {
    /// 按点位配置校验写入请求，拒绝只读点位、地址漂移和长度不匹配。
    pub fn validate_against(&self, mapping: &ModbusRegisterMapping) -> Result<()> {
        ensure!(
            mapping.is_writable(),
            "mapping '{}' ({:?}) is read-only",
            mapping.name,
            mapping.data_type
        );
        ensure!(
            self.slave == mapping.slave,
            "slave {} does not match mapping '{}' (configured slave {})",
            self.slave,
            mapping.name,
            mapping.slave
        );
        ensure!(
            self.address == mapping.address,
            "address {} does not match mapping '{}' (configured address {})",
            self.address,
            mapping.name,
            mapping.address
        );
        ensure!(
            mapping.len <= mapping.data_type.max_write_quantity(),
            "mapping '{}' length {} exceeds the Modbus write limit",
            mapping.name,
            mapping.len
        );
        match mapping.data_type {
            ModbusReadKind::HoldingRegister => {
                ensure!(
                    self.coils.is_empty(),
                    "mapping '{}' is a holding register; coils must be empty",
                    mapping.name
                );
                ensure!(
                    self.registers.len() == usize::from(mapping.len),
                    "mapping '{}' expects {} register value(s), got {}",
                    mapping.name,
                    mapping.len,
                    self.registers.len()
                );
            }
            ModbusReadKind::Coil => {
                ensure!(
                    self.registers.is_empty(),
                    "mapping '{}' is a coil; registers must be empty",
                    mapping.name
                );
                ensure!(
                    self.coils.len() == usize::from(mapping.len),
                    "mapping '{}' expects {} coil value(s), got {}",
                    mapping.name,
                    mapping.len,
                    self.coils.len()
                );
            }
            ModbusReadKind::DiscreteInput | ModbusReadKind::InputRegister => unreachable!(),
        }
        Ok(())
    }
}

/// 通用 Modbus 写请求（保留给后续扩展使用，桥接层当前使用 [`ModbusWriteRequest`]）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModbusRequest {
    /// 目标从站地址
    pub slave: u8,
    /// 写入类型（线圈或保持寄存器）
    pub kind: ModbusWriteKind,
    /// 起始地址
    pub address: u16,
    /// 要写入的值
    pub value: ModbusValue,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mapping(name: &str, data_type: ModbusReadKind, len: u16) -> ModbusRegisterMapping {
        ModbusRegisterMapping {
            name: name.into(),
            slave: 1,
            address: 0,
            len,
            data_type,
            topic: format!("factory/{name}"),
        }
    }

    fn request(mapping_name: &str) -> ModbusWriteRequest {
        ModbusWriteRequest {
            mapping_name: mapping_name.into(),
            slave: 1,
            address: 0,
            registers: vec![1, 2],
            coils: vec![],
            request_id: None,
        }
    }

    #[test]
    fn mapping_validation_rejects_bad_ranges_and_quantities() {
        let mut m = mapping("temperature", ModbusReadKind::HoldingRegister, 2);
        assert!(m.validate().is_ok());

        m.len = 0;
        assert!(m.validate().is_err());

        m.len = 126;
        assert!(m.validate().is_err());

        m.len = 2000;
        m.data_type = ModbusReadKind::Coil;
        assert!(m.validate().is_ok());
        m.len = 2001;
        assert!(m.validate().is_err());

        let mut m = mapping("last", ModbusReadKind::HoldingRegister, 2);
        m.address = 65_535;
        assert!(m.validate().is_err());
        m.address = 65_534;
        assert!(m.validate().is_ok());

        let mut m = mapping("slave", ModbusReadKind::Coil, 1);
        m.slave = 0;
        assert!(m.validate().is_err());
        m.slave = 248;
        assert!(m.validate().is_err());
        m.slave = 247;
        assert!(m.validate().is_ok());
    }

    #[test]
    fn mapping_validation_rejects_duplicates_and_bad_topics() {
        let a = mapping("a", ModbusReadKind::Coil, 1);
        let b = mapping("a", ModbusReadKind::InputRegister, 1);
        assert!(ModbusRegisterMapping::validate_all(&[a.clone(), b]).is_err());

        let mut bad_topic = a.clone();
        bad_topic.topic = "factory/#".into();
        assert!(bad_topic.validate().is_err());

        let mut same_topic = mapping("b", ModbusReadKind::InputRegister, 1);
        same_topic.topic = a.topic.clone();
        assert!(ModbusRegisterMapping::validate_all(&[a, same_topic]).is_err());
    }

    #[test]
    fn write_request_is_checked_against_mapping() {
        let holding = mapping("temperature", ModbusReadKind::HoldingRegister, 2);
        assert!(request("temperature").validate_against(&holding).is_ok());

        let mut wrong_len = request("temperature");
        wrong_len.registers.pop();
        assert!(wrong_len.validate_against(&holding).is_err());

        let mut wrong_kind = request("temperature");
        wrong_kind.registers.clear();
        wrong_kind.coils = vec![true, false];
        assert!(wrong_kind.validate_against(&holding).is_err());

        let mut wrong_address = request("temperature");
        wrong_address.address = 1;
        assert!(wrong_address.validate_against(&holding).is_err());

        let mut wrong_slave = request("temperature");
        wrong_slave.slave = 2;
        assert!(wrong_slave.validate_against(&holding).is_err());

        let coil = mapping("pump", ModbusReadKind::Coil, 1);
        let mut coil_req = request("pump");
        coil_req.registers.clear();
        coil_req.coils = vec![true];
        assert!(coil_req.validate_against(&coil).is_ok());
    }

    #[test]
    fn write_request_rejects_read_only_mappings() {
        let discrete = mapping("door", ModbusReadKind::DiscreteInput, 1);
        let mut req = request("door");
        req.registers.clear();
        req.coils = vec![true];
        let err = req.validate_against(&discrete).unwrap_err().to_string();
        assert!(err.contains("read-only"), "{err}");

        let input = mapping("pressure", ModbusReadKind::InputRegister, 2);
        let err = request("pressure")
            .validate_against(&input)
            .unwrap_err()
            .to_string();
        assert!(err.contains("read-only"), "{err}");
    }
}
