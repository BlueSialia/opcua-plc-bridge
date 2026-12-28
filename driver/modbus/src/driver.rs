//! Modbus/TCP driver: connects to a Modbus server, performs read cycles, handles writes,
//! updates the TagRegistry and emits health events.

use ::time::format_description::well_known::Rfc3339;
use ::time::{OffsetDateTime, UtcOffset};
use byteorder::{BigEndian, ReadBytesExt};
use core_model::{TagDataType, TagQuality, TagRegistry, TagValue, WordOrder};
use std::collections::HashMap;
use std::io::Cursor;

use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, mpsc};
use tokio::time;
use tokio_modbus::prelude::*;
use tracing::{debug, error, instrument, warn};

use crate::config::ModbusConfig;
use crate::errors::DriverError;
use crate::mapping::{ModbusFunction, ModbusMapping};
use crate::write_request::WriteRequest;

/// Re-export client Context type for internal use.
pub type ClientContext = tokio_modbus::client::Context;

use tokio_modbus::slave::Slave;

use driver_common::{DriverFuture, DynDriverError, ProtocolDriver};

/// Outcome of a single Modbus I/O request, preserving the structured exception.
#[derive(Debug)]
enum IoOutcome<T> {
    Ok(T),
    Exception(tokio_modbus::ExceptionCode),
    Transport(String),
    Timeout,
}

impl<T> IoOutcome<T> {
    fn into_unit(self) -> IoOutcome<()> {
        match self {
            IoOutcome::Ok(_) => IoOutcome::Ok(()),
            IoOutcome::Exception(e) => IoOutcome::Exception(e),
            IoOutcome::Transport(s) => IoOutcome::Transport(s),
            IoOutcome::Timeout => IoOutcome::Timeout,
        }
    }
}

/// Failed Modbus read request, preserving exception classification.
#[derive(Debug)]
enum ReadFailure {
    Exception(tokio_modbus::ExceptionCode),
    Transport(String),
    Timeout,
}

impl ReadFailure {
    fn is_config_exception(&self) -> bool {
        matches!(self, ReadFailure::Exception(code) if is_config_exception(*code))
    }

    fn message(&self) -> String {
        match self {
            ReadFailure::Exception(code) => format!("{code:?}"),
            ReadFailure::Transport(msg) => msg.clone(),
            ReadFailure::Timeout => "Timeout".to_string(),
        }
    }
}

/// Device exceptions that indicate a configuration/addressing problem rather
/// than a communication failure.
fn is_config_exception(code: tokio_modbus::ExceptionCode) -> bool {
    matches!(
        code,
        tokio_modbus::ExceptionCode::IllegalFunction
            | tokio_modbus::ExceptionCode::IllegalDataAddress
            | tokio_modbus::ExceptionCode::IllegalDataValue
    )
}

/// Payload returned by a Modbus read chunk.
enum ReadPayload {
    Registers(Vec<u8>),
    Coils(Vec<bool>),
}

/// Modbus driver holding connection state and interacting with the TagRegistry.
pub struct ModbusDriver {
    config: ModbusConfig,
    registry: Arc<TagRegistry>,
    write_tx: mpsc::Sender<WriteRequest>,
    write_rx: Arc<Mutex<mpsc::Receiver<WriteRequest>>>,
    /// Persistent Modbus client context.
    client: Arc<Mutex<Option<ClientContext>>>,
    /// Optional health sender (JSON).
    health_tx: Arc<Mutex<Option<mpsc::Sender<serde_json::Value>>>>,
}

impl ModbusDriver {
    /// Create a new driver instance.
    pub fn new(config: ModbusConfig, registry: Arc<TagRegistry>) -> Self {
        let (tx, rx) = mpsc::channel(256);
        Self {
            config,
            registry,
            write_tx: tx,
            write_rx: Arc::new(Mutex::new(rx)),
            client: Arc::new(Mutex::new(None)),
            health_tx: Arc::new(Mutex::new(None)),
        }
    }

    /// Validate the current driver configuration (mappings).
    ///
    /// Checks implemented:
    /// - zero-length reads (quantity == 0)
    /// - bit_offset bounds (0..16)
    /// - data_type vs quantity compatibility (e.g. Float/Int32/UInt32 need >=2, Double needs >=4)
    /// - writable flag must not be set for read-only functions (InputRegisters, DiscreteInputs)
    /// - word_order usages that require multi-word quantities (WordOrder::CDAB, WordOrder::DCBA)
    /// - overlapping address ranges per Modbus function
    pub async fn set_health_sender(&self, tx: mpsc::Sender<serde_json::Value>) {
        let mut guard = self.health_tx.lock().await;
        *guard = Some(tx);
    }

    /// Send a small JSON health event if a health sender is configured.
    ///
    /// The emitted JSON normalizes `detail` as an object:
    /// {
    ///   "plc": "<name>",
    ///   "status": "<ok|error>",
    ///   "detail": { "message": "<text>", "data": <value|null> }
    /// }
    /// Use non-blocking `try_send` so health emission does not backpressure driver tasks.
    async fn send_health_event(&self, status: &str, detail: Option<String>) {
        let guard = self.health_tx.lock().await;
        if let Some(tx) = &*guard {
            // Build normalized detail object
            let mut detail_map = serde_json::Map::new();
            match detail {
                Some(d) => {
                    // If a textual detail was provided, place it in `message`.
                    detail_map.insert("message".to_string(), serde_json::Value::String(d));
                    // No structured data available in this call-site, set data to null.
                    detail_map.insert("data".to_string(), serde_json::Value::Null);
                }
                None => {
                    // Use status as message when no extra detail was provided.
                    detail_map.insert(
                        "message".to_string(),
                        serde_json::Value::String(status.to_string()),
                    );
                    detail_map.insert("data".to_string(), serde_json::Value::Null);
                }
            }

            let obj = serde_json::Value::Object(serde_json::Map::from_iter([
                (
                    "plc".to_string(),
                    serde_json::Value::String(self.config.name.clone()),
                ),
                (
                    "status".to_string(),
                    serde_json::Value::String(status.to_string()),
                ),
                ("detail".to_string(), serde_json::Value::Object(detail_map)),
            ]));

            // Use non-blocking send so health emission doesn't backpressure drivers.
            if let Err(e) = tx.try_send(obj) {
                match e {
                    tokio::sync::mpsc::error::TrySendError::Full(_) => {
                        warn!(driver = %self.config.name, "Health channel full; event dropped");
                    }
                    tokio::sync::mpsc::error::TrySendError::Closed(_) => {
                        debug!(driver = %self.config.name, "Health channel closed; event dropped");
                    }
                }
            }
        }
    }

    /// Obtain a sender to queue write requests.
    pub fn write_sender(&self) -> mpsc::Sender<WriteRequest> {
        self.write_tx.clone()
    }

    /// Establish one connection attempt. Reconnect backoff is owned by `RuntimeDriver`.
    async fn connect_with_backoff(&self) -> Result<ClientContext, DriverError> {
        let mut ctx = time::timeout(
            Duration::from_millis(self.config.io_timeout_ms),
            tokio_modbus::client::tcp::connect(self.config.endpoint),
        )
        .await
        .map_err(|_| DriverError::Timeout)?
        .map_err(DriverError::Io)?;
        ctx.set_slave(Slave(self.config.unit_id));
        debug!(endpoint = %self.config.endpoint, unit = self.config.unit_id, "Connected to Modbus TCP");
        Ok(ctx)
    }

    async fn acquire_client(&self) -> Result<ClientContext, DriverError> {
        let existing = { self.client.lock().await.take() };
        if let Some(ctx) = existing {
            return Ok(ctx);
        }
        self.connect_with_backoff().await
    }

    async fn restore_client(&self, ctx: ClientContext) {
        *self.client.lock().await = Some(ctx);
    }

    async fn drop_client(&self) {
        *self.client.lock().await = None;
    }

    fn write_abandoned(req: &WriteRequest) -> bool {
        req.deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
            || req.reply.as_ref().is_some_and(|reply| reply.is_closed())
    }

    async fn read_holding_word_io(
        ctx: &mut ClientContext,
        address: u16,
        io_timeout: Duration,
    ) -> IoOutcome<u16> {
        match time::timeout(io_timeout, ctx.read_holding_registers(address, 1)).await {
            Ok(Ok(Ok(regs))) if !regs.is_empty() => IoOutcome::Ok(regs[0]),
            Ok(Ok(Ok(_))) => IoOutcome::Transport("empty register response".into()),
            Ok(Ok(Err(e))) => IoOutcome::Exception(e),
            Ok(Err(transport)) => IoOutcome::Transport(format!("Transport: {transport}")),
            Err(_) => IoOutcome::Timeout,
        }
    }

    async fn write_registers_io(
        ctx: &mut ClientContext,
        address: u16,
        words: &[u16],
        io_timeout: Duration,
    ) -> IoOutcome<()> {
        match time::timeout(io_timeout, ctx.write_multiple_registers(address, words)).await {
            Ok(Ok(Ok(()))) => IoOutcome::Ok(()),
            Ok(Ok(Err(e))) => IoOutcome::Exception(e),
            Ok(Err(transport)) => IoOutcome::Transport(format!("Transport: {transport}")),
            Err(_) => IoOutcome::Timeout,
        }
    }

    async fn write_coil_io(
        ctx: &mut ClientContext,
        address: u16,
        value: bool,
        io_timeout: Duration,
    ) -> IoOutcome<()> {
        match time::timeout(io_timeout, ctx.write_single_coil(address, value)).await {
            Ok(Ok(Ok(()))) => IoOutcome::Ok(()),
            Ok(Ok(Err(e))) => IoOutcome::Exception(e),
            Ok(Err(transport)) => IoOutcome::Transport(format!("Transport: {transport}")),
            Err(_) => IoOutcome::Timeout,
        }
    }

    async fn connect_for_write(
        &self,
        mapping: &ModbusMapping,
        req: &mut WriteRequest,
    ) -> Result<ClientContext, DriverError> {
        match self.acquire_client().await {
            Ok(ctx) => Ok(ctx),
            Err(e) => {
                error!(error = ?e, "Failed to reconnect for write");
                let _ = self
                    .registry
                    .set_tag_quality(mapping.tag_id.as_ref(), TagQuality::CommLost);
                if let Some(reply) = req.take_reply() {
                    let _ = reply.send(Err(format!("Reconnect failed: {e}")));
                }
                Err(e)
            }
        }
    }

    async fn complete_write(
        &self,
        mapping: &ModbusMapping,
        req: &mut WriteRequest,
        ctx: ClientContext,
        outcome: IoOutcome<()>,
    ) -> Result<(), DriverError> {
        match self.finish_write_outcome(mapping, req, outcome).await {
            Some(err) => Err(err),
            None => {
                self.restore_client(ctx).await;
                Ok(())
            }
        }
    }

    /// Apply write success/error handling and return a cycle-fatal error if the
    /// connection should be dropped and the poll cycle aborted.
    async fn finish_write_outcome(
        &self,
        mapping: &ModbusMapping,
        req: &mut WriteRequest,
        outcome: IoOutcome<()>,
    ) -> Option<DriverError> {
        match outcome {
            IoOutcome::Ok(()) => {
                let source_ts = OffsetDateTime::now_utc();
                let _ = self.registry.update_tag_value(
                    mapping.tag_id.as_ref(),
                    req.value.clone(),
                    TagQuality::Good,
                    source_ts,
                );
                if let Some(reply) = req.take_reply() {
                    let _ = reply.send(Ok(()));
                }
                None
            }
            IoOutcome::Exception(e) => {
                let emsg = format!("{e:?}");
                if is_config_exception(e) {
                    warn!(tag = %mapping.tag_id, exception = ?e, "Modbus write rejected by device");
                    let _ = self
                        .registry
                        .set_tag_quality(mapping.tag_id.as_ref(), TagQuality::ConfigError);
                    if let Some(reply) = req.take_reply() {
                        let _ = reply.send(Err(format!("Modbus exception: {emsg}")));
                    }
                    None
                } else {
                    error!(tag = %mapping.tag_id, exception = ?e, "Modbus write failed");
                    let _ = self
                        .registry
                        .set_tag_quality(mapping.tag_id.as_ref(), TagQuality::CommLost);
                    if let Some(reply) = req.take_reply() {
                        let _ = reply.send(Err(format!("Modbus error: {emsg}")));
                    }
                    let _ = self
                        .send_health_event("write_error", Some(emsg.clone()))
                        .await;
                    self.drop_client().await;
                    Some(DriverError::Modbus(emsg))
                }
            }
            IoOutcome::Transport(msg) => {
                error!(tag = %mapping.tag_id, error = %msg, "Modbus transport error on write");
                let _ = self
                    .registry
                    .set_tag_quality(mapping.tag_id.as_ref(), TagQuality::CommLost);
                if let Some(reply) = req.take_reply() {
                    let _ = reply.send(Err(msg.clone()));
                }
                self.drop_client().await;
                Some(DriverError::Modbus(msg))
            }
            IoOutcome::Timeout => {
                warn!(tag = %mapping.tag_id, "Modbus write timed out");
                let _ = self
                    .registry
                    .set_tag_quality(mapping.tag_id.as_ref(), TagQuality::CommLost);
                if let Some(reply) = req.take_reply() {
                    let _ = reply.send(Err("Timeout".to_string()));
                }
                self.drop_client().await;
                Some(DriverError::Timeout)
            }
        }
    }

    async fn read_single_raw(
        func: &ModbusFunction,
        ctx: &mut ClientContext,
        address: u16,
        quantity: u16,
        io_timeout: Duration,
    ) -> Result<ReadPayload, ReadFailure> {
        match func {
            ModbusFunction::HoldingRegisters => {
                match time::timeout(io_timeout, ctx.read_holding_registers(address, quantity)).await
                {
                    Ok(Ok(Ok(regs))) => Ok(ReadPayload::Registers(Self::registers_to_bytes(&regs))),
                    Ok(Ok(Err(e))) => Err(ReadFailure::Exception(e)),
                    Ok(Err(transport)) => {
                        Err(ReadFailure::Transport(format!("Transport: {transport}")))
                    }
                    Err(_) => Err(ReadFailure::Timeout),
                }
            }
            ModbusFunction::InputRegisters => {
                match time::timeout(io_timeout, ctx.read_input_registers(address, quantity)).await {
                    Ok(Ok(Ok(regs))) => Ok(ReadPayload::Registers(Self::registers_to_bytes(&regs))),
                    Ok(Ok(Err(e))) => Err(ReadFailure::Exception(e)),
                    Ok(Err(transport)) => {
                        Err(ReadFailure::Transport(format!("Transport: {transport}")))
                    }
                    Err(_) => Err(ReadFailure::Timeout),
                }
            }
            ModbusFunction::Coils => {
                match time::timeout(io_timeout, ctx.read_coils(address, quantity)).await {
                    Ok(Ok(Ok(bits))) => Ok(ReadPayload::Coils(bits)),
                    Ok(Ok(Err(e))) => Err(ReadFailure::Exception(e)),
                    Ok(Err(transport)) => {
                        Err(ReadFailure::Transport(format!("Transport: {transport}")))
                    }
                    Err(_) => Err(ReadFailure::Timeout),
                }
            }
            ModbusFunction::DiscreteInputs => {
                match time::timeout(io_timeout, ctx.read_discrete_inputs(address, quantity)).await {
                    Ok(Ok(Ok(bits))) => Ok(ReadPayload::Coils(bits)),
                    Ok(Ok(Err(e))) => Err(ReadFailure::Exception(e)),
                    Ok(Err(transport)) => {
                        Err(ReadFailure::Transport(format!("Transport: {transport}")))
                    }
                    Err(_) => Err(ReadFailure::Timeout),
                }
            }
        }
    }

    fn apply_mapping_payload(
        &self,
        mapping: &ModbusMapping,
        payload: &ReadPayload,
        base_start: u16,
    ) {
        match payload {
            ReadPayload::Coils(bits) => {
                let Some(bit_index) = mapping.address.checked_sub(base_start) else {
                    warn!(tag = %mapping.tag_id, "Mapping address precedes coil read chunk");
                    let _ = self
                        .registry
                        .set_tag_quality(mapping.tag_id.as_ref(), TagQuality::ConfigError);
                    return;
                };
                let Some(&bit) = bits.get(usize::from(bit_index)) else {
                    warn!(tag = %mapping.tag_id, "Short coil payload for mapping");
                    let _ = self
                        .registry
                        .set_tag_quality(mapping.tag_id.as_ref(), TagQuality::ConfigError);
                    return;
                };
                if self
                    .registry
                    .get_definition(mapping.tag_id.as_ref())
                    .is_err()
                {
                    warn!(tag = %mapping.tag_id, "Tag definition not found in registry; skipping decode");
                    return;
                }
                let source_ts = OffsetDateTime::now_utc();
                let _ = self.registry.update_tag_value(
                    mapping.tag_id.as_ref(),
                    TagValue::Bool(bit),
                    TagQuality::Good,
                    source_ts,
                );
            }
            ReadPayload::Registers(raw_bytes) => {
                let Some(offset_words) = mapping.address.checked_sub(base_start) else {
                    warn!(tag = %mapping.tag_id, "Mapping address precedes register read chunk");
                    let _ = self
                        .registry
                        .set_tag_quality(mapping.tag_id.as_ref(), TagQuality::ConfigError);
                    return;
                };
                let off_bytes = usize::from(offset_words) * 2;
                let len_bytes = mapping.quantity as usize * 2;
                if off_bytes + len_bytes > raw_bytes.len() {
                    warn!(
                        tag = %mapping.tag_id,
                        "Short payload for mapping in chunk; expected {} bytes, have {}",
                        len_bytes,
                        raw_bytes.len().saturating_sub(off_bytes)
                    );
                    let _ = self
                        .registry
                        .set_tag_quality(mapping.tag_id.as_ref(), TagQuality::ConfigError);
                    return;
                }
                let slice = raw_bytes[off_bytes..off_bytes + len_bytes].to_vec();
                let ordered = driver_common::apply_byte_order(slice, &mapping.byte_order);
                if self
                    .registry
                    .get_definition(mapping.tag_id.as_ref())
                    .is_err()
                {
                    warn!(tag = %mapping.tag_id, "Tag definition not found in registry; skipping decode");
                    return;
                }
                match ModbusDriver::decode_bytes_to_tagvalue(
                    &mapping.data_type,
                    &ordered,
                    &mapping.function,
                    mapping.bit_offset,
                ) {
                    Ok(tv) => {
                        let source_ts = OffsetDateTime::now_utc();
                        let _ = self.registry.update_tag_value(
                            mapping.tag_id.as_ref(),
                            tv,
                            TagQuality::Good,
                            source_ts,
                        );
                    }
                    Err(e) => {
                        warn!(tag = %mapping.tag_id, error = %e, "Failed to decode registers");
                        let _ = self
                            .registry
                            .set_tag_quality(mapping.tag_id.as_ref(), TagQuality::ConfigError);
                    }
                }
            }
        }
    }

    /// Decode registers (Vec<u16>) into raw bytes (big-endian per Modbus spec).
    fn registers_to_bytes(registers: &[u16]) -> Vec<u8> {
        let mut b = Vec::with_capacity(registers.len() * 2);
        for r in registers {
            b.push((r >> 8) as u8);
            b.push((r & 0xFF) as u8);
        }
        b
    }

    /// Decode raw bytes into a TagValue using the declared `TagDataType` for the mapping.
    ///
    /// This removes reliance on the runtime-stored value variant and uses the explicit
    /// mapping-declared data type to perform decoding deterministically.
    fn decode_bytes_to_tagvalue(
        data_type: &TagDataType,
        bytes: &[u8],
        _function: &ModbusFunction,
        bit_offset: u8,
    ) -> Result<TagValue, DriverError> {
        // Use big endian reads for words
        let mut cur = Cursor::new(bytes);
        match data_type {
            TagDataType::Bool => {
                // Bool: extract first word and then bit_offset
                let w = cur.read_u16::<BigEndian>().unwrap_or(0);
                let b = ((w >> bit_offset) & 0x1) != 0;
                Ok(TagValue::Bool(b))
            }
            TagDataType::UInt16 => {
                let v = cur.read_u16::<BigEndian>().unwrap_or(0);
                Ok(TagValue::UInt16(v))
            }
            TagDataType::Int16 => {
                let v = cur.read_i16::<BigEndian>().unwrap_or(0);
                Ok(TagValue::Int16(v))
            }
            TagDataType::UInt32 => {
                let hi = cur.read_u16::<BigEndian>().unwrap_or(0) as u32;
                let lo = cur.read_u16::<BigEndian>().unwrap_or(0) as u32;
                Ok(TagValue::UInt32((hi << 16) | lo))
            }
            TagDataType::Int32 => {
                let hi = cur.read_u16::<BigEndian>().unwrap_or(0) as u32;
                let lo = cur.read_u16::<BigEndian>().unwrap_or(0) as u32;
                Ok(TagValue::Int32(((hi << 16) | lo) as i32))
            }
            TagDataType::Float => {
                let hi = cur.read_u16::<BigEndian>().unwrap_or(0) as u32;
                let lo = cur.read_u16::<BigEndian>().unwrap_or(0) as u32;
                let bits = (hi << 16) | lo;
                Ok(TagValue::Float(f32::from_bits(bits)))
            }
            TagDataType::Double => {
                let w0 = cur.read_u16::<BigEndian>().unwrap_or(0) as u64;
                let w1 = cur.read_u16::<BigEndian>().unwrap_or(0) as u64;
                let w2 = cur.read_u16::<BigEndian>().unwrap_or(0) as u64;
                let w3 = cur.read_u16::<BigEndian>().unwrap_or(0) as u64;
                let bits = (w0 << 48) | (w1 << 32) | (w2 << 16) | w3;
                Ok(TagValue::Double(f64::from_bits(bits)))
            }
            TagDataType::Int64 => {
                // 8 bytes -> i64 big-endian
                let w0 = cur.read_u16::<BigEndian>().unwrap_or(0) as u64;
                let w1 = cur.read_u16::<BigEndian>().unwrap_or(0) as u64;
                let w2 = cur.read_u16::<BigEndian>().unwrap_or(0) as u64;
                let w3 = cur.read_u16::<BigEndian>().unwrap_or(0) as u64;
                let bits = (w0 << 48) | (w1 << 32) | (w2 << 16) | w3;
                Ok(TagValue::Int64(bits as i64))
            }
            TagDataType::UInt64 => {
                let w0 = cur.read_u16::<BigEndian>().unwrap_or(0) as u64;
                let w1 = cur.read_u16::<BigEndian>().unwrap_or(0) as u64;
                let w2 = cur.read_u16::<BigEndian>().unwrap_or(0) as u64;
                let w3 = cur.read_u16::<BigEndian>().unwrap_or(0) as u64;
                let bits = (w0 << 48) | (w1 << 32) | (w2 << 16) | w3;
                Ok(TagValue::UInt64(bits))
            }
            TagDataType::DateTime => {
                // 8-byte milliseconds since UNIX epoch; otherwise fallback to RFC3339 UTF-8.
                if bytes.len() >= 8 {
                    let mut rdr = Cursor::new(&bytes[0..8]);
                    let ms = ReadBytesExt::read_i64::<BigEndian>(&mut rdr).unwrap_or(0);
                    let dt = OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000)
                        .unwrap_or(OffsetDateTime::UNIX_EPOCH);
                    Ok(TagValue::DateTime(dt))
                } else {
                    let s = std::str::from_utf8(bytes).map_err(|_| {
                        DriverError::other("Not enough data for DateTime and not valid UTF-8")
                    })?;
                    let parsed = OffsetDateTime::parse(s, &Rfc3339)
                        .map_err(|_| DriverError::other("Invalid DateTime format"))?;
                    Ok(TagValue::DateTime(parsed.to_offset(UtcOffset::UTC)))
                }
            }
            TagDataType::ByteString => Ok(TagValue::ByteString(bytes.to_vec())),
            TagDataType::String => {
                // Interpret bytes as UTF-8 string trimmed of trailing zeros
                let s = match std::str::from_utf8(bytes) {
                    Ok(st) => st.trim_end_matches('\0').to_string(),
                    Err(_) => bytes
                        .iter()
                        .map(|b| format!("{:02X}", b))
                        .collect::<String>(),
                };
                Ok(TagValue::String(s))
            }
        }
    }
}

impl ModbusDriver {
    fn validate_write_words(
        mapping: &ModbusMapping,
        value: &TagValue,
        words: &[u16],
    ) -> Result<(), DriverError> {
        if !value.matches(&mapping.data_type) {
            return Err(DriverError::other(format!(
                "Write type {:?} does not match mapping type {:?} for '{}'",
                value.data_type(),
                mapping.data_type,
                mapping.tag_id
            )));
        }
        let fixed_width = match mapping.data_type {
            TagDataType::Bool | TagDataType::Int16 | TagDataType::UInt16 => Some(1),
            TagDataType::Int32 | TagDataType::UInt32 | TagDataType::Float => Some(2),
            TagDataType::Int64
            | TagDataType::UInt64
            | TagDataType::Double
            | TagDataType::DateTime => Some(4),
            TagDataType::String | TagDataType::ByteString => None,
        };
        if let Some(required) = fixed_width
            && words.len() != required
        {
            return Err(DriverError::other(format!(
                "Write for '{}' requires exactly {required} registers, got {}",
                mapping.tag_id,
                words.len()
            )));
        }
        if words.is_empty() || words.len() > usize::from(mapping.quantity) {
            return Err(DriverError::other(format!(
                "Write for '{}' requires {} registers within configured quantity {}",
                mapping.tag_id,
                words.len(),
                mapping.quantity
            )));
        }
        // Modbus Write Multiple Registers (function 16) permits at most 123 registers.
        if words.len() > 123 {
            return Err(DriverError::other(format!(
                "Write for '{}' requires {} registers, exceeding the Modbus limit of 123",
                mapping.tag_id,
                words.len()
            )));
        }
        Ok(())
    }

    /// Group mappings into protocol-safe read chunks without splitting a single
    /// mapping across chunk boundaries.
    fn chunk_mappings(mut maps: Vec<ModbusMapping>, max_allowed: u16) -> Vec<Vec<ModbusMapping>> {
        maps.sort_by_key(|m| (m.address, m.bit_offset));
        let max = u32::from(max_allowed);
        let mut chunks: Vec<Vec<ModbusMapping>> = Vec::new();
        let mut current: Vec<ModbusMapping> = Vec::new();
        let mut chunk_start = 0u32;
        let mut chunk_end = 0u32;

        for mapping in maps {
            let map_start = u32::from(mapping.address);
            let map_end = map_start + u32::from(mapping.quantity.max(1)) - 1;
            if current.is_empty() {
                chunk_start = map_start;
                chunk_end = map_end;
                current.push(mapping);
                continue;
            }
            let contiguous = map_start <= chunk_end + 1;
            let candidate_end = chunk_end.max(map_end);
            let span = candidate_end - chunk_start + 1;
            if contiguous && span <= max {
                chunk_end = candidate_end;
                current.push(mapping);
            } else {
                chunks.push(std::mem::take(&mut current));
                chunk_start = map_start;
                chunk_end = map_end;
                current.push(mapping);
            }
        }
        if !current.is_empty() {
            chunks.push(current);
        }
        chunks
    }

    fn chunk_bounds(mappings: &[ModbusMapping]) -> (u16, u16) {
        let start = mappings.iter().map(|m| m.address).min().unwrap_or_default();
        let end = mappings
            .iter()
            .map(|m| u32::from(m.address) + u32::from(m.quantity.max(1)) - 1)
            .max()
            .unwrap_or(u32::from(start));
        (start, (end - u32::from(start) + 1) as u16)
    }

    fn mark_mappings_quality(&self, mappings: &[ModbusMapping], quality: &TagQuality) {
        for mapping in mappings {
            let _ = self
                .registry
                .set_tag_quality(mapping.tag_id.as_ref(), quality.clone());
        }
    }

    /// Internal implementation of a single read/write cycle, returning the
    /// driver-specific `DriverError`. The runtime-facing `ProtocolDriver` adapter
    /// calls this and converts errors into the boxed `DynDriverError`.
    #[instrument(skip(self), fields(driver = %self.config.name))]
    pub async fn run_read_cycle_impl(&self) -> Result<(), DriverError> {
        // Handle writes first, using the persistent client context directly.
        // This avoids creating a second connection when reads also need the context.
        {
            let mut rx = self.write_rx.lock().await;
            for _ in 0..64 {
                match rx.try_recv() {
                    Ok(mut req) => {
                        debug!(tag=%req.tag_id, value=?req.value, "Processing queued write");
                        // Find mapping for this tag (clone to own)
                        let mapping = match self
                            .config
                            .mappings
                            .iter()
                            .find(|m| m.tag_id.as_ref() == req.tag_id)
                        {
                            Some(m) => m.clone(),
                            None => {
                                warn!(tag = %req.tag_id, "Write for unknown tag_id");
                                if let Some(reply) = req.take_reply() {
                                    let _ = reply.send(Err("Unknown tag mapping".to_string()));
                                }
                                continue;
                            }
                        };
                        if !mapping.writable {
                            warn!(tag = %req.tag_id, "Attempt to write non-writable tag ignored");
                            if let Some(reply) = req.take_reply() {
                                let _ = reply.send(Err("Tag not writable".to_string()));
                            }
                            continue;
                        }
                        if Self::write_abandoned(&req) {
                            debug!(tag = %mapping.tag_id, "Discarding abandoned or expired Modbus write before reconnect");
                            if let Some(reply) = req.take_reply()
                                && !reply.is_closed()
                            {
                                let _ = reply
                                    .send(Err("Write expired before transmission".to_string()));
                            }
                            continue;
                        }

                        let io_timeout = Duration::from_millis(self.config.io_timeout_ms);
                        match mapping.function {
                            ModbusFunction::Coils => {
                                if let Err(e) =
                                    Self::validate_write_words(&mapping, &req.value, &[0])
                                {
                                    warn!(tag = %mapping.tag_id, error = %e, "Rejecting invalid Modbus coil write");
                                    let _ = self.registry.set_tag_quality(
                                        mapping.tag_id.as_ref(),
                                        TagQuality::ConfigError,
                                    );
                                    if let Some(reply) = req.take_reply() {
                                        let _ = reply.send(Err(e.to_string()));
                                    }
                                    continue;
                                }
                                let bit = match &req.value {
                                    TagValue::Bool(bit) => *bit,
                                    _ => continue,
                                };
                                let mut ctx = match self.connect_for_write(&mapping, &mut req).await
                                {
                                    Ok(ctx) => ctx,
                                    Err(e) => return Err(e),
                                };
                                if Self::write_abandoned(&req) {
                                    debug!(tag = %mapping.tag_id, "Discarding abandoned or expired Modbus write before I/O");
                                    self.restore_client(ctx).await;
                                    if let Some(reply) = req.take_reply()
                                        && !reply.is_closed()
                                    {
                                        let _ = reply.send(Err(
                                            "Write expired before transmission".to_string(),
                                        ));
                                    }
                                    continue;
                                }
                                let outcome =
                                    Self::write_coil_io(&mut ctx, mapping.address, bit, io_timeout)
                                        .await;
                                self.complete_write(&mapping, &mut req, ctx, outcome)
                                    .await?;
                            }
                            ModbusFunction::HoldingRegisters
                                if mapping.data_type == TagDataType::Bool =>
                            {
                                if let Err(e) =
                                    Self::validate_write_words(&mapping, &req.value, &[0])
                                {
                                    warn!(tag = %mapping.tag_id, error = %e, "Rejecting invalid Modbus boolean write");
                                    let _ = self.registry.set_tag_quality(
                                        mapping.tag_id.as_ref(),
                                        TagQuality::ConfigError,
                                    );
                                    if let Some(reply) = req.take_reply() {
                                        let _ = reply.send(Err(e.to_string()));
                                    }
                                    continue;
                                }
                                let bit = match &req.value {
                                    TagValue::Bool(bit) => *bit,
                                    _ => continue,
                                };
                                let mut ctx = match self.connect_for_write(&mapping, &mut req).await
                                {
                                    Ok(ctx) => ctx,
                                    Err(e) => return Err(e),
                                };
                                if Self::write_abandoned(&req) {
                                    debug!(tag = %mapping.tag_id, "Discarding abandoned or expired Modbus write before I/O");
                                    self.restore_client(ctx).await;
                                    if let Some(reply) = req.take_reply()
                                        && !reply.is_closed()
                                    {
                                        let _ = reply.send(Err(
                                            "Write expired before transmission".to_string(),
                                        ));
                                    }
                                    continue;
                                }
                                match Self::read_holding_word_io(
                                    &mut ctx,
                                    mapping.address,
                                    io_timeout,
                                )
                                .await
                                {
                                    IoOutcome::Ok(current) => {
                                        let mask = 1u16 << mapping.bit_offset;
                                        let next =
                                            if bit { current | mask } else { current & !mask };
                                        let outcome = Self::write_registers_io(
                                            &mut ctx,
                                            mapping.address,
                                            &[next],
                                            io_timeout,
                                        )
                                        .await;
                                        self.complete_write(&mapping, &mut req, ctx, outcome)
                                            .await?;
                                    }
                                    failure => {
                                        self.complete_write(
                                            &mapping,
                                            &mut req,
                                            ctx,
                                            failure.into_unit(),
                                        )
                                        .await?;
                                    }
                                }
                            }
                            ModbusFunction::HoldingRegisters => {
                                // Convert TagValue to registers (u16 words) using standard ordering
                                let mut words = match crate::driver::tagvalue_to_registers(
                                    &req.value,
                                ) {
                                    Ok(w) => w,
                                    Err(e) => {
                                        warn!(error = %e, "Failed to convert TagValue to registers for write");
                                        let _ = self.registry.set_tag_quality(
                                            mapping.tag_id.as_ref(),
                                            TagQuality::CommLost,
                                        );
                                        if let Some(reply) = req.take_reply() {
                                            let _ =
                                                reply.send(Err(format!("Conversion error: {}", e)));
                                        }
                                        continue;
                                    }
                                };
                                if matches!(
                                    mapping.data_type,
                                    TagDataType::String | TagDataType::ByteString
                                ) {
                                    let width = usize::from(mapping.quantity);
                                    if words.len() < width {
                                        words.resize(width, 0);
                                    }
                                }
                                // Prepare bytes from standard words, apply byte-ordering per mapping, then re-split to words
                                let mut tx_bytes = Vec::with_capacity(words.len() * 2);
                                for w in &words {
                                    tx_bytes.push((w >> 8) as u8);
                                    tx_bytes.push((w & 0xFF) as u8);
                                }
                                let ordered_bytes =
                                    driver_common::apply_byte_order(tx_bytes, &mapping.byte_order);
                                if !ordered_bytes.len().is_multiple_of(2) {
                                    warn!(
                                        "Ordered write bytes length not even for mapping {}",
                                        mapping.tag_id.as_ref()
                                    );
                                    let _ = self.registry.set_tag_quality(
                                        mapping.tag_id.as_ref(),
                                        TagQuality::CommLost,
                                    );
                                    if let Some(reply) = req.take_reply() {
                                        let _ = reply
                                            .send(Err("Ordered bytes length not even".to_string()));
                                    }
                                    continue;
                                }
                                let mut ordered_words = Vec::with_capacity(ordered_bytes.len() / 2);
                                let mut cur = Cursor::new(&ordered_bytes);
                                while let Ok(w) = cur.read_u16::<BigEndian>() {
                                    ordered_words.push(w);
                                }

                                if let Err(e) =
                                    Self::validate_write_words(&mapping, &req.value, &ordered_words)
                                {
                                    warn!(tag = %mapping.tag_id, error = %e, "Rejecting invalid Modbus write width");
                                    let _ = self.registry.set_tag_quality(
                                        mapping.tag_id.as_ref(),
                                        TagQuality::ConfigError,
                                    );
                                    if let Some(reply) = req.take_reply() {
                                        let _ = reply.send(Err(e.to_string()));
                                    }
                                    continue;
                                }
                                let mut ctx = match self.connect_for_write(&mapping, &mut req).await
                                {
                                    Ok(ctx) => ctx,
                                    Err(e) => return Err(e),
                                };
                                if Self::write_abandoned(&req) {
                                    debug!(tag = %mapping.tag_id, "Discarding abandoned or expired Modbus write before I/O");
                                    self.restore_client(ctx).await;
                                    if let Some(reply) = req.take_reply()
                                        && !reply.is_closed()
                                    {
                                        let _ = reply.send(Err(
                                            "Write expired before transmission".to_string(),
                                        ));
                                    }
                                    continue;
                                }
                                let outcome = Self::write_registers_io(
                                    &mut ctx,
                                    mapping.address,
                                    &ordered_words,
                                    io_timeout,
                                )
                                .await;
                                self.complete_write(&mapping, &mut req, ctx, outcome)
                                    .await?;
                            }
                            _ => {
                                warn!(tag = %mapping.tag_id, "Write requested for unsupported Modbus function");
                                let _ = self
                                    .registry
                                    .set_tag_quality(mapping.tag_id.as_ref(), TagQuality::CommLost);
                                if let Some(reply) = req.take_reply() {
                                    let _ =
                                        reply.send(Err("Unsupported write function".to_string()));
                                }
                            }
                        }
                    }
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        warn!("Write queue disconnected");
                        break;
                    }
                }
            }
        }

        // Reuse or establish persistent client context for reads.
        let io_timeout = Duration::from_millis(self.config.io_timeout_ms);
        let mut ctx = self.acquire_client().await.map_err(|e| {
            error!(error = ?e, "Failed to establish persistent Modbus context");
            e
        })?;

        // Group mappings by function and address to minimize round-trips.
        let mut by_func: HashMap<ModbusFunction, Vec<ModbusMapping>> = HashMap::new();
        for m in &self.config.mappings {
            by_func
                .entry(m.function.clone())
                .or_default()
                .push(m.clone());
        }

        // Protocol maxima
        const MAX_REGISTERS: u16 = 125;
        const MAX_COILS: u16 = 2000;

        const SPLIT_BUDGET: usize = 32;
        let mut split_budget = SPLIT_BUDGET;

        for (func, maps) in by_func.into_iter() {
            let max_allowed: u16 = match func {
                ModbusFunction::HoldingRegisters | ModbusFunction::InputRegisters => MAX_REGISTERS,
                ModbusFunction::Coils | ModbusFunction::DiscreteInputs => MAX_COILS,
            };

            for chunk in Self::chunk_mappings(maps, max_allowed) {
                let mut pending: Vec<(Vec<ModbusMapping>, bool)> = vec![(chunk, false)];
                while let Some((chunk_members, from_split)) = pending.pop() {
                    if from_split {
                        if split_budget == 0 {
                            self.mark_mappings_quality(&chunk_members, &TagQuality::ConfigError);
                            continue;
                        }
                        split_budget -= 1;
                    }

                    let (chunk_start, chunk_qty) = Self::chunk_bounds(&chunk_members);
                    if chunk_qty > max_allowed {
                        warn!(
                            function = %func,
                            address = chunk_start,
                            quantity = chunk_qty,
                            "Modbus mapping exceeds protocol read limit; marking ConfigError"
                        );
                        self.mark_mappings_quality(&chunk_members, &TagQuality::ConfigError);
                        continue;
                    }

                    match Self::read_single_raw(&func, &mut ctx, chunk_start, chunk_qty, io_timeout)
                        .await
                    {
                        Ok(payload) => {
                            for mapping in &chunk_members {
                                self.apply_mapping_payload(mapping, &payload, chunk_start);
                            }
                        }
                        Err(failure) if failure.is_config_exception() => {
                            let unsplittable = matches!(
                                failure,
                                ReadFailure::Exception(
                                    tokio_modbus::ExceptionCode::IllegalFunction
                                )
                            );
                            if chunk_members.len() > 1 && !unsplittable && split_budget > 0 {
                                let mid = chunk_members.len() / 2;
                                let right = chunk_members[mid..].to_vec();
                                let left = chunk_members[..mid].to_vec();
                                pending.push((right, true));
                                pending.push((left, true));
                            } else {
                                self.mark_mappings_quality(
                                    &chunk_members,
                                    &TagQuality::ConfigError,
                                );
                            }
                        }
                        Err(failure) => {
                            let msg = failure.message();
                            self.mark_mappings_quality(&chunk_members, &TagQuality::CommLost);
                            let _ = self
                                .send_health_event("read_error", Some(msg.clone()))
                                .await;
                            self.drop_client().await;
                            return Err(match failure {
                                ReadFailure::Timeout => DriverError::Timeout,
                                _ => DriverError::Modbus(msg),
                            });
                        }
                    }
                }
            }
        }

        self.restore_client(ctx).await;
        Ok(())
    }
}

/// Convert TagValue (write request) into `Vec<u16>` registers suitable for Modbus write methods.
pub fn tagvalue_to_registers(value: &TagValue) -> Result<Vec<u16>, DriverError> {
    match value {
        TagValue::Bool(b) => Ok(vec![if *b { 1u16 } else { 0u16 }]),
        TagValue::UInt16(v) => Ok(vec![*v]),
        TagValue::Int16(v) => Ok(vec![*v as u16]),
        TagValue::UInt32(v) => Ok(vec![((*v >> 16) & 0xFFFF) as u16, (*v & 0xFFFF) as u16]),
        TagValue::Int32(v) => {
            let ux = *v as u32;
            Ok(vec![((ux >> 16) & 0xFFFF) as u16, (ux & 0xFFFF) as u16])
        }
        TagValue::Float(f) => {
            let bits = f.to_bits();
            Ok(vec![((bits >> 16) & 0xFFFF) as u16, (bits & 0xFFFF) as u16])
        }
        TagValue::Double(d) => {
            let bits = d.to_bits();
            Ok(vec![
                ((bits >> 48) & 0xFFFF) as u16,
                ((bits >> 32) & 0xFFFF) as u16,
                ((bits >> 16) & 0xFFFF) as u16,
                (bits & 0xFFFF) as u16,
            ])
        }
        TagValue::UInt64(v) => {
            let bits = *v;
            Ok(vec![
                ((bits >> 48) & 0xFFFF) as u16,
                ((bits >> 32) & 0xFFFF) as u16,
                ((bits >> 16) & 0xFFFF) as u16,
                (bits & 0xFFFF) as u16,
            ])
        }
        TagValue::Int64(v) => {
            let bits = *v as u64;
            Ok(vec![
                ((bits >> 48) & 0xFFFF) as u16,
                ((bits >> 32) & 0xFFFF) as u16,
                ((bits >> 16) & 0xFFFF) as u16,
                (bits & 0xFFFF) as u16,
            ])
        }
        TagValue::DateTime(dt) => {
            // Convert to milliseconds since UNIX epoch and store as four words (big-endian)
            let ms = (dt.unix_timestamp() * 1000 + i64::from(dt.millisecond())) as u64;
            Ok(vec![
                ((ms >> 48) & 0xFFFF) as u16,
                ((ms >> 32) & 0xFFFF) as u16,
                ((ms >> 16) & 0xFFFF) as u16,
                (ms & 0xFFFF) as u16,
            ])
        }
        TagValue::ByteString(b) => {
            let mut bytes = b.clone();
            if bytes.len() % 2 != 0 {
                bytes.push(0);
            }
            let mut regs = Vec::with_capacity(bytes.len() / 2);
            for chunk in bytes.chunks(2) {
                regs.push(((chunk[0] as u16) << 8) | (chunk[1] as u16));
            }
            Ok(regs)
        }
        TagValue::String(s) => {
            let mut bytes = s.as_bytes().to_vec();
            if bytes.len() % 2 != 0 {
                bytes.push(0);
            }
            let mut regs = Vec::with_capacity(bytes.len() / 2);
            for chunk in bytes.chunks(2) {
                regs.push(((chunk[0] as u16) << 8) | (chunk[1] as u16));
            }
            Ok(regs)
        }
    }
}

impl ProtocolDriver for ModbusDriver {
    fn validate(&self) -> Result<(), DynDriverError> {
        use std::collections::HashMap;

        if self.config.unit_id == 0 {
            return Err(Box::new(DriverError::mapping(
                "Modbus unit_id must be in 1..=255".to_string(),
            )));
        }

        for m in &self.config.mappings {
            if m.quantity == 0 {
                return Err(Box::new(DriverError::mapping(format!(
                    "Mapping '{}' has zero quantity",
                    m.tag_id
                ))));
            }
            if m.bit_offset >= 16 {
                return Err(Box::new(DriverError::mapping(format!(
                    "Mapping '{}' has invalid bit_offset {} (must be 0..15)",
                    m.tag_id, m.bit_offset
                ))));
            }

            let end_address = u32::from(m.address) + u32::from(m.quantity) - 1;
            if end_address > u32::from(u16::MAX) {
                return Err(Box::new(DriverError::mapping(format!(
                    "Mapping '{}' range {}..={} exceeds the 16-bit Modbus address space",
                    m.tag_id, m.address, end_address
                ))));
            }

            match m.function {
                ModbusFunction::HoldingRegisters | ModbusFunction::InputRegisters => {
                    if m.quantity > 125 {
                        return Err(Box::new(DriverError::mapping(format!(
                            "Mapping '{}' requests {} registers, exceeding the Modbus read limit of 125",
                            m.tag_id, m.quantity
                        ))));
                    }
                }
                ModbusFunction::Coils | ModbusFunction::DiscreteInputs => {
                    if m.quantity > 2000 {
                        return Err(Box::new(DriverError::mapping(format!(
                            "Mapping '{}' requests {} coils, exceeding the Modbus read limit of 2000",
                            m.tag_id, m.quantity
                        ))));
                    }
                }
            }

            let required_quantity = match m.data_type {
                TagDataType::Bool | TagDataType::Int16 | TagDataType::UInt16 => 1,
                TagDataType::Int32 | TagDataType::UInt32 | TagDataType::Float => 2,
                TagDataType::Int64
                | TagDataType::UInt64
                | TagDataType::Double
                | TagDataType::DateTime => 4,
                TagDataType::String | TagDataType::ByteString => 0,
            };
            if required_quantity > 0 && m.quantity != required_quantity {
                return Err(Box::new(DriverError::mapping(format!(
                    "Mapping '{}' data_type {:?} requires exact quantity {}, got {}",
                    m.tag_id, m.data_type, required_quantity, m.quantity
                ))));
            }
            if m.data_type == TagDataType::Bool && m.byte_order != WordOrder::ABCD {
                return Err(Box::new(DriverError::mapping(format!(
                    "Mapping '{}' Bool mapping requires byte_order ABCD, got {:?}",
                    m.tag_id, m.byte_order
                ))));
            }

            match m.function {
                ModbusFunction::InputRegisters | ModbusFunction::DiscreteInputs if m.writable => {
                    return Err(Box::new(DriverError::mapping(format!(
                        "Mapping '{}' marked writable but uses read-only function {:?}",
                        m.tag_id, m.function
                    ))));
                }
                _ => {}
            }

            if m.writable
                && matches!(m.data_type, TagDataType::String | TagDataType::ByteString)
                && m.quantity > 123
            {
                return Err(Box::new(DriverError::mapping(format!(
                    "Writable string mapping '{}' spans {} registers, exceeding the Modbus write limit of 123",
                    m.tag_id, m.quantity
                ))));
            }

            if (m.byte_order == WordOrder::CDAB || m.byte_order == WordOrder::DCBA)
                && m.quantity < 2
            {
                return Err(Box::new(DriverError::mapping(format!(
                    "Mapping '{}' uses byte_order {:?} which requires quantity >= 2",
                    m.tag_id, m.byte_order
                ))));
            }
        }

        let mut by_func: HashMap<ModbusFunction, Vec<&ModbusMapping>> = HashMap::new();
        for m in &self.config.mappings {
            by_func.entry(m.function.clone()).or_default().push(m);
        }
        for (func, mut vecm) in by_func.into_iter() {
            vecm.sort_by_key(|m| (m.address, m.bit_offset));
            for w in 0..vecm.len().saturating_sub(1) {
                let cur = vecm[w];
                let next = vecm[w + 1];
                let cur_end = cur.address.saturating_add(cur.quantity).saturating_sub(1);
                if next.address <= cur_end {
                    let distinct_bits = matches!(
                        func,
                        ModbusFunction::HoldingRegisters | ModbusFunction::InputRegisters
                    ) && cur.data_type == TagDataType::Bool
                        && next.data_type == TagDataType::Bool
                        && cur.address == next.address
                        && cur.quantity == 1
                        && next.quantity == 1
                        && cur.bit_offset != next.bit_offset;
                    if distinct_bits {
                        continue;
                    }
                    return Err(Box::new(DriverError::mapping(format!(
                        "Overlapping Modbus ranges for function {:?}: '{}'[{}..{}] overlaps '{}'[{}..{}]",
                        func,
                        cur.tag_id,
                        cur.address,
                        cur_end,
                        next.tag_id,
                        next.address,
                        next.address.saturating_add(next.quantity).saturating_sub(1)
                    ))));
                }
            }
        }
        Ok(())
    }

    fn read_cycle(&self) -> DriverFuture<'_, Result<(), DynDriverError>> {
        Box::pin(async move {
            // Delegate to the internal implementation and convert the concrete DriverError
            // into the boxed DynDriverError used by the runtime abstraction.
            self.run_read_cycle_impl()
                .await
                .map_err(|e| Box::new(e) as DynDriverError)
        })
    }

    fn submit_write<'a>(
        &'a self,
        tag_id: &'a str,
        value: TagValue,
    ) -> DriverFuture<'a, Result<(), DynDriverError>> {
        Box::pin(async move {
            use tokio::sync::oneshot;
            use tokio::time::{Duration, timeout};

            // Create oneshot reply channel for confirmation
            let (tx, rx) = oneshot::channel::<Result<(), String>>();
            let req = WriteRequest {
                tag_id: tag_id.to_string(),
                value,
                reply: Some(tx),
                deadline: None,
            };

            // Enqueue the request
            self.write_tx
                .send(req)
                .await
                .map_err(|e| Box::new(e) as DynDriverError)?;

            // Wait for confirmation (bounded)
            let result: Result<(), DynDriverError> = match timeout(Duration::from_secs(5), rx).await
            {
                Ok(Ok(Ok(()))) => Ok(()),
                Ok(Ok(Err(msg))) => Err(Box::new(std::io::Error::other(msg))),
                Ok(Err(_)) => Err(Box::new(std::io::Error::other("reply channel closed"))),
                Err(_) => Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "write confirmation timed out",
                ))),
            };
            result
        })
    }

    fn health(&self) -> DriverFuture<'_, Result<Option<serde_json::Value>, DynDriverError>> {
        Box::pin(async {
            // No synchronous health snapshot available; health events are emitted via the optional sender.
            Ok(None)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_model::{TagValue as CMTagValue, WordOrder};
    use std::net::SocketAddr;
    use std::str::FromStr;

    /// #feature DRV-MODBUS
    #[tokio::test]
    async fn instantiate_driver_and_queue_write() {
        // Build a TagRegistry containing a single definition for "tag1".
        // The registry constructor will populate the runtime TagStore with the
        // zero-equivalent initial value for the configured type.
        let defs = vec![core_model::TagDefinition::new(
            "tag1",
            "tag1",
            "ADDR1",
            TagDataType::UInt16,
            "test-modbus",
        )];
        let registry =
            Arc::new(core_model::TagRegistry::from_definitions(&defs).expect("build registry"));

        let cfg = ModbusConfig {
            name: "test-modbus".into(),
            endpoint: SocketAddr::from_str("127.0.0.1:502").unwrap(),
            unit_id: 1,
            mappings: vec![ModbusMapping::new(
                "tag1",
                0,
                1,
                ModbusFunction::HoldingRegisters,
                TagDataType::UInt16,
                0,
                true,
                WordOrder::ABCD,
            )],
            io_timeout_ms: 2000,
        };
        let drv = ModbusDriver::new(cfg, registry.clone());
        let sender = drv.write_sender();
        sender
            .try_send(WriteRequest::new("tag1", CMTagValue::UInt16(1234)))
            .expect("should queue write");
    }

    /// #feature DRV-MODBUS, UA-TYPES
    #[test]
    fn register_bytes_endianness() {
        let regs = vec![0x1234u16, 0xABCDu16];
        let bytes = ModbusDriver::registers_to_bytes(&regs);
        assert_eq!(bytes, vec![0x12, 0x34, 0xAB, 0xCD]);
    }

    /// #feature DRV-MODBUS, UA-WRITE
    #[test]
    fn write_width_validation_rejects_invalid_lengths_and_types() {
        let fixed = ModbusMapping::new(
            "fixed",
            0,
            1,
            ModbusFunction::HoldingRegisters,
            TagDataType::UInt16,
            0,
            true,
            WordOrder::ABCD,
        );
        assert!(ModbusDriver::validate_write_words(&fixed, &TagValue::UInt16(1), &[]).is_err());
        assert!(ModbusDriver::validate_write_words(&fixed, &TagValue::UInt16(1), &[0, 0]).is_err());
        assert!(ModbusDriver::validate_write_words(&fixed, &TagValue::UInt32(1), &[0]).is_err());

        let variable = ModbusMapping::new(
            "variable",
            0,
            124,
            ModbusFunction::HoldingRegisters,
            TagDataType::String,
            0,
            true,
            WordOrder::ABCD,
        );
        let value = TagValue::String("x".into());
        assert!(ModbusDriver::validate_write_words(&variable, &value, &[]).is_err());
        assert!(ModbusDriver::validate_write_words(&variable, &value, &[0; 124]).is_err());
        assert!(ModbusDriver::validate_write_words(&variable, &value, &[0; 123]).is_ok());
    }
}
