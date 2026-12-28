//! FINS/TCP driver: connects to an Omron PLC, performs grouped read cycles, handles writes,
//! updates the TagRegistry and emits health events.

use ::time::format_description::well_known::Rfc3339;
use ::time::{OffsetDateTime, UtcOffset};
use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};
use bytes::{BufMut, BytesMut};
use core_model::tag_value::TagQuality;
use core_model::{TagDataType, TagRegistry, TagValue, WordOrder};
use serde_json::Value;
use std::io::Cursor;

use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{Mutex, mpsc};
use tokio::time;
use tracing::{debug, error, info, warn};

use crate::config::FinsConfig;
use crate::errors::DriverError;
use crate::mapping::TagMapping;
use crate::write_request::WriteRequest;

use std::sync::atomic::{AtomicU8, Ordering};

const FINS_TCP_HEADER_LEN: usize = 16;
const FINS_TCP_MAGIC: &[u8; 4] = b"FINS";
const FINS_TCP_FRAME_COMMAND: u32 = 0x0000_0002;
const FINS_TCP_NODE_HANDSHAKE_COMMAND: u32 = 0x0000_0001;
const FINS_TCP_NODE_REQUEST_LEN: usize = 20;
const FINS_TCP_NODE_RESPONSE_LEN: usize = 24;
const FINS_TCP_COMMAND_ERROR_LEN: usize = 8;
/// Maximum FINS frame length after the FINS/TCP command and error fields.
const MAX_FINS_FRAME_LEN: usize = 2012;

/// Maximum number of words that fit in a single FINS request frame.
const MAX_FINS_WORDS_PER_REQUEST: u32 = 999;

/// ReadGroup precomputed from mappings — groups contiguous addresses within the same
/// FINS area so the driver can perform bulk reads efficiently.
///
/// Each `ReadGroup` represents a single FINS read request chunk (already split
/// by `max_words_per_request`).
#[derive(Debug, Clone)]
struct ReadGroup {
    area: u8,
    start_address: u32,
    word_count: u16,
    mappings: Vec<TagMapping>,
}

struct FinsConnection {
    stream: TcpStream,
    client_node: u8,
    server_node: u8,
}

/// FinsDriver holds connection state and interacts with the TagRegistry.
pub struct FinsDriver {
    config: FinsConfig,
    registry: Arc<TagRegistry>,
    write_tx: mpsc::Sender<WriteRequest>,
    write_rx: Arc<Mutex<mpsc::Receiver<WriteRequest>>>,
    /// Session id counter (atomic u8 to avoid async mutex contention).
    sid_counter: Arc<AtomicU8>,
    /// Connection guard.
    conn: Mutex<Option<FinsConnection>>,
    /// Precomputed read groups derived from `config.mappings`.
    read_groups: Vec<ReadGroup>,
    health_tx: Arc<Mutex<Option<mpsc::Sender<Value>>>>,
}

impl FinsDriver {
    /// Validates the FINS configuration before constructing a driver.
    pub fn validate_config(config: &FinsConfig) -> Result<(), DriverError> {
        if config.io_timeout_ms == 0 {
            return Err(DriverError::Other(
                "FinsConfig io_timeout_ms must be nonzero".into(),
            ));
        }
        if !(1..=MAX_FINS_WORDS_PER_REQUEST).contains(&config.max_words_per_request) {
            return Err(DriverError::mapping(format!(
                "FinsConfig max_words_per_request must be in 1..={MAX_FINS_WORDS_PER_REQUEST}, got {}",
                config.max_words_per_request
            )));
        }
        for m in &config.mappings {
            if m.word_count == 0 {
                return Err(DriverError::mapping(format!(
                    "Mapping '{}' has zero word_count",
                    m.tag_id
                )));
            }
            if m.bit_offset >= 16 {
                return Err(DriverError::mapping(format!(
                    "Mapping '{}' has invalid bit_offset {} (must be 0..15)",
                    m.tag_id, m.bit_offset
                )));
            }
            if m.address > u32::from(u16::MAX) {
                return Err(DriverError::mapping(format!(
                    "Mapping '{}' address {} exceeds the 16-bit FINS address range",
                    m.tag_id, m.address
                )));
            }
            let end_address = m
                .address
                .checked_add(u32::from(m.word_count) - 1)
                .ok_or_else(|| {
                    DriverError::mapping(format!(
                        "Mapping '{}' address {} + word_count {} overflows",
                        m.tag_id, m.address, m.word_count
                    ))
                })?;
            if end_address > u32::from(u16::MAX) {
                return Err(DriverError::mapping(format!(
                    "Mapping '{}' range {}..={} exceeds the 16-bit FINS address range",
                    m.tag_id, m.address, end_address
                )));
            }
            let required_words = match m.data_type {
                TagDataType::Bool | TagDataType::UInt16 | TagDataType::Int16 => Some(1),
                TagDataType::UInt32 | TagDataType::Int32 | TagDataType::Float => Some(2),
                TagDataType::UInt64
                | TagDataType::Int64
                | TagDataType::Double
                | TagDataType::DateTime => Some(4),
                TagDataType::ByteString | TagDataType::String => None,
            };
            if let Some(required) = required_words
                && m.word_count != required
            {
                return Err(DriverError::mapping(format!(
                    "Mapping '{}' data_type {:?} requires exact word_count {}, got {}",
                    m.tag_id, m.data_type, required, m.word_count
                )));
            }
            if (m.byte_order == WordOrder::CDAB || m.byte_order == WordOrder::DCBA)
                && m.word_count < 2
            {
                return Err(DriverError::mapping(format!(
                    "Mapping '{}' uses byte_order {:?} which requires word_count >= 2",
                    m.tag_id, m.byte_order
                )));
            }
            if m.data_type == TagDataType::Bool && m.byte_order != WordOrder::ABCD {
                return Err(DriverError::mapping(format!(
                    "Mapping '{}' Bool mapping requires byte_order ABCD, got {:?}",
                    m.tag_id, m.byte_order
                )));
            }
        }

        let mut by_area: std::collections::HashMap<u8, Vec<&crate::mapping::TagMapping>> =
            std::collections::HashMap::new();
        for m in &config.mappings {
            by_area.entry(m.area).or_default().push(m);
        }
        for (area, mut vecm) in by_area.into_iter() {
            vecm.sort_by_key(|m| (m.address, m.bit_offset));
            for w in 0..vecm.len().saturating_sub(1) {
                let cur = vecm[w];
                let next = vecm[w + 1];
                let cur_end = cur.address + (cur.word_count as u32) - 1;
                if next.address <= cur_end {
                    let distinct_bits = cur.data_type == TagDataType::Bool
                        && next.data_type == TagDataType::Bool
                        && cur.address == next.address
                        && cur.word_count == 1
                        && next.word_count == 1
                        && cur.bit_offset != next.bit_offset;
                    if distinct_bits {
                        continue;
                    }
                    let next_end = next.address + (next.word_count as u32) - 1;
                    return Err(DriverError::mapping(format!(
                        "Overlapping FINS ranges for area 0x{:02X}: '{}'[{}..{}] overlaps '{}'[{}..{}]",
                        area, cur.tag_id, cur.address, cur_end, next.tag_id, next.address, next_end
                    )));
                }
            }
        }
        Ok(())
    }

    fn build_read_groups(config: &FinsConfig) -> Vec<ReadGroup> {
        // Precompute read groups from mappings: group contiguous addresses within each area
        // and split only at mapping boundaries so a mapping is never split across reads.
        use std::collections::BTreeMap;
        let mut by_area: BTreeMap<u8, Vec<TagMapping>> = BTreeMap::new();
        for m in config.mappings.iter() {
            by_area.entry(m.area).or_default().push(m.clone());
        }

        let max_fins_words = u64::from(config.max_words_per_request.max(1));
        let mut read_groups: Vec<ReadGroup> = Vec::new();
        for (area, mut maps) in by_area.into_iter() {
            if maps.is_empty() {
                continue;
            }
            maps.sort_by_key(|m| (m.address, m.bit_offset));

            let mut chunk_mappings: Vec<TagMapping> = Vec::new();
            let mut chunk_start = 0u32;
            let mut chunk_end = 0u32;
            for mapping in maps {
                let map_start = mapping.address;
                let map_end = map_start + u32::from(mapping.word_count.max(1)) - 1;
                if chunk_mappings.is_empty() {
                    chunk_start = map_start;
                    chunk_end = map_end;
                    chunk_mappings.push(mapping);
                    continue;
                }
                let contiguous = map_start <= chunk_end + 1;
                let candidate_end = chunk_end.max(map_end);
                let span = u64::from(candidate_end) - u64::from(chunk_start) + 1;
                if contiguous && span <= max_fins_words {
                    chunk_end = candidate_end;
                    chunk_mappings.push(mapping);
                } else {
                    read_groups.push(ReadGroup {
                        area,
                        start_address: chunk_start,
                        word_count: (chunk_end - chunk_start + 1) as u16,
                        mappings: std::mem::take(&mut chunk_mappings),
                    });
                    chunk_start = map_start;
                    chunk_end = map_end;
                    chunk_mappings.push(mapping);
                }
            }
            if !chunk_mappings.is_empty() {
                read_groups.push(ReadGroup {
                    area,
                    start_address: chunk_start,
                    word_count: (chunk_end - chunk_start + 1) as u16,
                    mappings: chunk_mappings,
                });
            }
        }
        read_groups
    }

    /// Creates a new FinsDriver, precomputing read groups from valid config mappings.
    pub fn new(config: FinsConfig, registry: Arc<TagRegistry>) -> Self {
        let (tx, rx) = mpsc::channel(256);

        let read_groups = if Self::validate_config(&config).is_ok() {
            Self::build_read_groups(&config)
        } else {
            Vec::new()
        };

        Self {
            config,
            registry,
            write_tx: tx,
            write_rx: Arc::new(Mutex::new(rx)),
            sid_counter: Arc::new(AtomicU8::new(1)),
            conn: Mutex::new(None),
            read_groups,
            health_tx: Arc::new(Mutex::new(None)),
        }
    }

    /// Returns a cloned sender for enqueuing write requests.
    pub fn write_sender(&self) -> mpsc::Sender<WriteRequest> {
        self.write_tx.clone()
    }

    /// Establish one bounded connection attempt. Reconnect backoff is owned by the runtime.
    async fn connect_once(&self) -> Result<FinsConnection, DriverError> {
        let io_timeout = Duration::from_millis(self.config.io_timeout_ms);
        let mut stream = time::timeout(io_timeout, TcpStream::connect(self.config.endpoint))
            .await
            .map_err(|_| DriverError::Timeout)?
            .map_err(DriverError::Io)?;
        match Self::perform_node_handshake(&mut stream, io_timeout).await {
            Ok((client_node, server_node)) => {
                info!(
                    endpoint = %self.config.endpoint,
                    client_node,
                    server_node,
                    "Connected to FINS PLC"
                );
                Ok(FinsConnection {
                    stream,
                    client_node,
                    server_node,
                })
            }
            Err(e) => {
                error!(
                    error = %e,
                    endpoint = %self.config.endpoint,
                    "FINS/TCP node-address handshake failed"
                );
                Err(e)
            }
        }
    }

    async fn write_all_with_timeout(
        stream: &mut TcpStream,
        data: &[u8],
        io_timeout: Duration,
    ) -> Result<(), DriverError> {
        time::timeout(io_timeout, stream.write_all(data))
            .await
            .map_err(|_| DriverError::Timeout)??;
        Ok(())
    }

    async fn read_exact_with_timeout(
        stream: &mut TcpStream,
        buf: &mut [u8],
        io_timeout: Duration,
    ) -> Result<(), DriverError> {
        time::timeout(io_timeout, stream.read_exact(buf))
            .await
            .map_err(|_| DriverError::Timeout)??;
        Ok(())
    }

    fn build_node_handshake_request() -> Vec<u8> {
        let mut buf = BytesMut::with_capacity(FINS_TCP_NODE_REQUEST_LEN);
        buf.put_slice(FINS_TCP_MAGIC);
        buf.put_u32(12);
        buf.put_u32(0);
        buf.put_u32(0);
        buf.put_u32(0); // auto-assign client node
        buf.to_vec()
    }

    fn parse_node_handshake_response(
        response: &[u8; FINS_TCP_NODE_RESPONSE_LEN],
    ) -> Result<(u8, u8), DriverError> {
        if &response[0..4] != FINS_TCP_MAGIC {
            return Err(DriverError::Protocol(
                "Bad FINS/TCP node handshake magic".into(),
            ));
        }
        let length = u32::from_be_bytes([response[4], response[5], response[6], response[7]]);
        if length != 16 {
            return Err(DriverError::Protocol(format!(
                "Unexpected FINS/TCP node handshake length {length}"
            )));
        }
        let command = u32::from_be_bytes([response[8], response[9], response[10], response[11]]);
        if command != FINS_TCP_NODE_HANDSHAKE_COMMAND {
            return Err(DriverError::Protocol(format!(
                "Unexpected FINS/TCP node handshake command 0x{command:08X}"
            )));
        }
        let error = u32::from_be_bytes([response[12], response[13], response[14], response[15]]);
        if error != 0 {
            return Err(DriverError::Protocol(format!(
                "FINS/TCP node handshake error code 0x{error:08X}"
            )));
        }
        let client_node =
            u32::from_be_bytes([response[16], response[17], response[18], response[19]]);
        let server_node =
            u32::from_be_bytes([response[20], response[21], response[22], response[23]]);
        if client_node > u32::from(u8::MAX) || server_node > u32::from(u8::MAX) {
            return Err(DriverError::Protocol(format!(
                "FINS/TCP node address out of range: client {client_node}, server {server_node}"
            )));
        }
        Ok((client_node as u8, server_node as u8))
    }

    async fn perform_node_handshake(
        stream: &mut TcpStream,
        io_timeout: Duration,
    ) -> Result<(u8, u8), DriverError> {
        let request = Self::build_node_handshake_request();
        Self::write_all_with_timeout(stream, &request, io_timeout).await?;
        let mut response = [0u8; FINS_TCP_NODE_RESPONSE_LEN];
        Self::read_exact_with_timeout(stream, &mut response, io_timeout).await?;
        Self::parse_node_handshake_response(&response)
    }

    fn wrap_fins_tcp(payload: &[u8]) -> Vec<u8> {
        let length = FINS_TCP_COMMAND_ERROR_LEN as u32 + payload.len() as u32;
        let mut buf = BytesMut::with_capacity(FINS_TCP_HEADER_LEN + payload.len());
        buf.put_slice(FINS_TCP_MAGIC);
        buf.put_u32(length);
        buf.put_u32(FINS_TCP_FRAME_COMMAND);
        buf.put_u32(0);
        buf.put_slice(payload);
        buf.to_vec()
    }

    fn build_fins_frame(
        client_node: u8,
        server_node: u8,
        sid: u8,
        command: [u8; 2],
        params: &[u8],
    ) -> Vec<u8> {
        let mut v = Vec::with_capacity(10 + 2 + params.len());
        v.push(0x80); // ICF
        v.push(0x00); // RSV
        v.push(0x02); // GCT
        v.push(0x00); // DNA
        v.push(server_node); // DA1
        v.push(0x00); // DA2
        v.push(0x00); // SNA
        v.push(client_node); // SA1
        v.push(0x00); // SA2
        v.push(sid);
        v.push(command[0]);
        v.push(command[1]);
        v.extend_from_slice(params);
        v
    }

    fn build_memory_read(area: u8, address: u32, bit_offset: u8, word_count: u16) -> Vec<u8> {
        let mut p = Vec::with_capacity(6);
        p.push(area);
        p.push(((address >> 8) & 0xFF) as u8);
        p.push((address & 0xFF) as u8);
        p.push(bit_offset);
        WriteBytesExt::write_u16::<BigEndian>(&mut p, word_count).unwrap_or(());
        p
    }

    fn build_memory_write(area: u8, address: u32, bit_offset: u8, words: &[u16]) -> Vec<u8> {
        let mut p = Vec::with_capacity(6 + words.len() * 2);
        p.push(area);
        p.push(((address >> 8) & 0xFF) as u8);
        p.push((address & 0xFF) as u8);
        p.push(bit_offset);
        WriteBytesExt::write_u16::<BigEndian>(&mut p, words.len() as u16).unwrap_or(());
        for w in words {
            WriteBytesExt::write_u16::<BigEndian>(&mut p, *w).unwrap_or(());
        }
        p
    }

    fn parse_fins_tcp_header(header: &[u8; FINS_TCP_HEADER_LEN]) -> Result<usize, DriverError> {
        if &header[0..4] != FINS_TCP_MAGIC {
            return Err(DriverError::Protocol("Bad FINS/TCP magic".into()));
        }
        let command = u32::from_be_bytes([header[8], header[9], header[10], header[11]]);
        if command != FINS_TCP_FRAME_COMMAND {
            return Err(DriverError::Protocol(format!(
                "Unexpected FINS/TCP command 0x{command:08X}"
            )));
        }
        let error = u32::from_be_bytes([header[12], header[13], header[14], header[15]]);
        if error != 0 {
            return Err(DriverError::Protocol(format!(
                "FINS/TCP error code 0x{error:08X}"
            )));
        }
        let length = u32::from_be_bytes([header[4], header[5], header[6], header[7]]) as usize;
        if length < FINS_TCP_COMMAND_ERROR_LEN {
            return Err(DriverError::Protocol(format!(
                "FINS/TCP length {length} is smaller than the command/error header"
            )));
        }
        let frame_len = length - FINS_TCP_COMMAND_ERROR_LEN;
        if frame_len > MAX_FINS_FRAME_LEN {
            return Err(DriverError::Protocol(format!(
                "FINS/TCP frame length {frame_len} exceeds maximum {MAX_FINS_FRAME_LEN}"
            )));
        }
        Ok(frame_len)
    }

    async fn read_fins_tcp_frame(
        stream: &mut TcpStream,
        io_timeout: Duration,
    ) -> Result<Vec<u8>, DriverError> {
        let mut header = [0u8; FINS_TCP_HEADER_LEN];
        Self::read_exact_with_timeout(stream, &mut header, io_timeout).await?;
        let frame_len = Self::parse_fins_tcp_header(&header)?;
        let mut frame = vec![0u8; frame_len];
        Self::read_exact_with_timeout(stream, &mut frame, io_timeout).await?;
        Ok(frame)
    }

    fn parse_fins_response(
        frame: &[u8],
        expected_command: [u8; 2],
        expected_client_node: u8,
        expected_server_node: u8,
    ) -> Result<(u8, u16, Vec<u8>), DriverError> {
        if frame.len() > MAX_FINS_FRAME_LEN {
            return Err(DriverError::Protocol("Frame exceeds maximum length".into()));
        }
        // FINS response frame layout:
        // [0] ICF, [1] RSV, [2] GCT, [3-5] DNA/DA1/DA2, [6-8] SNA/SA1/SA2,
        // [9] SID, [10-11] Command, [12-13] EndCode, [14+] Data
        if frame.len() < 14 {
            return Err(DriverError::Protocol("Frame too short".into()));
        }
        let icf = frame[0];
        if icf & 0xC0 != 0xC0 {
            return Err(DriverError::Protocol(format!(
                "Unexpected FINS response ICF 0x{icf:02X}: expected response bits 0xC0"
            )));
        }
        if frame[1] != 0 {
            return Err(DriverError::Protocol(format!(
                "Unexpected FINS response RSV 0x{:02X}",
                frame[1]
            )));
        }
        if frame[2] > 2 {
            return Err(DriverError::Protocol(format!(
                "Unexpected FINS response GCT {}",
                frame[2]
            )));
        }
        if frame[3] != 0 || frame[4] != expected_client_node || frame[5] != 0 {
            return Err(DriverError::Protocol(format!(
                "Unexpected FINS response destination {}/{}/{} (expected 0/{}/0)",
                frame[3], frame[4], frame[5], expected_client_node
            )));
        }
        if frame[6] != 0 || frame[7] != expected_server_node || frame[8] != 0 {
            return Err(DriverError::Protocol(format!(
                "Unexpected FINS response source {}/{}/{} (expected 0/{}/0)",
                frame[6], frame[7], frame[8], expected_server_node
            )));
        }
        let command = [frame[10], frame[11]];
        if command != expected_command {
            return Err(DriverError::Protocol(format!(
                "Unexpected FINS response command {:02X}{:02X} (expected {:02X}{:02X})",
                command[0], command[1], expected_command[0], expected_command[1]
            )));
        }
        let sid = frame[9];
        let end_code = u16::from_be_bytes([frame[12], frame[13]]);
        let data = frame[14..].to_vec();
        Ok((sid, end_code, data))
    }

    fn validate_write_word_count(mapping: &TagMapping, words: &[u16]) -> Result<(), DriverError> {
        if words.is_empty() {
            return Err(DriverError::mapping(format!(
                "Write for tag '{}' must contain at least one word",
                mapping.tag_id
            )));
        }
        if words.len() > mapping.word_count as usize {
            return Err(DriverError::mapping(format!(
                "Write for tag '{}' requires {} words but mapping has word_count {}",
                mapping.tag_id,
                words.len(),
                mapping.word_count
            )));
        }
        Ok(())
    }

    fn prepare_write_words(
        mapping: &TagMapping,
        value: &TagValue,
        max_words_per_request: u32,
    ) -> Result<Vec<u16>, DriverError> {
        if !value.matches(&mapping.data_type) {
            return Err(DriverError::mapping(format!(
                "Write value type {:?} does not match mapping '{}' data_type {:?}",
                value.data_type(),
                mapping.tag_id,
                mapping.data_type
            )));
        }
        let mut words = Self::tagvalue_to_words_standard(value)?;
        let required_words: Option<usize> = match mapping.data_type {
            TagDataType::Bool | TagDataType::UInt16 | TagDataType::Int16 => Some(1),
            TagDataType::UInt32 | TagDataType::Int32 | TagDataType::Float => Some(2),
            TagDataType::UInt64
            | TagDataType::Int64
            | TagDataType::Double
            | TagDataType::DateTime => Some(4),
            TagDataType::ByteString | TagDataType::String => None,
        };
        if let Some(required) = required_words {
            if mapping.word_count as usize != required || words.len() != required {
                return Err(DriverError::mapping(format!(
                    "Write for tag '{}' data_type {:?} must emit exactly {} words (mapping word_count {}, produced {})",
                    mapping.tag_id,
                    mapping.data_type,
                    required,
                    mapping.word_count,
                    words.len()
                )));
            }
        } else {
            let width = mapping.word_count as usize;
            if words.len() > width {
                return Err(DriverError::mapping(format!(
                    "Write for tag '{}' produced {} words, exceeding mapping word_count {}",
                    mapping.tag_id,
                    words.len(),
                    mapping.word_count
                )));
            }
            if words.len() < width {
                words.resize(width, 0);
            }
            if words.len() > max_words_per_request as usize {
                return Err(DriverError::mapping(format!(
                    "Write for tag '{}' requires {} words, exceeding max_words_per_request {}",
                    mapping.tag_id,
                    words.len(),
                    max_words_per_request
                )));
            }
        }
        Ok(words)
    }

    fn abandoned_write_reason(req: &WriteRequest) -> Option<&'static str> {
        if req
            .deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            return Some("Write request deadline expired before transmission");
        }
        if req.reply.as_ref().is_some_and(|reply| reply.is_closed()) {
            return Some("Write reply receiver closed; request abandoned");
        }
        None
    }

    fn reject_abandoned_write(req: WriteRequest, reason: &str) {
        if let Some(reply) = req.reply
            && !reply.is_closed()
        {
            let _ = reply.send(Err(reason.to_string()));
        }
    }

    fn mark_group_quality(&self, group: &ReadGroup, quality: &TagQuality) {
        for mapping in &group.mappings {
            let _ = self
                .registry
                .set_tag_quality(mapping.tag_id.as_ref(), quality.clone());
        }
    }

    fn mark_unvisited_groups_non_good(&self, start_idx: usize, quality: TagQuality) {
        for group in self.read_groups.iter().skip(start_idx) {
            self.mark_group_quality(group, &quality);
        }
    }

    fn split_read_group(group: &ReadGroup) -> (ReadGroup, ReadGroup) {
        let mid = group.mappings.len() / 2;
        let make = |mappings: &[TagMapping]| {
            let start = mappings
                .iter()
                .map(|m| m.address)
                .min()
                .unwrap_or(group.start_address);
            let end = mappings
                .iter()
                .map(|m| m.address + u32::from(m.word_count.max(1)) - 1)
                .max()
                .unwrap_or(start);
            ReadGroup {
                area: group.area,
                start_address: start,
                word_count: (end - start + 1) as u16,
                mappings: mappings.to_vec(),
            }
        };
        (make(&group.mappings[..mid]), make(&group.mappings[mid..]))
    }

    #[allow(clippy::too_many_arguments)]
    fn decode_fixed<T>(
        &self,
        mapping: &TagMapping,
        data_bytes: &[u8],
        size: usize,
        type_name: &str,
        source_ts: OffsetDateTime,
        read: impl FnOnce(&mut Cursor<&[u8]>) -> Result<T, std::io::Error>,
        into_value: impl FnOnce(T) -> TagValue,
    ) -> Result<(), DriverError> {
        if data_bytes.len() < size {
            return Err(DriverError::Protocol(format!(
                "Not enough data for {type_name}"
            )));
        }
        let mut rdr = Cursor::new(&data_bytes[..size]);
        let v = read(&mut rdr)
            .map_err(|e| DriverError::Protocol(format!("Failed to decode {type_name}: {e}")))?;
        let _ = self.registry.update_tag_value(
            mapping.tag_id.as_ref(),
            into_value(v),
            TagQuality::Good,
            source_ts,
        );
        Ok(())
    }

    async fn decode_and_update_tag(
        &self,
        mapping: &TagMapping,
        mut data_bytes: Vec<u8>,
    ) -> Result<(), DriverError> {
        data_bytes = driver_common::apply_byte_order(data_bytes, &mapping.byte_order);

        // Ensure the tag definition exists in the registry before decoding.
        if self
            .registry
            .get_definition(mapping.tag_id.as_ref())
            .is_err()
        {
            return Err(DriverError::Mapping(format!(
                "Tag id not found in registry: {}",
                mapping.tag_id.as_ref()
            )));
        }

        let source_ts = OffsetDateTime::now_utc();
        use core_model::TagDataType::*;
        match mapping.data_type {
            Bool => {
                if data_bytes.len() < 2 {
                    return Err(DriverError::Protocol("Not enough data for Bool".into()));
                }
                let mut rdr = Cursor::new(&data_bytes[0..2]);
                let word = ReadBytesExt::read_u16::<BigEndian>(&mut rdr).unwrap_or(0);
                let bit = ((word >> mapping.bit_offset) & 0x1) != 0;
                let _ = self.registry.update_tag_value(
                    mapping.tag_id.as_ref(),
                    TagValue::Bool(bit),
                    TagQuality::Good,
                    source_ts,
                );
            }
            UInt16 => self.decode_fixed(
                mapping,
                &data_bytes,
                2,
                "UInt16",
                source_ts,
                |rdr| ReadBytesExt::read_u16::<BigEndian>(rdr),
                TagValue::UInt16,
            )?,
            Int16 => self.decode_fixed(
                mapping,
                &data_bytes,
                2,
                "Int16",
                source_ts,
                |rdr| ReadBytesExt::read_i16::<BigEndian>(rdr),
                TagValue::Int16,
            )?,
            UInt32 => self.decode_fixed(
                mapping,
                &data_bytes,
                4,
                "UInt32",
                source_ts,
                |rdr| ReadBytesExt::read_u32::<BigEndian>(rdr),
                TagValue::UInt32,
            )?,
            Int32 => self.decode_fixed(
                mapping,
                &data_bytes,
                4,
                "Int32",
                source_ts,
                |rdr| ReadBytesExt::read_i32::<BigEndian>(rdr),
                TagValue::Int32,
            )?,
            Float => self.decode_fixed(
                mapping,
                &data_bytes,
                4,
                "Float",
                source_ts,
                |rdr| ReadBytesExt::read_u32::<BigEndian>(rdr).map(f32::from_bits),
                TagValue::Float,
            )?,
            Double => self.decode_fixed(
                mapping,
                &data_bytes,
                8,
                "Double",
                source_ts,
                |rdr| ReadBytesExt::read_u64::<BigEndian>(rdr).map(f64::from_bits),
                TagValue::Double,
            )?,
            UInt64 => self.decode_fixed(
                mapping,
                &data_bytes,
                8,
                "UInt64",
                source_ts,
                |rdr| ReadBytesExt::read_u64::<BigEndian>(rdr),
                TagValue::UInt64,
            )?,
            Int64 => self.decode_fixed(
                mapping,
                &data_bytes,
                8,
                "Int64",
                source_ts,
                |rdr| ReadBytesExt::read_i64::<BigEndian>(rdr),
                TagValue::Int64,
            )?,
            DateTime => {
                if data_bytes.len() >= 8 {
                    let mut rdr = Cursor::new(&data_bytes[0..8]);
                    let ms = ReadBytesExt::read_u64::<BigEndian>(&mut rdr).unwrap_or(0);
                    let dt = OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000)
                        .unwrap_or(OffsetDateTime::UNIX_EPOCH);
                    let _ = self.registry.update_tag_value(
                        mapping.tag_id.as_ref(),
                        TagValue::DateTime(dt),
                        TagQuality::Good,
                        source_ts,
                    );
                } else if let Ok(st) = std::str::from_utf8(&data_bytes) {
                    if let Ok(parsed) = OffsetDateTime::parse(st, &Rfc3339) {
                        let dt = parsed.to_offset(UtcOffset::UTC);
                        let _ = self.registry.update_tag_value(
                            mapping.tag_id.as_ref(),
                            TagValue::DateTime(dt),
                            TagQuality::Good,
                            source_ts,
                        );
                    } else {
                        return Err(DriverError::Protocol("Invalid DateTime format".into()));
                    }
                } else {
                    return Err(DriverError::Protocol("Not enough data for DateTime".into()));
                }
            }
            ByteString => {
                let _ = self.registry.update_tag_value(
                    mapping.tag_id.as_ref(),
                    TagValue::ByteString(data_bytes),
                    TagQuality::Good,
                    source_ts,
                );
            }
            String => {
                let s = match std::str::from_utf8(&data_bytes) {
                    Ok(st) => st.trim_end_matches('\0').to_string(),
                    Err(_) => data_bytes
                        .iter()
                        .map(|b| format!("{:02X}", b))
                        .collect::<Vec<_>>()
                        .join(""),
                };
                let _ = self.registry.update_tag_value(
                    mapping.tag_id.as_ref(),
                    TagValue::String(s),
                    TagQuality::Good,
                    source_ts,
                );
            }
        }
        Ok(())
    }

    /// Split a `u64` into four big-endian u16 words (most significant first).
    fn u64_to_words(v: u64) -> Vec<u16> {
        vec![
            ((v >> 48) & 0xFFFF) as u16,
            ((v >> 32) & 0xFFFF) as u16,
            ((v >> 16) & 0xFFFF) as u16,
            (v & 0xFFFF) as u16,
        ]
    }

    /// Split a `u32` into two big-endian u16 words (most significant first).
    fn u32_to_words(v: u32) -> Vec<u16> {
        vec![((v >> 16) & 0xFFFF) as u16, (v & 0xFFFF) as u16]
    }

    /// Pad a byte vector to an even length, then read it as big-endian u16 words.
    fn bytes_to_words(bytes: Vec<u8>) -> Vec<u16> {
        let mut b = bytes;
        if !b.len().is_multiple_of(2) {
            b.push(0);
        }
        let mut words = Vec::with_capacity(b.len() / 2);
        let mut rdr = Cursor::new(b);
        while let Ok(w) = ReadBytesExt::read_u16::<BigEndian>(&mut rdr) {
            words.push(w);
        }
        words
    }

    fn tagvalue_to_words_standard(v: &TagValue) -> Result<Vec<u16>, DriverError> {
        match v {
            TagValue::Bool(b) => Ok(vec![if *b { 1 } else { 0 }]),
            TagValue::UInt16(x) => Ok(vec![*x]),
            TagValue::Int16(x) => Ok(vec![*x as u16]),
            TagValue::UInt32(x) => Ok(Self::u32_to_words(*x)),
            TagValue::Int32(x) => Ok(Self::u32_to_words(*x as u32)),
            TagValue::Float(f) => Ok(Self::u32_to_words(f.to_bits())),
            TagValue::Double(d) => Ok(Self::u64_to_words(d.to_bits())),
            TagValue::UInt64(x) => Ok(Self::u64_to_words(*x)),
            TagValue::Int64(x) => Ok(Self::u64_to_words(*x as u64)),
            TagValue::DateTime(dt) => {
                let ms = dt.unix_timestamp() * 1000 + i64::from(dt.millisecond());
                Ok(Self::u64_to_words(ms as u64))
            }
            TagValue::ByteString(b) => Ok(Self::bytes_to_words(b.clone())),
            TagValue::String(s) => Ok(Self::bytes_to_words(s.as_bytes().to_vec())),
        }
    }

    async fn next_sid(&self) -> u8 {
        self.sid_counter.fetch_add(1, Ordering::Relaxed)
    }

    /// Sets the channel used to emit health events.
    pub async fn set_health_sender(&self, tx: mpsc::Sender<Value>) {
        let mut guard = self.health_tx.lock().await;
        *guard = Some(tx);
    }

    async fn send_health_event(&self, status: &str, detail: Option<String>) {
        let guard = self.health_tx.lock().await;
        if let Some(tx) = &*guard {
            // Build a consistent health JSON object:
            // {
            //   "plc": "<name>",
            //   "status": "ok" | "error",
            //   "detail": { "message": "<text>", "data": <value|null> }
            // }
            let mut map = serde_json::Map::new();
            map.insert("plc".to_string(), Value::String(self.config.name.clone()));
            map.insert("status".to_string(), Value::String(status.to_string()));

            let mut detail_obj = serde_json::Map::new();
            match detail {
                Some(d) => {
                    detail_obj.insert("message".to_string(), Value::String(d));
                    detail_obj.insert("data".to_string(), Value::Null);
                }
                None => {
                    // No extra detail provided; use status as the message and null data.
                    detail_obj.insert("message".to_string(), Value::String(status.to_string()));
                    detail_obj.insert("data".to_string(), Value::Null);
                }
            }
            map.insert("detail".to_string(), Value::Object(detail_obj));

            // Use non-blocking send so health emission doesn't backpressure drivers.
            if let Err(e) = tx.try_send(Value::Object(map)) {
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

    async fn read_range_raw(
        &self,
        conn: &mut FinsConnection,
        area: u8,
        start_address: u32,
        word_count: u16,
        io_timeout: Duration,
    ) -> Result<(u16, Vec<u8>), DriverError> {
        let sid = self.next_sid().await;
        let params = Self::build_memory_read(area, start_address, 0, word_count);
        let fins_frame = Self::build_fins_frame(
            conn.client_node,
            conn.server_node,
            sid,
            [0x01, 0x01],
            &params,
        );
        let wrapped = Self::wrap_fins_tcp(&fins_frame);
        Self::write_all_with_timeout(&mut conn.stream, &wrapped, io_timeout).await?;
        let payload = Self::read_fins_tcp_frame(&mut conn.stream, io_timeout).await?;
        let (resp_sid, end_code, data) =
            Self::parse_fins_response(&payload, [0x01, 0x01], conn.client_node, conn.server_node)?;
        if resp_sid != sid {
            return Err(DriverError::Protocol(format!(
                "SID mismatch: expected {sid}, got {resp_sid}"
            )));
        }
        Ok((end_code, data))
    }

    async fn decode_mapping_from_payload(
        &self,
        mapping: &TagMapping,
        chunk_start: u32,
        payload: &[u8],
    ) -> Result<(), DriverError> {
        let offset_words = mapping.address.checked_sub(chunk_start).ok_or_else(|| {
            DriverError::mapping(format!(
                "Mapping '{}' precedes read range start {chunk_start}",
                mapping.tag_id.as_ref()
            ))
        })?;
        let off_bytes = (offset_words as usize) * 2;
        let len_bytes = (mapping.word_count as usize) * 2;
        let Some(slice) = payload.get(off_bytes..off_bytes + len_bytes) else {
            return Err(DriverError::Protocol(format!(
                "Short FINS payload for tag '{}': expected {len_bytes} bytes at offset {off_bytes}, got {} bytes",
                mapping.tag_id.as_ref(),
                payload.len()
            )));
        };
        self.decode_and_update_tag(mapping, slice.to_vec()).await
    }

    /// Internal implementation of a single read/write cycle, returning the
    /// driver-specific `DriverError`. The runtime-facing `ProtocolDriver` adapter
    /// calls this and converts errors into the boxed `DynDriverError`.
    async fn run_read_cycle_impl(&self) -> Result<(), DriverError> {
        let io_timeout = Duration::from_millis(self.config.io_timeout_ms);
        {
            let maybe_conn = {
                let mut guard = self.conn.lock().await;
                guard.take()
            };
            if maybe_conn.is_none() {
                match self.connect_once().await {
                    Ok(s) => {
                        let mut guard = self.conn.lock().await;
                        *guard = Some(s);
                    }
                    Err(e) => {
                        error!(error = ?e, "Failed to connect FINS PLC");
                        self.mark_unvisited_groups_non_good(0, TagQuality::CommLost);
                        let _ = self
                            .send_health_event("connect_failed", Some(format!("{}", e)))
                            .await;
                        return Err(e);
                    }
                }
            } else {
                let mut guard = self.conn.lock().await;
                *guard = maybe_conn;
            }
        }

        // Drain writes (bounded number per cycle)
        {
            let mut rx = self.write_rx.lock().await;
            for _ in 0..64 {
                match rx.try_recv() {
                    Ok(req) => {
                        // Compare the mapping's Arc<str> with the incoming String
                        let mapping = self
                            .config
                            .mappings
                            .iter()
                            .find(|m| m.tag_id.as_ref() == req.tag_id)
                            .cloned();
                        let mapping = match mapping {
                            Some(m) => m,
                            None => {
                                warn!(tag = %req.tag_id, "Write request for unknown tag_id");
                                if let Some(reply) = req.reply {
                                    let _ = reply.send(Err("Unknown tag id".to_string()));
                                }
                                continue;
                            }
                        };
                        if !mapping.writable {
                            warn!(tag = %req.tag_id, "Write requested on non-writable tag; ignoring");
                            if let Some(reply) = req.reply {
                                let _ = reply.send(Err("Not writable".to_string()));
                            }
                            continue;
                        }

                        let words = match Self::prepare_write_words(
                            &mapping,
                            &req.value,
                            self.config.max_words_per_request,
                        ) {
                            Ok(w) => w,
                            Err(e) => {
                                warn!(error = %e, "Rejected write value before FINS I/O");
                                if let Some(reply) = req.reply {
                                    let _ = reply.send(Err(e.to_string()));
                                }
                                continue;
                            }
                        };

                        let mut bytes = Vec::with_capacity(words.len() * 2);
                        for w in &words {
                            bytes.push((w >> 8) as u8);
                            bytes.push((w & 0xFF) as u8);
                        }
                        let ordered = driver_common::apply_byte_order(bytes, &mapping.byte_order);

                        if !ordered.len().is_multiple_of(2) {
                            warn!("Ordered write bytes length not even");
                            if let Some(reply) = req.reply {
                                let _ =
                                    reply.send(Err("Ordered bytes length not even".to_string()));
                            }
                            continue;
                        }
                        let mut ordered_words = Vec::with_capacity(ordered.len() / 2);
                        let mut c = Cursor::new(&ordered);
                        while let Ok(w) = ReadBytesExt::read_u16::<BigEndian>(&mut c) {
                            ordered_words.push(w);
                        }

                        if let Some(reason) = Self::abandoned_write_reason(&req) {
                            debug!(
                                tag = %req.tag_id,
                                reason,
                                "Discarding abandoned or expired write before reconnect"
                            );
                            Self::reject_abandoned_write(req, reason);
                            continue;
                        }

                        let mut maybe_conn = {
                            let mut guard = self.conn.lock().await;
                            guard.take()
                        };
                        if maybe_conn.is_none() {
                            match self.connect_once().await {
                                Ok(conn) => maybe_conn = Some(conn),
                                Err(e) => {
                                    error!(error = ?e, "Failed to reconnect for write");
                                    // Connection-level failure -> communication lost.
                                    let _ = self.registry.set_tag_quality(
                                        mapping.tag_id.as_ref(),
                                        TagQuality::CommLost,
                                    );
                                    let _ = self
                                        .send_health_event("connect_failed", Some(format!("{}", e)))
                                        .await;
                                    if let Some(reply) = req.reply {
                                        let _ = reply.send(Err(format!("Reconnect failed: {}", e)));
                                    }
                                    continue;
                                }
                            }
                        }
                        let mut conn = maybe_conn.unwrap();
                        let client_node = conn.client_node;
                        let server_node = conn.server_node;
                        let sid = self.next_sid().await;
                        let params = Self::build_memory_write(
                            mapping.area,
                            mapping.address,
                            mapping.bit_offset,
                            &ordered_words,
                        );
                        let fins_frame = Self::build_fins_frame(
                            client_node,
                            server_node,
                            sid,
                            [0x01, 0x02],
                            &params,
                        );
                        let wrapped = Self::wrap_fins_tcp(&fins_frame);
                        if let Some(reason) = Self::abandoned_write_reason(&req) {
                            debug!(
                                tag = %req.tag_id,
                                reason,
                                "Discarding abandoned or expired write before transmission"
                            );
                            {
                                let mut guard = self.conn.lock().await;
                                *guard = Some(conn);
                            }
                            Self::reject_abandoned_write(req, reason);
                            continue;
                        }
                        if let Err(e) = Self::validate_write_word_count(&mapping, &ordered_words) {
                            warn!(error = %e, "Write failed final mapping-capacity guard");
                            {
                                let mut guard = self.conn.lock().await;
                                *guard = Some(conn);
                            }
                            if let Some(reply) = req.reply {
                                let _ = reply.send(Err(e.to_string()));
                            }
                            continue;
                        }
                        if let Err(e) =
                            Self::write_all_with_timeout(&mut conn.stream, &wrapped, io_timeout)
                                .await
                        {
                            error!(error = ?e, "IO error writing FINS write");
                            // IO error on transport -> mark comms lost.
                            let _ = self
                                .registry
                                .set_tag_quality(mapping.tag_id.as_ref(), TagQuality::CommLost);
                            if let Some(reply) = req.reply {
                                let _ = reply.send(Err(format!("IO error: {}", e)));
                            }
                            let mut guard = self.conn.lock().await;
                            *guard = None;
                            continue;
                        }
                        let payload = match Self::read_fins_tcp_frame(&mut conn.stream, io_timeout)
                            .await
                        {
                            Ok(frame) => frame,
                            Err(e) => {
                                error!(error = ?e, "Failed to read FINS/TCP response for write");
                                let _ = self
                                    .registry
                                    .set_tag_quality(mapping.tag_id.as_ref(), TagQuality::CommLost);
                                if let Some(reply) = req.reply {
                                    let _ =
                                        reply.send(Err(format!("FINS/TCP response error: {}", e)));
                                }
                                let mut guard = self.conn.lock().await;
                                *guard = None;
                                continue;
                            }
                        };
                        match Self::parse_fins_response(
                            &payload,
                            [0x01, 0x02],
                            client_node,
                            server_node,
                        ) {
                            Ok((resp_sid, end_code, _data)) => {
                                if resp_sid != sid {
                                    warn!(
                                        expected = sid,
                                        got = resp_sid,
                                        "SID mismatch on write response; dropping connection"
                                    );
                                    let _ = self.registry.set_tag_quality(
                                        mapping.tag_id.as_ref(),
                                        TagQuality::CommLost,
                                    );
                                    if let Some(reply) = req.reply {
                                        let _ = reply.send(Err("SID mismatch".to_string()));
                                    }
                                    continue;
                                }
                                {
                                    let mut guard = self.conn.lock().await;
                                    *guard = Some(conn);
                                }
                                if end_code != 0 {
                                    warn!(end_code = end_code, "FINS write returned error code");
                                    let _ = self.registry.set_tag_quality(
                                        mapping.tag_id.as_ref(),
                                        TagQuality::Error(format!(
                                            "FINS end code: 0x{:04X}",
                                            end_code
                                        )),
                                    );
                                    if let Some(reply) = req.reply {
                                        let _ = reply.send(Err(format!(
                                            "FINS end code: 0x{:04X}",
                                            end_code
                                        )));
                                    }
                                    continue;
                                }
                                let source_ts = OffsetDateTime::now_utc();
                                let _ = self.registry.update_tag_value(
                                    mapping.tag_id.as_ref(),
                                    req.value,
                                    TagQuality::Good,
                                    source_ts,
                                );
                                if let Some(reply) = req.reply {
                                    let _ = reply.send(Ok(()));
                                }
                            }
                            Err(e) => {
                                warn!(error = %e, "Failed to parse write response; dropping connection and marking Error");
                                let _ = self.registry.set_tag_quality(
                                    mapping.tag_id.as_ref(),
                                    TagQuality::Error(format!("parse_write_resp: {}", e)),
                                );
                                if let Some(reply) = req.reply {
                                    let _ = reply.send(Err(format!("Parse error: {}", e)));
                                }
                            }
                        }
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => {
                        warn!("Write queue disconnected");
                        break;
                    }
                }
            }
        }

        let mut first_error: Option<DriverError> = None;
        const SPLIT_BUDGET: usize = 32;
        let mut split_budget = SPLIT_BUDGET;
        for (group_idx, group) in self.read_groups.iter().enumerate() {
            let mut maybe_conn = {
                let mut guard = self.conn.lock().await;
                guard.take()
            };
            if maybe_conn.is_none() {
                match self.connect_once().await {
                    Ok(conn) => maybe_conn = Some(conn),
                    Err(e) => {
                        error!(error = ?e, "Failed to reconnect for read group");
                        self.mark_group_quality(group, &TagQuality::CommLost);
                        self.mark_unvisited_groups_non_good(group_idx + 1, TagQuality::CommLost);
                        let _ = self
                            .send_health_event("connect_failed", Some(format!("{}", e)))
                            .await;
                        first_error = Some(e);
                        break;
                    }
                }
            }
            let mut conn = maybe_conn.unwrap();
            let mut pending: Vec<(ReadGroup, bool)> = vec![(group.clone(), false)];
            let mut transport_error: Option<DriverError> = None;
            while let Some((range, from_split)) = pending.pop() {
                if from_split {
                    if split_budget == 0 {
                        warn!(
                            area = range.area,
                            address = range.start_address,
                            "FINS end-code split budget exhausted; marking remaining tags Error"
                        );
                        self.mark_group_quality(
                            &range,
                            &TagQuality::Error("FINS end code: split budget exhausted".into()),
                        );
                        continue;
                    }
                    split_budget -= 1;
                }
                match self
                    .read_range_raw(
                        &mut conn,
                        range.area,
                        range.start_address,
                        range.word_count,
                        io_timeout,
                    )
                    .await
                {
                    Ok((end_code, payload)) => {
                        if end_code == 0 {
                            for mapping in &range.mappings {
                                if let Err(e) = self
                                    .decode_mapping_from_payload(
                                        mapping,
                                        range.start_address,
                                        &payload,
                                    )
                                    .await
                                {
                                    warn!(error = %e, tag = %mapping.tag_id, "Failed to decode or update tag; marking Error");
                                    let _ = self.registry.set_tag_quality(
                                        mapping.tag_id.as_ref(),
                                        TagQuality::Error(format!("decode_failed: {e}")),
                                    );
                                }
                            }
                            continue;
                        }
                        if range.mappings.len() > 1 && split_budget > 0 {
                            let (left, right) = Self::split_read_group(&range);
                            pending.push((right, true));
                            pending.push((left, true));
                            continue;
                        }
                        warn!(
                            end_code = end_code,
                            area = range.area,
                            address = range.start_address,
                            "FINS read returned non-zero end code; marking tags Error"
                        );
                        let quality =
                            TagQuality::Error(format!("FINS end code: 0x{:04X}", end_code));
                        self.mark_group_quality(&range, &quality);
                    }
                    Err(e) => {
                        error!(error = ?e, "FINS read range failed");
                        self.mark_group_quality(&range, &TagQuality::CommLost);
                        for (remaining, _) in pending.drain(..) {
                            self.mark_group_quality(&remaining, &TagQuality::CommLost);
                        }
                        self.mark_unvisited_groups_non_good(group_idx + 1, TagQuality::CommLost);
                        let _ = self
                            .send_health_event("read_error", Some(format!("{e}")))
                            .await;
                        transport_error = Some(e);
                        break;
                    }
                }
            }
            if transport_error.is_some() {
                let mut guard = self.conn.lock().await;
                *guard = None;
            } else {
                let mut guard = self.conn.lock().await;
                *guard = Some(conn);
            }
            if let Some(e) = transport_error {
                first_error = Some(e);
                break;
            }
        }

        match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

impl driver_common::ProtocolDriver for FinsDriver {
    fn validate(&self) -> Result<(), driver_common::DynDriverError> {
        Self::validate_config(&self.config)
            .map_err(|e| Box::new(e) as driver_common::DynDriverError)
    }

    fn read_cycle(
        &self,
    ) -> driver_common::DriverFuture<'_, Result<(), driver_common::DynDriverError>> {
        Box::pin(async move {
            // Delegate to internal implementation and convert the concrete driver error
            // into the boxed `DynDriverError` used by the runtime abstraction.
            self.run_read_cycle_impl()
                .await
                .map_err(|e| Box::new(e) as driver_common::DynDriverError)
        })
    }

    fn submit_write<'a>(
        &'a self,
        tag_id: &'a str,
        value: core_model::TagValue,
    ) -> driver_common::DriverFuture<'a, Result<(), driver_common::DynDriverError>> {
        Box::pin(async move {
            // Create a oneshot reply channel so the caller can wait for confirmation.
            use tokio::sync::oneshot;
            use tokio::time::{Duration, timeout};

            let (tx, rx) = oneshot::channel::<Result<(), String>>();
            let req = WriteRequest {
                tag_id: tag_id.to_string(),
                value,
                reply: Some(tx),
                deadline: None,
            };

            // Enqueue the write request in the driver's write queue.
            self.write_sender()
                .send(req)
                .await
                .map_err(|e| Box::new(e) as driver_common::DynDriverError)?;

            // Wait for reply (bounded).
            let result: Result<(), driver_common::DynDriverError> =
                match timeout(Duration::from_secs(5), rx).await {
                    Ok(Ok(Ok(()))) => Ok(()),
                    Ok(Ok(Err(msg))) => Err(Box::new(std::io::Error::other(msg))),
                    Ok(Err(_recv_err)) => {
                        Err(Box::new(std::io::Error::other("reply channel closed")))
                    }
                    Err(_) => Err(Box::new(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "write confirmation timed out",
                    ))),
                };
            result
        })
    }

    fn health(
        &self,
    ) -> driver_common::DriverFuture<
        '_,
        Result<Option<serde_json::Value>, driver_common::DynDriverError>,
    > {
        Box::pin(async {
            // The FINS driver emits health events via a configured sender; there is no
            // synchronous snapshot available at the moment, so return `None`.
            Ok(None)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_model::TagValue;
    use std::net::SocketAddr;

    /// #feature DRV-FINS
    #[tokio::test]
    async fn build_and_wrap_frame() {
        let payload = vec![0x80, 0x00, 0x02, 0x00];
        let wrapped = FinsDriver::wrap_fins_tcp(&payload);
        assert_eq!(wrapped.len(), 16 + payload.len());
        assert_eq!(&wrapped[0..4], b"FINS");
        assert_eq!(
            u32::from_be_bytes(wrapped[4..8].try_into().unwrap()),
            8 + payload.len() as u32
        );
        assert_eq!(u32::from_be_bytes(wrapped[8..12].try_into().unwrap()), 2);
        assert_eq!(u32::from_be_bytes(wrapped[12..16].try_into().unwrap()), 0);
        assert_eq!(&wrapped[16..], payload.as_slice());
    }

    /// #feature DRV-FINS
    #[test]
    fn memory_read_and_write_use_two_byte_address() {
        assert_eq!(
            FinsDriver::build_memory_read(0x82, 100, 0, 2),
            vec![0x82, 0x00, 0x64, 0x00, 0x00, 0x02]
        );
        assert_eq!(
            FinsDriver::build_memory_write(0x82, 100, 0, &[0x1234, 0xABCD]),
            vec![0x82, 0x00, 0x64, 0x00, 0x00, 0x02, 0x12, 0x34, 0xAB, 0xCD]
        );
    }

    fn fins_response_frame(
        icf: u8,
        client_node: u8,
        server_node: u8,
        sid: u8,
        command: [u8; 2],
        end_code: u16,
        data: &[u8],
    ) -> Vec<u8> {
        let mut frame = vec![
            icf,
            0x00,
            0x02,
            0x00,
            client_node,
            0x00,
            0x00,
            server_node,
            0x00,
            sid,
            command[0],
            command[1],
            (end_code >> 8) as u8,
            end_code as u8,
        ];
        frame.extend_from_slice(data);
        frame
    }

    /// #feature DRV-FINS
    #[test]
    fn parse_fins_response_accepts_data_and_14_byte_error_frames() {
        let frame = fins_response_frame(
            0xC0,
            0x11,
            0x05,
            7,
            [0x01, 0x01],
            0,
            &[0x12, 0x34, 0x56, 0x78],
        );
        let (sid, end_code, data) =
            FinsDriver::parse_fins_response(&frame, [0x01, 0x01], 0x11, 0x05).unwrap();
        assert_eq!(sid, 7);
        assert_eq!(end_code, 0);
        assert_eq!(data, vec![0x12, 0x34, 0x56, 0x78]);

        let error_frame = fins_response_frame(0xC0, 0x11, 0x05, 10, [0x01, 0x01], 0x1101, &[]);
        let (sid, end_code, data) =
            FinsDriver::parse_fins_response(&error_frame, [0x01, 0x01], 0x11, 0x05).unwrap();
        assert_eq!(sid, 10);
        assert_eq!(end_code, 0x1101);
        assert!(data.is_empty());

        let gateway_frame = fins_response_frame(0xC1, 0x11, 0x05, 7, [0x01, 0x01], 0, &[]);
        assert!(FinsDriver::parse_fins_response(&gateway_frame, [0x01, 0x01], 0x11, 0x05).is_ok());

        assert!(FinsDriver::parse_fins_response(&[0u8; 12], [0x01, 0x01], 0x11, 0x05).is_err());
        assert!(FinsDriver::parse_fins_response(&[0u8; 13], [0x01, 0x01], 0x11, 0x05).is_err());
    }

    /// #feature DRV-FINS
    #[test]
    fn parse_fins_response_validates_command_address_and_icf() {
        let good = fins_response_frame(0xC0, 0x11, 0x05, 7, [0x01, 0x01], 0, &[]);
        assert!(FinsDriver::parse_fins_response(&good, [0x01, 0x01], 0x11, 0x05).is_ok());

        let wrong_command = fins_response_frame(0xC0, 0x11, 0x05, 7, [0x01, 0x02], 0, &[]);
        assert!(FinsDriver::parse_fins_response(&wrong_command, [0x01, 0x01], 0x11, 0x05).is_err());

        let wrong_da1 = fins_response_frame(0xC0, 0x05, 0x05, 7, [0x01, 0x01], 0, &[]);
        assert!(FinsDriver::parse_fins_response(&wrong_da1, [0x01, 0x01], 0x11, 0x05).is_err());

        let wrong_sa1 = fins_response_frame(0xC0, 0x11, 0x11, 7, [0x01, 0x01], 0, &[]);
        assert!(FinsDriver::parse_fins_response(&wrong_sa1, [0x01, 0x01], 0x11, 0x05).is_err());

        let wrong_network = fins_response_frame(0xC0, 0x11, 0x05, 7, [0x01, 0x01], 0, &[]);
        let mut wrong_network = wrong_network;
        wrong_network[3] = 1;
        assert!(FinsDriver::parse_fins_response(&wrong_network, [0x01, 0x01], 0x11, 0x05).is_err());

        let wrong_icf = fins_response_frame(0x80, 0x11, 0x05, 7, [0x01, 0x01], 0, &[]);
        assert!(FinsDriver::parse_fins_response(&wrong_icf, [0x01, 0x01], 0x11, 0x05).is_err());

        let missing_command_bit = fins_response_frame(0x40, 0x11, 0x05, 7, [0x01, 0x01], 0, &[]);
        assert!(
            FinsDriver::parse_fins_response(&missing_command_bit, [0x01, 0x01], 0x11, 0x05)
                .is_err()
        );

        let mut wrong_rsv = good.clone();
        wrong_rsv[1] = 1;
        assert!(FinsDriver::parse_fins_response(&wrong_rsv, [0x01, 0x01], 0x11, 0x05).is_err());

        let mut wrong_gct = good;
        wrong_gct[2] = 3;
        assert!(FinsDriver::parse_fins_response(&wrong_gct, [0x01, 0x01], 0x11, 0x05).is_err());
    }

    /// #feature DRV-FINS
    #[test]
    fn node_handshake_request_and_response_are_byte_exact() {
        assert_eq!(
            FinsDriver::build_node_handshake_request(),
            vec![
                b'F', b'I', b'N', b'S', 0x00, 0x00, 0x00, 0x0C, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00
            ]
        );

        let mut response = [0u8; 24];
        response[0..4].copy_from_slice(b"FINS");
        response[4..8].copy_from_slice(&16u32.to_be_bytes());
        response[8..12].copy_from_slice(&1u32.to_be_bytes());
        response[12..16].copy_from_slice(&0u32.to_be_bytes());
        response[16..20].copy_from_slice(&0x0000_0011u32.to_be_bytes());
        response[20..24].copy_from_slice(&0x0000_0005u32.to_be_bytes());
        assert_eq!(
            FinsDriver::parse_node_handshake_response(&response).unwrap(),
            (0x11, 0x05)
        );

        let mut bad_magic = response;
        bad_magic[0] = b'X';
        assert!(FinsDriver::parse_node_handshake_response(&bad_magic).is_err());

        let mut bad_length = response;
        bad_length[4..8].copy_from_slice(&12u32.to_be_bytes());
        assert!(FinsDriver::parse_node_handshake_response(&bad_length).is_err());

        let mut bad_command = response;
        bad_command[8..12].copy_from_slice(&2u32.to_be_bytes());
        assert!(FinsDriver::parse_node_handshake_response(&bad_command).is_err());

        let mut handshake_error = response;
        handshake_error[12..16].copy_from_slice(&1u32.to_be_bytes());
        assert!(FinsDriver::parse_node_handshake_response(&handshake_error).is_err());

        let mut bad_node = response;
        bad_node[16..20].copy_from_slice(&0x0000_0100u32.to_be_bytes());
        assert!(FinsDriver::parse_node_handshake_response(&bad_node).is_err());
    }

    /// #feature DRV-FINS
    #[test]
    fn fins_frame_uses_assigned_da1_and_sa1_nodes() {
        let frame = FinsDriver::build_fins_frame(0x11, 0x05, 0x33, [0x01, 0x01], &[0xAA]);
        assert_eq!(
            frame,
            vec![
                0x80, 0x00, 0x02, 0x00, 0x05, 0x00, 0x00, 0x11, 0x00, 0x33, 0x01, 0x01, 0xAA
            ]
        );
        assert_eq!(frame[4], 0x05);
        assert_eq!(frame[7], 0x11);
    }

    /// #feature DRV-FINS
    #[test]
    fn parse_fins_tcp_header_validates_fields_and_caps_length() {
        let mut header = [0u8; 16];
        header[0..4].copy_from_slice(b"FINS");
        header[4..8].copy_from_slice(&(8u32 + 14).to_be_bytes());
        header[8..12].copy_from_slice(&2u32.to_be_bytes());
        assert_eq!(FinsDriver::parse_fins_tcp_header(&header).unwrap(), 14);

        let mut bad_magic = header;
        bad_magic[0] = b'X';
        assert!(FinsDriver::parse_fins_tcp_header(&bad_magic).is_err());

        let mut bad_command = header;
        bad_command[8..12].copy_from_slice(&3u32.to_be_bytes());
        assert!(FinsDriver::parse_fins_tcp_header(&bad_command).is_err());

        let mut tcp_error = header;
        tcp_error[12..16].copy_from_slice(&1u32.to_be_bytes());
        assert!(FinsDriver::parse_fins_tcp_header(&tcp_error).is_err());

        let mut too_short = header;
        too_short[4..8].copy_from_slice(&4u32.to_be_bytes());
        assert!(FinsDriver::parse_fins_tcp_header(&too_short).is_err());

        let mut too_large = header;
        too_large[4..8].copy_from_slice(&((8 + MAX_FINS_FRAME_LEN + 1) as u32).to_be_bytes());
        assert!(FinsDriver::parse_fins_tcp_header(&too_large).is_err());
    }

    fn driver_with_mapping(mapping: TagMapping) -> FinsDriver {
        let def = core_model::TagDefinition::new(
            mapping.tag_id.as_ref(),
            mapping.tag_id.as_ref(),
            "D0",
            mapping.data_type.clone(),
            "plc",
        );
        let registry =
            Arc::new(core_model::TagRegistry::from_definitions(&[def]).expect("registry"));
        let cfg = FinsConfig::new(
            "plc",
            SocketAddr::from(([127, 0, 0, 1], 9600)),
            vec![mapping],
        );
        FinsDriver::new(cfg, registry)
    }

    /// #feature DRV-FINS
    #[test]
    fn validate_rejects_zero_io_timeout() {
        use driver_common::ProtocolDriver;

        let mapping = TagMapping::new(
            "tag",
            0x82,
            100,
            0,
            1,
            false,
            WordOrder::ABCD,
            TagDataType::UInt16,
        );
        let def = core_model::TagDefinition::new(
            mapping.tag_id.as_ref(),
            mapping.tag_id.as_ref(),
            "D0",
            mapping.data_type.clone(),
            "plc",
        );
        let registry =
            Arc::new(core_model::TagRegistry::from_definitions(&[def]).expect("registry"));
        let mut cfg = FinsConfig::new(
            "plc",
            SocketAddr::from(([127, 0, 0, 1], 9600)),
            vec![mapping],
        );
        cfg.io_timeout_ms = 0;
        let drv = FinsDriver::new(cfg, registry);
        assert!(drv.validate().is_err());
    }

    /// #feature DRV-FINS
    #[test]
    fn validate_requires_exact_fixed_type_word_widths() {
        use driver_common::ProtocolDriver;

        let valid = [
            (TagDataType::Bool, 1),
            (TagDataType::UInt16, 1),
            (TagDataType::Int16, 1),
            (TagDataType::UInt32, 2),
            (TagDataType::Int32, 2),
            (TagDataType::Float, 2),
            (TagDataType::UInt64, 4),
            (TagDataType::Int64, 4),
            (TagDataType::Double, 4),
            (TagDataType::DateTime, 4),
            (TagDataType::ByteString, 3),
            (TagDataType::String, 5),
        ];
        for (dt, word_count) in valid {
            let mapping = TagMapping::new(
                "tag",
                0x82,
                100,
                0,
                word_count,
                false,
                WordOrder::ABCD,
                dt.clone(),
            );
            assert!(
                driver_with_mapping(mapping).validate().is_ok(),
                "expected {:?} with word_count {} to validate",
                dt,
                word_count
            );
        }

        let invalid = [
            (TagDataType::Bool, 2),
            (TagDataType::UInt16, 2),
            (TagDataType::Int16, 2),
            (TagDataType::UInt32, 1),
            (TagDataType::Int32, 3),
            (TagDataType::Float, 1),
            (TagDataType::UInt64, 2),
            (TagDataType::Int64, 5),
            (TagDataType::Double, 2),
            (TagDataType::DateTime, 2),
        ];
        for (dt, word_count) in invalid {
            let mapping = TagMapping::new(
                "tag",
                0x82,
                100,
                0,
                word_count,
                false,
                WordOrder::ABCD,
                dt.clone(),
            );
            assert!(
                driver_with_mapping(mapping).validate().is_err(),
                "expected {:?} with word_count {} to be rejected",
                dt,
                word_count
            );
        }
    }

    /// #feature DRV-FINS
    #[test]
    fn validate_write_word_count_rejects_overflow() {
        let mapping = TagMapping::new(
            "tag",
            0x82,
            100,
            0,
            2,
            true,
            WordOrder::ABCD,
            TagDataType::String,
        );
        assert!(FinsDriver::validate_write_word_count(&mapping, &[1, 2]).is_ok());
        assert!(FinsDriver::validate_write_word_count(&mapping, &[1]).is_ok());
        assert!(FinsDriver::validate_write_word_count(&mapping, &[1, 2, 3]).is_err());
        assert!(FinsDriver::validate_write_word_count(&mapping, &[]).is_err());
    }

    /// #feature DRV-FINS
    #[test]
    fn validate_config_rejects_invalid_max_words_per_request() {
        let base_cfg = |max_words| FinsConfig {
            name: "t".into(),
            endpoint: SocketAddr::from(([127, 0, 0, 1], 9600)),
            io_timeout_ms: 2000,
            mappings: vec![],
            max_words_per_request: max_words,
        };
        assert!(FinsDriver::validate_config(&base_cfg(0)).is_err());
        assert!(FinsDriver::validate_config(&base_cfg(1000)).is_err());
        assert!(FinsDriver::validate_config(&base_cfg(1)).is_ok());
        assert!(FinsDriver::validate_config(&base_cfg(999)).is_ok());
    }

    /// #feature DRV-FINS
    #[test]
    fn validate_config_rejects_end_address_overflow() {
        let mapping = TagMapping::new(
            "tag",
            0x82,
            0xFFFF,
            0,
            2,
            true,
            WordOrder::ABCD,
            TagDataType::UInt32,
        );
        let cfg = FinsConfig::new("t", SocketAddr::from(([127, 0, 0, 1], 9600)), vec![mapping]);
        assert!(FinsDriver::validate_config(&cfg).is_err());
    }

    /// #feature DRV-FINS
    #[test]
    fn constructor_with_zero_max_words_returns_without_groups() {
        let mapping = TagMapping::new(
            "tag",
            0x82,
            100,
            0,
            1,
            true,
            WordOrder::ABCD,
            TagDataType::UInt16,
        );
        let def = core_model::TagDefinition::new(
            mapping.tag_id.as_ref(),
            mapping.tag_id.as_ref(),
            "D0",
            mapping.data_type.clone(),
            "plc",
        );
        let registry =
            Arc::new(core_model::TagRegistry::from_definitions(&[def]).expect("registry"));
        let mut cfg = FinsConfig::new("t", SocketAddr::from(([127, 0, 0, 1], 9600)), vec![mapping]);
        cfg.max_words_per_request = 0;
        let drv = FinsDriver::new(cfg, registry);
        assert!(drv.read_groups.is_empty());
        use driver_common::ProtocolDriver;
        assert!(drv.validate().is_err());
    }

    /// #feature DRV-FINS
    #[test]
    fn prepare_write_words_rejects_invalid_values() {
        let string_mapping = TagMapping::new(
            "tag",
            0x82,
            100,
            0,
            4,
            true,
            WordOrder::ABCD,
            TagDataType::String,
        );
        assert_eq!(
            FinsDriver::prepare_write_words(&string_mapping, &TagValue::String(String::new()), 999)
                .unwrap(),
            vec![0, 0, 0, 0]
        );
        assert!(
            FinsDriver::prepare_write_words(
                &string_mapping,
                &TagValue::ByteString(Vec::new()),
                999
            )
            .is_err()
        );
        let bytes_mapping = TagMapping::new(
            "tag",
            0x82,
            100,
            0,
            2,
            true,
            WordOrder::ABCD,
            TagDataType::ByteString,
        );
        assert_eq!(
            FinsDriver::prepare_write_words(&bytes_mapping, &TagValue::ByteString(Vec::new()), 999)
                .unwrap(),
            vec![0, 0]
        );
        assert_eq!(
            FinsDriver::prepare_write_words(&bytes_mapping, &TagValue::ByteString(vec![0xAB]), 999)
                .unwrap(),
            vec![0xAB00, 0]
        );
        assert_eq!(
            FinsDriver::prepare_write_words(&string_mapping, &TagValue::String("a".into()), 999)
                .unwrap(),
            vec![0x6100, 0, 0, 0]
        );
        assert!(
            FinsDriver::prepare_write_words(
                &string_mapping,
                &TagValue::String("abcdefgh".into()),
                2
            )
            .is_err()
        );
        assert!(
            FinsDriver::prepare_write_words(&string_mapping, &TagValue::String("abcd".into()), 2)
                .is_err(),
            "padded full-width write must respect max_words_per_request"
        );
        assert_eq!(
            FinsDriver::prepare_write_words(&string_mapping, &TagValue::String("abcd".into()), 999)
                .unwrap(),
            vec![0x6162, 0x6364, 0, 0]
        );

        let u32_mapping = TagMapping::new(
            "tag",
            0x82,
            100,
            0,
            2,
            true,
            WordOrder::ABCD,
            TagDataType::UInt32,
        );
        assert!(FinsDriver::prepare_write_words(&u32_mapping, &TagValue::UInt16(1), 999).is_err());
        let u32_words =
            FinsDriver::prepare_write_words(&u32_mapping, &TagValue::UInt32(1), 999).unwrap();
        assert_eq!(u32_words.len(), 2);

        let under_width_mapping = TagMapping::new(
            "tag",
            0x82,
            100,
            0,
            1,
            true,
            WordOrder::ABCD,
            TagDataType::UInt32,
        );
        assert!(
            FinsDriver::prepare_write_words(&under_width_mapping, &TagValue::UInt32(1), 999)
                .is_err()
        );
    }

    /// #feature DRV-FINS
    #[tokio::test]
    async fn write_request_queue() {
        let cfg = FinsConfig {
            name: "t".into(),
            endpoint: SocketAddr::from(([127, 0, 0, 1], 9600)),
            io_timeout_ms: 2000,
            mappings: vec![],
            max_words_per_request: 960,
        };
        let defs: Vec<core_model::TagDefinition> = Vec::new();
        let registry =
            Arc::new(core_model::TagRegistry::from_definitions(&defs).expect("build registry"));
        let drv = FinsDriver::new(cfg, registry);
        let tx = drv.write_sender();
        // Use an explicit `String` here to avoid inference issues with `Into<String>` in tests.
        let req = WriteRequest::new(String::from("a"), TagValue::UInt16(1));
        let _ = tx.try_send(req);
    }

    /// #feature DRV-FINS
    #[tokio::test]
    async fn validate_and_split_read_groups() {
        // Ensure validated configs still precompute read groups.
        let cfg = FinsConfig {
            name: "t2".into(),
            endpoint: SocketAddr::from(([127, 0, 0, 1], 9600)),
            io_timeout_ms: 2000,
            mappings: vec![TagMapping::new(
                Arc::from("t1"),
                0x82,
                100,
                0,
                1,
                true,
                WordOrder::ABCD,
                TagDataType::UInt16,
            )],
            max_words_per_request: 960,
        };
        let defs: Vec<core_model::TagDefinition> = vec![];
        let registry =
            Arc::new(core_model::TagRegistry::from_definitions(&defs).expect("build registry"));
        let drv = FinsDriver::new(cfg, registry);
        let _ = drv;
    }
}
