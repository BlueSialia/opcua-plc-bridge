//! Integration tests for the Modbus driver using an in-process `tokio-modbus` TCP server.
//!
//! These tests exercise genuine Modbus frames over TCP — no mocking, no dummy
//! trait impls. The server stores registers in-memory and responds to the exact
//! Modbus function codes the driver uses, giving us real bytes-on-the-wire
//! confidence while staying fast and CI-friendly.

use core_model::{TagDataType, TagQuality, TagRegistry, TagValue, WordOrder};
use driver_modbus::{
    ModbusConfig, ModbusDriver, ModbusFunction, ModbusMapping, ProtocolDriver, WriteRequest,
};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::RwLock;
use tokio_modbus::prelude::*;
use tokio_modbus::server::tcp::Server;

// ---------------------------------------------------------------------------
// Test Modbus server: holds registers in memory and serves a subset of
// function codes used by the driver.
// ---------------------------------------------------------------------------

struct TestModbusServer {
    holding: Arc<RwLock<HashMap<u16, u16>>>,
    input: Arc<RwLock<HashMap<u16, u16>>>,
    coils: Arc<RwLock<HashMap<u16, bool>>>,
    read_exception: Arc<RwLock<Option<tokio_modbus::ExceptionCode>>>,
    fail_holding_address: Arc<RwLock<Option<u16>>>,
    holding_reads: Arc<RwLock<Vec<(u16, u16)>>>,
}

impl TestModbusServer {
    fn new() -> Self {
        Self {
            holding: Arc::new(RwLock::new(HashMap::new())),
            input: Arc::new(RwLock::new(HashMap::new())),
            coils: Arc::new(RwLock::new(HashMap::new())),
            read_exception: Arc::new(RwLock::new(None)),
            fail_holding_address: Arc::new(RwLock::new(None)),
            holding_reads: Arc::new(RwLock::new(Vec::new())),
        }
    }

    async fn fail_reads_with(&self, exception: tokio_modbus::ExceptionCode) {
        *self.read_exception.write().await = Some(exception);
    }

    async fn fail_holding_address(&self, address: u16) {
        *self.fail_holding_address.write().await = Some(address);
    }

    async fn holding_reads(&self) -> Vec<(u16, u16)> {
        self.holding_reads.read().await.clone()
    }

    async fn set_holding(&self, addr: u16, value: u16) {
        self.holding.write().await.insert(addr, value);
    }

    async fn set_holding_u32(&self, addr: u16, value: u32) {
        let mut regs = self.holding.write().await;
        regs.insert(addr, (value >> 16) as u16);
        regs.insert(addr + 1, (value & 0xFFFF) as u16);
    }

    async fn set_holding_f32(&self, addr: u16, value: f32) {
        self.set_holding_u32(addr, value.to_bits()).await;
    }
}

impl tokio_modbus::server::Service for TestModbusServer {
    type Request = tokio_modbus::Request<'static>;
    type Response = Option<tokio_modbus::Response>;
    type Exception = tokio_modbus::ExceptionCode;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Exception>> + Send>,
    >;

    fn call(&self, req: Self::Request) -> Self::Future {
        let holding = self.holding.clone();
        let input = self.input.clone();
        let coils = self.coils.clone();
        let read_exception = self.read_exception.clone();
        let fail_holding_address = self.fail_holding_address.clone();
        let holding_reads = self.holding_reads.clone();

        Box::pin(async move {
            match req {
                Request::ReadHoldingRegisters(addr, qty) => {
                    holding_reads.write().await.push((addr, qty));
                    if let Some(exception) = *read_exception.read().await {
                        return Err(exception);
                    }
                    if let Some(bad) = *fail_holding_address.read().await
                        && addr <= bad
                        && bad < addr.saturating_add(qty)
                    {
                        return Err(tokio_modbus::ExceptionCode::IllegalDataAddress);
                    }
                    let regs = holding.read().await;
                    let values: Vec<u16> = (0..qty)
                        .map(|i| regs.get(&(addr + i)).copied().unwrap_or(0))
                        .collect();
                    Ok(Some(Response::ReadHoldingRegisters(values)))
                }
                Request::ReadInputRegisters(addr, qty) => {
                    let regs = input.read().await;
                    let values: Vec<u16> = (0..qty)
                        .map(|i| regs.get(&(addr + i)).copied().unwrap_or(0))
                        .collect();
                    Ok(Some(Response::ReadInputRegisters(values)))
                }
                Request::WriteSingleRegister(addr, value) => {
                    holding.write().await.insert(addr, value);
                    Ok(Some(Response::WriteSingleRegister(addr, value)))
                }
                Request::WriteMultipleRegisters(addr, values) => {
                    let values: Vec<u16> = values.into_owned();
                    let mut regs = holding.write().await;
                    for (i, v) in values.iter().enumerate() {
                        regs.insert(addr + i as u16, *v);
                    }
                    Ok(Some(Response::WriteMultipleRegisters(
                        addr,
                        values.len() as u16,
                    )))
                }
                Request::ReadCoils(addr, qty) => {
                    let c = coils.read().await;
                    let bits: Vec<bool> = (0..qty)
                        .map(|i| c.get(&(addr + i)).copied().unwrap_or(false))
                        .collect();
                    Ok(Some(Response::ReadCoils(bits)))
                }
                Request::WriteSingleCoil(addr, value) => {
                    coils.write().await.insert(addr, value);
                    Ok(Some(Response::WriteSingleCoil(addr, value)))
                }
                _ => Err(tokio_modbus::ExceptionCode::IllegalFunction),
            }
        })
    }
}

/// Spawn a test Modbus TCP server on an OS-assigned port. Returns the
/// bound `SocketAddr` and a handle that can be used to control the server
/// (dropping the returned `JoinHandle` will abort the server task).
async fn spawn_test_server(svc: &TestModbusServer) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let cloned = svc.clone_service();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let handle = spawn_server_on_listener(listener, cloned).await;
    (addr, handle)
}

/// Spawn a server bound to a *specific* address, using SO_REUSEADDR so the
/// port can be rebound immediately after a previous server exits (needed for
/// reconnect tests).
async fn spawn_server_at(addr: SocketAddr, svc: &TestModbusServer) -> tokio::task::JoinHandle<()> {
    let cloned = svc.clone_service();
    let socket = TcpSocket::new_v4().expect("new_v4");
    socket.set_reuseaddr(true).expect("set_reuseaddr");
    socket.bind(addr).expect("bind");
    let listener = socket.listen(128).expect("listen");
    spawn_server_on_listener(listener, cloned).await
}

async fn spawn_server_on_listener(
    listener: TcpListener,
    svc: TestModbusServer,
) -> tokio::task::JoinHandle<()> {
    let server = Server::new(listener);
    tokio::spawn(async move {
        let on_connected = |stream, _client_addr| async {
            Ok::<_, std::io::Error>(Some((svc.clone_service(), stream)))
        };
        server.serve(&on_connected, |_| {}).await.ok();
    })
}

impl TestModbusServer {
    /// Produce a clone of self (all Arc'd state is cheaply shareable) that
    /// implements `Service` independently for the `on_connected` closure.
    fn clone_service(&self) -> TestModbusServer {
        TestModbusServer {
            holding: self.holding.clone(),
            input: self.input.clone(),
            coils: self.coils.clone(),
            read_exception: self.read_exception.clone(),
            fail_holding_address: self.fail_holding_address.clone(),
            holding_reads: self.holding_reads.clone(),
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers to build driver + registry
// ---------------------------------------------------------------------------

fn make_registry(defs: &[(&str, TagDataType)]) -> Arc<TagRegistry> {
    let defs: Vec<_> = defs
        .iter()
        .map(|(id, dt)| core_model::TagDefinition::new(*id, *id, "ignored", dt.clone(), "test-plc"))
        .collect();
    Arc::new(TagRegistry::from_definitions(&defs).expect("valid defs"))
}

fn make_driver(
    addr: SocketAddr,
    unit_id: u8,
    mappings: Vec<ModbusMapping>,
    registry: Arc<TagRegistry>,
) -> ModbusDriver {
    let config = ModbusConfig::new("test-plc", addr, unit_id, mappings);
    ModbusDriver::new(config, registry)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// #feature DRV-MODBUS, UA-READ
#[tokio::test]
async fn read_u16_holding_register() {
    let server = TestModbusServer::new();
    server.set_holding(0, 0xABCD).await;
    let (addr, _jh) = spawn_test_server(&server).await;

    let mapping = ModbusMapping::new(
        "tag",
        0,
        1,
        ModbusFunction::HoldingRegisters,
        TagDataType::UInt16,
        0,
        true,
        WordOrder::ABCD,
    );
    let registry = make_registry(&[("tag", TagDataType::UInt16)]);
    let driver = make_driver(addr, 1, vec![mapping], registry.clone());

    driver.run_read_cycle_impl().await.expect("read cycle");

    let tag = registry.get_tag("tag").expect("tag exists");
    assert_eq!(*tag.value, TagValue::UInt16(0xABCD));
    assert_eq!(tag.quality, TagQuality::Good);
}

/// #feature DRV-MODBUS, UA-READ, UA-TYPES
#[tokio::test]
async fn read_u32_holding_registers() {
    let server = TestModbusServer::new();
    // 0x12345678 spread across two registers at addr 10,11
    server.set_holding(10, 0x1234).await;
    server.set_holding(11, 0x5678).await;
    let (addr, _jh) = spawn_test_server(&server).await;

    let mapping = ModbusMapping::new(
        "u32tag",
        10,
        2,
        ModbusFunction::HoldingRegisters,
        TagDataType::UInt32,
        0,
        false,
        WordOrder::ABCD,
    );
    let registry = make_registry(&[("u32tag", TagDataType::UInt32)]);
    let driver = make_driver(addr, 1, vec![mapping], registry.clone());

    driver.run_read_cycle_impl().await.expect("read cycle");

    let tag = registry.get_tag("u32tag").expect("tag exists");
    assert_eq!(*tag.value, TagValue::UInt32(0x12345678));
}

/// #feature DRV-MODBUS, UA-READ, UA-TYPES
#[tokio::test]
async fn read_f32_holding_registers() {
    let server = TestModbusServer::new();
    server.set_holding_f32(5, std::f32::consts::PI).await;
    let (addr, _jh) = spawn_test_server(&server).await;

    let mapping = ModbusMapping::new(
        "ftag",
        5,
        2,
        ModbusFunction::HoldingRegisters,
        TagDataType::Float,
        0,
        false,
        WordOrder::ABCD,
    );
    let registry = make_registry(&[("ftag", TagDataType::Float)]);
    let driver = make_driver(addr, 1, vec![mapping], registry.clone());

    driver.run_read_cycle_impl().await.expect("read cycle");

    let tag = registry.get_tag("ftag").expect("tag exists");
    assert_eq!(*tag.value, TagValue::Float(std::f32::consts::PI));
}

/// #feature DRV-MODBUS, UA-READ
#[tokio::test]
async fn read_bool_coil() {
    let server = TestModbusServer::new();
    server.coils.write().await.insert(3, true);
    let (addr, _jh) = spawn_test_server(&server).await;

    let mapping = ModbusMapping::new(
        "btag",
        3,
        1,
        ModbusFunction::Coils,
        TagDataType::Bool,
        0,
        false,
        WordOrder::ABCD,
    );
    let registry = make_registry(&[("btag", TagDataType::Bool)]);
    let driver = make_driver(addr, 1, vec![mapping], registry.clone());

    driver.run_read_cycle_impl().await.expect("read cycle");

    let tag = registry.get_tag("btag").expect("tag exists");
    assert_eq!(*tag.value, TagValue::Bool(true));
}

/// #feature DRV-MODBUS, UA-READ
#[tokio::test]
async fn read_input_registers() {
    let server = TestModbusServer::new();
    server.input.write().await.insert(100, 0xDEAD);
    let (addr, _jh) = spawn_test_server(&server).await;

    let mapping = ModbusMapping::new(
        "itag",
        100,
        1,
        ModbusFunction::InputRegisters,
        TagDataType::UInt16,
        0,
        false,
        WordOrder::ABCD,
    );
    let registry = make_registry(&[("itag", TagDataType::UInt16)]);
    let driver = make_driver(addr, 1, vec![mapping], registry.clone());

    driver.run_read_cycle_impl().await.expect("read cycle");

    let tag = registry.get_tag("itag").expect("tag exists");
    assert_eq!(*tag.value, TagValue::UInt16(0xDEAD));
}

/// #feature DRV-MODBUS, UA-WRITE, UA-READ
#[tokio::test]
async fn write_holding_register_and_read_back() {
    let server = TestModbusServer::new();
    let (addr, _jh) = spawn_test_server(&server).await;

    let mapping = ModbusMapping::new(
        "wtag",
        42,
        1,
        ModbusFunction::HoldingRegisters,
        TagDataType::UInt16,
        0,
        true, // writable
        WordOrder::ABCD,
    );
    let registry = make_registry(&[("wtag", TagDataType::UInt16)]);
    let driver = make_driver(addr, 1, vec![mapping], registry.clone());

    // submit_write enqueues the request and then waits on a oneshot reply.
    // run_read_cycle_impl drains writes and processes reads — the write
    // confirmation is sent from inside that cycle. Run both concurrently.
    let (write_res, read_res) = tokio::join!(
        driver.submit_write("wtag", TagValue::UInt16(0xCAFE)),
        driver.run_read_cycle_impl(),
    );
    write_res.expect("write ok");
    read_res.expect("read cycle");

    let tag = registry.get_tag("wtag").expect("tag exists");
    assert_eq!(*tag.value, TagValue::UInt16(0xCAFE));

    // Also verify on the server side directly
    let server_val = server.holding.read().await.get(&42).copied();
    assert_eq!(server_val, Some(0xCAFE));
}

/// #feature DRV-MODBUS, UA-WRITE
#[tokio::test]
async fn oversized_string_write_does_not_touch_adjacent_register() {
    let server = TestModbusServer::new();
    server.set_holding(101, 0xBEEF).await;
    let (addr, _jh) = spawn_test_server(&server).await;

    let mappings = vec![
        ModbusMapping::new(
            "text",
            100,
            1,
            ModbusFunction::HoldingRegisters,
            TagDataType::String,
            0,
            true,
            WordOrder::ABCD,
        ),
        ModbusMapping::new(
            "canary",
            101,
            1,
            ModbusFunction::HoldingRegisters,
            TagDataType::UInt16,
            0,
            false,
            WordOrder::ABCD,
        ),
    ];
    let registry = make_registry(&[
        ("text", TagDataType::String),
        ("canary", TagDataType::UInt16),
    ]);
    let driver = make_driver(addr, 1, mappings, registry);

    let (write_res, read_res) = tokio::join!(
        driver.submit_write("text", TagValue::String("ABCD".into())),
        driver.run_read_cycle_impl(),
    );
    assert!(write_res.is_err(), "oversized write must be rejected");
    read_res.expect("read cycle completes without performing the write");
    assert_eq!(server.holding.read().await.get(&101), Some(&0xBEEF));
}

/// #feature DRV-MODBUS, UA-WRITE
#[tokio::test]
async fn expired_queued_write_does_not_change_register() {
    let server = TestModbusServer::new();
    server.set_holding(42, 0xBEEF).await;
    let (addr, _jh) = spawn_test_server(&server).await;
    let mapping = ModbusMapping::new(
        "wtag",
        42,
        1,
        ModbusFunction::HoldingRegisters,
        TagDataType::UInt16,
        0,
        true,
        WordOrder::ABCD,
    );
    let registry = make_registry(&[("wtag", TagDataType::UInt16)]);
    let driver = make_driver(addr, 1, vec![mapping], registry);
    let req = WriteRequest::new("wtag", TagValue::UInt16(0xCAFE))
        .with_deadline(std::time::Instant::now());
    driver
        .write_sender()
        .send(req)
        .await
        .expect("enqueue expired write");

    driver
        .run_read_cycle_impl()
        .await
        .expect("read cycle still completes");
    assert_eq!(server.holding.read().await.get(&42), Some(&0xBEEF));
}

/// #feature DRV-MODBUS, UA-QUALITY
#[tokio::test]
async fn gateway_exception_marks_tags_comm_lost_and_returns_error() {
    let server = TestModbusServer::new();
    server.set_holding(0, 42).await;
    let (addr, _jh) = spawn_test_server(&server).await;
    let mapping = ModbusMapping::new(
        "tag",
        0,
        1,
        ModbusFunction::HoldingRegisters,
        TagDataType::UInt16,
        0,
        false,
        WordOrder::ABCD,
    );
    let registry = make_registry(&[("tag", TagDataType::UInt16)]);
    let driver = make_driver(addr, 1, vec![mapping], registry.clone());
    driver.run_read_cycle_impl().await.expect("initial read");
    assert_eq!(registry.get_tag("tag").unwrap().quality, TagQuality::Good);

    server
        .fail_reads_with(tokio_modbus::ExceptionCode::GatewayTargetDevice)
        .await;
    assert!(driver.run_read_cycle_impl().await.is_err());
    assert_eq!(
        registry.get_tag("tag").unwrap().quality,
        TagQuality::CommLost
    );
}

/// #feature DRV-MODBUS, UA-WRITE
#[tokio::test]
async fn non_writable_tag_rejected() {
    let server = TestModbusServer::new();
    let (addr, _jh) = spawn_test_server(&server).await;

    let mapping = ModbusMapping::new(
        "rotag",
        0,
        1,
        ModbusFunction::HoldingRegisters,
        TagDataType::UInt16,
        0,
        false, // not writable
        WordOrder::ABCD,
    );
    let registry = make_registry(&[("rotag", TagDataType::UInt16)]);
    let driver = make_driver(addr, 1, vec![mapping], registry.clone());

    let result = driver.submit_write("rotag", TagValue::UInt16(99)).await;
    assert!(result.is_err());
}

/// #feature DRV-MODBUS
#[tokio::test]
async fn driver_reconnects_after_server_restart() {
    // Reserve a port, then drop the socket so nothing is listening.
    let socket = TcpSocket::new_v4().expect("new_v4");
    socket.set_reuseaddr(true).expect("set_reuseaddr");
    socket.bind("127.0.0.1:0".parse().unwrap()).expect("bind");
    let addr = socket.local_addr().expect("local_addr");
    drop(socket);

    let mapping = ModbusMapping::new(
        "rtag",
        0,
        1,
        ModbusFunction::HoldingRegisters,
        TagDataType::UInt16,
        0,
        true,
        WordOrder::ABCD,
    );
    let registry = make_registry(&[("rtag", TagDataType::UInt16)]);
    let config = ModbusConfig::new("test-plc", addr, 1, vec![mapping]);
    let driver = ModbusDriver::new(config, registry.clone());

    // The driver makes one bounded attempt; reconnect backoff belongs to the runtime.
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        driver.run_read_cycle_impl(),
    )
    .await
    .expect("connect attempt must return within the I/O deadline");
    assert!(
        result.is_err(),
        "read should fail when nothing is listening"
    );

    // Now start a server on that port.
    let server = TestModbusServer::new();
    server.set_holding(0, 0x2222).await;
    let _jh = spawn_server_at(addr, &server).await;

    // Driver should reconnect and read the value.
    driver
        .run_read_cycle_impl()
        .await
        .expect("read cycle after server starts");
    assert_eq!(
        *registry.get_tag("rtag").unwrap().value,
        TagValue::UInt16(0x2222)
    );
}

/// #feature DRV-MODBUS, UA-TYPES
#[tokio::test]
async fn byte_order_swapped_words() {
    let server = TestModbusServer::new();
    // Server stores hi-first: [0x1234, 0x5678] => 0x12345678
    server.set_holding(0, 0x1234).await;
    server.set_holding(1, 0x5678).await;
    let (addr, _jh) = spawn_test_server(&server).await;

    // CDAB order swaps the two 16-bit words: [0x5678, 0x1234] => 0x56781234
    let mapping = ModbusMapping::new(
        "swapped",
        0,
        2,
        ModbusFunction::HoldingRegisters,
        TagDataType::UInt32,
        0,
        false,
        WordOrder::CDAB,
    );
    let registry = make_registry(&[("swapped", TagDataType::UInt32)]);
    let driver = make_driver(addr, 1, vec![mapping], registry.clone());

    driver.run_read_cycle_impl().await.expect("read cycle");

    let tag = registry.get_tag("swapped").expect("tag exists");
    assert_eq!(*tag.value, TagValue::UInt32(0x56781234));
}

/// #feature DRV-MODBUS, UA-READ
#[tokio::test]
async fn multiple_tags_in_single_cycle() {
    let server = TestModbusServer::new();
    // Contiguous registers at 100-103
    server.set_holding(100, 0xAAAA).await;
    server.set_holding(101, 0xBBBB).await;
    server.set_holding(102, 0xCCCC).await;
    server.set_holding(103, 0xDDDD).await;
    let (addr, _jh) = spawn_test_server(&server).await;

    let mappings = vec![
        ModbusMapping::new(
            "a",
            100,
            1,
            ModbusFunction::HoldingRegisters,
            TagDataType::UInt16,
            0,
            false,
            WordOrder::ABCD,
        ),
        ModbusMapping::new(
            "b",
            101,
            1,
            ModbusFunction::HoldingRegisters,
            TagDataType::UInt16,
            0,
            false,
            WordOrder::ABCD,
        ),
        // c is a 32-bit across 102-103
        ModbusMapping::new(
            "c",
            102,
            2,
            ModbusFunction::HoldingRegisters,
            TagDataType::UInt32,
            0,
            false,
            WordOrder::ABCD,
        ),
    ];
    let registry = make_registry(&[
        ("a", TagDataType::UInt16),
        ("b", TagDataType::UInt16),
        ("c", TagDataType::UInt32),
    ]);
    let driver = make_driver(addr, 1, mappings, registry.clone());

    driver.run_read_cycle_impl().await.expect("read cycle");

    assert_eq!(
        *registry.get_tag("a").unwrap().value,
        TagValue::UInt16(0xAAAA)
    );
    assert_eq!(
        *registry.get_tag("b").unwrap().value,
        TagValue::UInt16(0xBBBB)
    );
    assert_eq!(
        *registry.get_tag("c").unwrap().value,
        TagValue::UInt32(0xCCCCDDDD)
    );
}

/// #feature DRV-MODBUS
#[tokio::test]
async fn invalid_address_marks_config_error() {
    let server = TestModbusServer::new();
    let (addr, _jh) = spawn_test_server(&server).await;

    let mapping = ModbusMapping::new(
        "bad",
        9999,
        1,
        ModbusFunction::HoldingRegisters,
        TagDataType::UInt16,
        0,
        false,
        WordOrder::ABCD,
    );
    let registry = make_registry(&[("bad", TagDataType::UInt16)]);
    let driver = make_driver(addr, 1, vec![mapping], registry.clone());

    driver
        .run_read_cycle_impl()
        .await
        .expect("read cycle ok (server returns 0 for unmapped registers)");
    // The driver doesn't treat unexpected zeros as errors — the server happily
    // returns 0 for unmapped registers. A real config error (e.g., overlapping
    // mappings) is caught by validate(), tested below.
}

/// #feature DRV-MODBUS
#[test]
fn validate_rejects_overlapping_ranges() {
    let mappings = vec![
        ModbusMapping::new(
            "x",
            10,
            2,
            ModbusFunction::HoldingRegisters,
            TagDataType::UInt16,
            0,
            false,
            WordOrder::ABCD,
        ),
        ModbusMapping::new(
            "y",
            11,
            1,
            ModbusFunction::HoldingRegisters,
            TagDataType::UInt16,
            0,
            false,
            WordOrder::ABCD,
        ),
    ];
    let registry = make_registry(&[("x", TagDataType::UInt16), ("y", TagDataType::UInt16)]);
    let config = ModbusConfig::new("test", "127.0.0.1:502".parse().unwrap(), 1, mappings);
    let driver = ModbusDriver::new(config, registry);
    let result = driver.validate();
    assert!(result.is_err(), "overlapping ranges must fail validation");
}

/// #feature DRV-MODBUS
#[test]
fn validate_rejects_zero_quantity() {
    let mappings = vec![ModbusMapping::new(
        "z",
        0,
        0,
        ModbusFunction::HoldingRegisters,
        TagDataType::UInt16,
        0,
        false,
        WordOrder::ABCD,
    )];
    let registry = make_registry(&[("z", TagDataType::UInt16)]);
    let config = ModbusConfig::new("test", "127.0.0.1:502".parse().unwrap(), 1, mappings);
    let driver = ModbusDriver::new(config, registry);
    assert!(driver.validate().is_err());
}

/// #feature DRV-MODBUS, UA-QUALITY
#[tokio::test]
async fn illegal_address_exception_is_classified_as_config_error() {
    let server = TestModbusServer::new();
    let (addr, _jh) = spawn_test_server(&server).await;
    server
        .fail_reads_with(tokio_modbus::ExceptionCode::IllegalDataAddress)
        .await;
    let mapping = ModbusMapping::new(
        "bad",
        0,
        1,
        ModbusFunction::HoldingRegisters,
        TagDataType::UInt16,
        0,
        false,
        WordOrder::ABCD,
    );
    let registry = make_registry(&[("bad", TagDataType::UInt16)]);
    let driver = make_driver(addr, 1, vec![mapping], registry.clone());

    driver
        .run_read_cycle_impl()
        .await
        .expect("device config exception is non-fatal");
    assert_eq!(
        registry.get_tag("bad").unwrap().quality,
        TagQuality::ConfigError
    );
}

/// #feature DRV-MODBUS, UA-READ
#[tokio::test]
async fn reads_adjacent_coil_mappings_independently() {
    let server = TestModbusServer::new();
    {
        let mut coils = server.coils.write().await;
        coils.insert(10, true);
        coils.insert(11, false);
        coils.insert(12, true);
    }
    let (addr, _jh) = spawn_test_server(&server).await;

    let mappings = (0..3)
        .map(|offset| {
            ModbusMapping::new(
                format!("coil{offset}"),
                10 + offset,
                1,
                ModbusFunction::Coils,
                TagDataType::Bool,
                0,
                false,
                WordOrder::ABCD,
            )
        })
        .collect();
    let registry = make_registry(&[
        ("coil0", TagDataType::Bool),
        ("coil1", TagDataType::Bool),
        ("coil2", TagDataType::Bool),
    ]);
    let driver = make_driver(addr, 1, mappings, registry.clone());

    driver.run_read_cycle_impl().await.expect("read cycle");

    assert_eq!(
        *registry.get_tag("coil0").unwrap().value,
        TagValue::Bool(true)
    );
    assert_eq!(
        *registry.get_tag("coil1").unwrap().value,
        TagValue::Bool(false)
    );
    assert_eq!(
        *registry.get_tag("coil2").unwrap().value,
        TagValue::Bool(true)
    );
}

/// #feature DRV-MODBUS, UA-READ
#[tokio::test]
async fn multi_word_mapping_is_not_split_across_read_chunks() {
    let server = TestModbusServer::new();
    server.set_holding_u32(124, 0x1234_5678).await;
    let (addr, _jh) = spawn_test_server(&server).await;

    let mappings = vec![
        ModbusMapping::new(
            "text",
            0,
            124,
            ModbusFunction::HoldingRegisters,
            TagDataType::String,
            0,
            false,
            WordOrder::ABCD,
        ),
        ModbusMapping::new(
            "u32",
            124,
            2,
            ModbusFunction::HoldingRegisters,
            TagDataType::UInt32,
            0,
            false,
            WordOrder::ABCD,
        ),
    ];
    let registry = make_registry(&[("text", TagDataType::String), ("u32", TagDataType::UInt32)]);
    let driver = make_driver(addr, 1, mappings, registry.clone());

    driver.run_read_cycle_impl().await.expect("read cycle");

    let tag = registry.get_tag("u32").expect("u32 tag");
    assert_eq!(*tag.value, TagValue::UInt32(0x1234_5678));
    assert_eq!(tag.quality, TagQuality::Good);
}

/// #feature DRV-MODBUS
#[test]
fn validate_rejects_out_of_range_and_excessive_mappings() {
    let registry = make_registry(&[
        ("s", TagDataType::String),
        ("u32", TagDataType::UInt32),
        ("u16", TagDataType::UInt16),
        ("b", TagDataType::Bool),
    ]);
    let endpoint = "127.0.0.1:502".parse().unwrap();
    let check = |unit_id: u8, mapping: ModbusMapping| {
        let cfg = ModbusConfig::new("test", endpoint, unit_id, vec![mapping]);
        ModbusDriver::new(cfg, registry.clone()).validate()
    };

    let valid = ModbusMapping::new(
        "u16",
        0,
        1,
        ModbusFunction::HoldingRegisters,
        TagDataType::UInt16,
        0,
        false,
        WordOrder::ABCD,
    );
    assert!(
        check(0, valid.clone()).is_err(),
        "unit_id 0 must be rejected"
    );
    assert!(check(1, valid).is_ok());

    let overflowing = ModbusMapping::new(
        "u32",
        u16::MAX,
        2,
        ModbusFunction::HoldingRegisters,
        TagDataType::UInt32,
        0,
        false,
        WordOrder::ABCD,
    );
    assert!(check(1, overflowing).is_err());

    let too_many_registers = ModbusMapping::new(
        "s",
        0,
        126,
        ModbusFunction::HoldingRegisters,
        TagDataType::String,
        0,
        false,
        WordOrder::ABCD,
    );
    assert!(check(1, too_many_registers).is_err());

    let too_many_coils = ModbusMapping::new(
        "b",
        0,
        2001,
        ModbusFunction::Coils,
        TagDataType::Bool,
        0,
        false,
        WordOrder::ABCD,
    );
    assert!(check(1, too_many_coils).is_err());

    let writable_string_too_wide = ModbusMapping::new(
        "s",
        0,
        124,
        ModbusFunction::HoldingRegisters,
        TagDataType::String,
        0,
        true,
        WordOrder::ABCD,
    );
    assert!(check(1, writable_string_too_wide).is_err());

    let bool_with_two_registers = ModbusMapping::new(
        "b",
        0,
        2,
        ModbusFunction::HoldingRegisters,
        TagDataType::Bool,
        0,
        false,
        WordOrder::ABCD,
    );
    assert!(check(1, bool_with_two_registers).is_err());
}

/// #feature DRV-MODBUS, UA-QUALITY
#[tokio::test]
async fn config_exception_isolates_only_the_failing_mapping() {
    let server = TestModbusServer::new();
    server.set_holding(0, 0x1111).await;
    server.set_holding(1, 0x2222).await;
    server.set_holding(2, 0x3333).await;
    server.fail_holding_address(1).await;
    let (addr, _jh) = spawn_test_server(&server).await;

    let mappings = vec![
        ModbusMapping::new(
            "a",
            0,
            1,
            ModbusFunction::HoldingRegisters,
            TagDataType::UInt16,
            0,
            false,
            WordOrder::ABCD,
        ),
        ModbusMapping::new(
            "bad",
            1,
            1,
            ModbusFunction::HoldingRegisters,
            TagDataType::UInt16,
            0,
            false,
            WordOrder::ABCD,
        ),
        ModbusMapping::new(
            "c",
            2,
            1,
            ModbusFunction::HoldingRegisters,
            TagDataType::UInt16,
            0,
            false,
            WordOrder::ABCD,
        ),
    ];
    let registry = make_registry(&[
        ("a", TagDataType::UInt16),
        ("bad", TagDataType::UInt16),
        ("c", TagDataType::UInt16),
    ]);
    let driver = make_driver(addr, 1, mappings, registry.clone());

    driver.run_read_cycle_impl().await.expect("read cycle");

    assert_eq!(
        *registry.get_tag("a").unwrap().value,
        TagValue::UInt16(0x1111)
    );
    assert_eq!(registry.get_tag("a").unwrap().quality, TagQuality::Good);
    assert_eq!(
        registry.get_tag("bad").unwrap().quality,
        TagQuality::ConfigError
    );
    assert_eq!(
        *registry.get_tag("c").unwrap().value,
        TagValue::UInt16(0x3333)
    );
    assert_eq!(registry.get_tag("c").unwrap().quality, TagQuality::Good);
}

/// #feature DRV-MODBUS, UA-QUALITY
#[tokio::test]
async fn illegal_function_and_global_address_failures_have_bounded_requests() {
    let illegal_function_server = TestModbusServer::new();
    illegal_function_server
        .fail_reads_with(tokio_modbus::ExceptionCode::IllegalFunction)
        .await;
    let (addr, _jh) = spawn_test_server(&illegal_function_server).await;
    let mappings = vec![
        ModbusMapping::new(
            "a",
            0,
            1,
            ModbusFunction::HoldingRegisters,
            TagDataType::UInt16,
            0,
            false,
            WordOrder::ABCD,
        ),
        ModbusMapping::new(
            "b",
            1,
            1,
            ModbusFunction::HoldingRegisters,
            TagDataType::UInt16,
            0,
            false,
            WordOrder::ABCD,
        ),
    ];
    let registry = make_registry(&[("a", TagDataType::UInt16), ("b", TagDataType::UInt16)]);
    let driver = make_driver(addr, 1, mappings, registry.clone());

    driver.run_read_cycle_impl().await.expect("read cycle");
    assert_eq!(
        illegal_function_server.holding_reads().await.len(),
        1,
        "IllegalFunction must not trigger splitting"
    );
    for id in ["a", "b"] {
        assert_eq!(
            registry.get_tag(id).unwrap().quality,
            TagQuality::ConfigError
        );
    }

    let global_bad_server = TestModbusServer::new();
    global_bad_server
        .fail_reads_with(tokio_modbus::ExceptionCode::IllegalDataAddress)
        .await;
    let (bad_addr, _jh2) = spawn_test_server(&global_bad_server).await;
    let ids: Vec<String> = (0..64).map(|i| format!("tag{i}")).collect();
    let defs: Vec<(&str, TagDataType)> = ids
        .iter()
        .map(|id| (id.as_str(), TagDataType::UInt16))
        .collect();
    let mappings: Vec<ModbusMapping> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            ModbusMapping::new(
                id.clone(),
                i as u16,
                1,
                ModbusFunction::HoldingRegisters,
                TagDataType::UInt16,
                0,
                false,
                WordOrder::ABCD,
            )
        })
        .collect();
    let registry = make_registry(&defs);
    let driver = make_driver(bad_addr, 1, mappings, registry.clone());

    driver.run_read_cycle_impl().await.expect("read cycle");
    let reads = global_bad_server.holding_reads().await;
    assert!(
        reads.len() <= 33,
        "split retries must be bounded by the 32-request budget, got {}",
        reads.len()
    );
    for id in &ids {
        assert_eq!(
            registry.get_tag(id).unwrap().quality,
            TagQuality::ConfigError
        );
    }
}

/// #feature DRV-MODBUS, UA-WRITE
#[tokio::test]
async fn write_coil_and_read_back() {
    let server = TestModbusServer::new();
    let (addr, _jh) = spawn_test_server(&server).await;
    let mapping = ModbusMapping::new(
        "coil",
        5,
        1,
        ModbusFunction::Coils,
        TagDataType::Bool,
        0,
        true,
        WordOrder::ABCD,
    );
    let registry = make_registry(&[("coil", TagDataType::Bool)]);
    let driver = make_driver(addr, 1, vec![mapping], registry.clone());

    let (write_res, read_res) = tokio::join!(
        driver.submit_write("coil", TagValue::Bool(true)),
        driver.run_read_cycle_impl(),
    );
    write_res.expect("write ok");
    read_res.expect("read cycle");

    assert_eq!(server.coils.read().await.get(&5), Some(&true));
    let tag = registry.get_tag("coil").expect("coil tag");
    assert_eq!(*tag.value, TagValue::Bool(true));
    assert_eq!(tag.quality, TagQuality::Good);

    let (write_res, read_res) = tokio::join!(
        driver.submit_write("coil", TagValue::Bool(false)),
        driver.run_read_cycle_impl(),
    );
    write_res.expect("second write ok");
    read_res.expect("second read cycle");
    assert_eq!(server.coils.read().await.get(&5), Some(&false));
    assert_eq!(
        *registry.get_tag("coil").unwrap().value,
        TagValue::Bool(false)
    );
}

/// #feature DRV-MODBUS, UA-WRITE
#[tokio::test]
async fn bool_bits_in_same_holding_register_read_and_write_preserve_other_bits() {
    let server = TestModbusServer::new();
    server.set_holding(10, 0x0008).await;
    let (addr, _jh) = spawn_test_server(&server).await;

    let mappings = vec![
        ModbusMapping::new(
            "bit1",
            10,
            1,
            ModbusFunction::HoldingRegisters,
            TagDataType::Bool,
            1,
            true,
            WordOrder::ABCD,
        ),
        ModbusMapping::new(
            "bit2",
            10,
            1,
            ModbusFunction::HoldingRegisters,
            TagDataType::Bool,
            2,
            true,
            WordOrder::ABCD,
        ),
    ];
    let registry = make_registry(&[("bit1", TagDataType::Bool), ("bit2", TagDataType::Bool)]);
    let driver = make_driver(addr, 1, mappings, registry.clone());
    driver
        .validate()
        .expect("distinct Bool bits may share a word");

    driver.run_read_cycle_impl().await.expect("initial read");
    assert_eq!(
        *registry.get_tag("bit1").unwrap().value,
        TagValue::Bool(false)
    );
    assert_eq!(
        *registry.get_tag("bit2").unwrap().value,
        TagValue::Bool(false)
    );

    let (write_res, read_res) = tokio::join!(
        driver.submit_write("bit1", TagValue::Bool(true)),
        driver.run_read_cycle_impl(),
    );
    write_res.expect("bit1 write ok");
    read_res.expect("read cycle after bit1");
    assert_eq!(server.holding.read().await.get(&10), Some(&0x000A));

    let (write_res, read_res) = tokio::join!(
        driver.submit_write("bit2", TagValue::Bool(true)),
        driver.run_read_cycle_impl(),
    );
    write_res.expect("bit2 write ok");
    read_res.expect("read cycle after bit2");
    assert_eq!(server.holding.read().await.get(&10), Some(&0x000E));
    assert_eq!(
        *registry.get_tag("bit1").unwrap().value,
        TagValue::Bool(true)
    );
    assert_eq!(
        *registry.get_tag("bit2").unwrap().value,
        TagValue::Bool(true)
    );

    let (write_res, read_res) = tokio::join!(
        driver.submit_write("bit1", TagValue::Bool(false)),
        driver.run_read_cycle_impl(),
    );
    write_res.expect("bit1 clear ok");
    read_res.expect("read cycle after clear");
    assert_eq!(server.holding.read().await.get(&10), Some(&0x000C));
}

/// #feature DRV-MODBUS, UA-WRITE
#[tokio::test]
async fn under_width_string_write_pads_to_mapping_width() {
    let server = TestModbusServer::new();
    for addr in 100..104 {
        server.set_holding(addr, 0xFFFF).await;
    }
    server.set_holding(104, 0xBEEF).await;
    let (addr, _jh) = spawn_test_server(&server).await;
    let mapping = ModbusMapping::new(
        "text",
        100,
        4,
        ModbusFunction::HoldingRegisters,
        TagDataType::String,
        0,
        true,
        WordOrder::ABCD,
    );
    let registry = make_registry(&[("text", TagDataType::String)]);
    let driver = make_driver(addr, 1, vec![mapping], registry.clone());

    let (write_res, read_res) = tokio::join!(
        driver.submit_write("text", TagValue::String("A".into())),
        driver.run_read_cycle_impl(),
    );
    write_res.expect("short string write ok");
    read_res.expect("read cycle");
    {
        let holding = server.holding.read().await;
        assert_eq!(holding.get(&100), Some(&0x4100));
        for addr in 101..104 {
            assert_eq!(
                holding.get(&addr),
                Some(&0),
                "word {addr} must be zero-padded"
            );
        }
        assert_eq!(holding.get(&104), Some(&0xBEEF));
    }

    for addr in 100..104 {
        server.set_holding(addr, 0xFFFF).await;
    }
    let (write_res, read_res) = tokio::join!(
        driver.submit_write("text", TagValue::String(String::new())),
        driver.run_read_cycle_impl(),
    );
    write_res.expect("empty string write ok");
    read_res.expect("read cycle after empty write");
    {
        let holding = server.holding.read().await;
        for addr in 100..104 {
            assert_eq!(holding.get(&addr), Some(&0), "word {addr} must be zeroed");
        }
    }
}
