//! Native open62541-backed OPC UA server implementation.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use open62541::ua;
use open62541::{
    DataSource, DataSourceReadContext, DataSourceResult, DataSourceWriteContext,
    DefaultAccessControl, DefaultAccessControlWithLoginCallback,
};
use open62541::{ObjectNode, VariableNode};

use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use time::OffsetDateTime;

use tracing::{debug, error, info, warn};

use crate::config::{OpcUaConfig, WriteMode};
use crate::error::ServerError;
use crate::writes::{WriteHandlerArc, WriteRequest};
use core_model::tag_value::TagDataType;
use core_model::{TagQuality, TagRegistry, TagValue};

// ---------------------------------------------------------------------------
// OPC UA NS0 Node ID constants
//
// These are defined by the OPC UA specification and are stable. Using these
// hardcoded values avoids pulling `open62541_sys` as a direct dependency.
// ---------------------------------------------------------------------------
mod ns0 {
    pub(super) const BOOLEAN: u32 = 1;
    pub(super) const INT16: u32 = 4;
    pub(super) const UINT16: u32 = 5;
    pub(super) const INT32: u32 = 6;
    pub(super) const UINT32: u32 = 7;
    pub(super) const INT64: u32 = 8;
    pub(super) const UINT64: u32 = 9;
    pub(super) const FLOAT: u32 = 10;
    pub(super) const DOUBLE: u32 = 11;
    pub(super) const STRING: u32 = 12;
    pub(super) const DATETIME: u32 = 13;
    pub(super) const BYTESTRING: u32 = 15;
    pub(super) const ORGANIZES: u32 = 35;
    pub(super) const FOLDERTYPE: u32 = 61;
    pub(super) const BASEDATAVARIABLETYPE: u32 = 63;
    pub(super) const OBJECTSFOLDER: u32 = 85;
}

/// Internal bridge write sent from the server thread to the async processing thread.
pub(crate) struct BridgeWrite {
    pub(crate) tag_id: String,
    pub(crate) value: TagValue,
    pub(crate) deadline: Instant,
    pub(crate) await_confirmation: bool,
}

/// Helper to map runtime `TagQuality` to OPC UA `ua::StatusCode`.
///
/// This centralizes the mapping of our rich internal quality states to the
/// backend-specific status codes.
fn tagquality_to_ua_status(quality: &TagQuality) -> ua::StatusCode {
    match quality {
        TagQuality::Good => ua::StatusCode::GOOD,
        // During initialization we treat the value as uncertain/subnormal
        TagQuality::Initializing => ua::StatusCode::UNCERTAINSUBNORMAL,
        // Stale means last usable value is uncertain
        TagQuality::Stale => ua::StatusCode::UNCERTAINSUBNORMAL,
        // Communication lost -> map to a BAD / comms related error.
        TagQuality::CommLost => ua::StatusCode::BADUNEXPECTEDERROR,
        // Configuration / mapping problems
        TagQuality::ConfigError => ua::StatusCode::BADUNEXPECTEDERROR,
        // Type mismatch
        TagQuality::TypeMismatch => ua::StatusCode::BADUNEXPECTEDERROR,
        // Substitute / fallback values are uncertain but usable
        TagQuality::Substitute => ua::StatusCode::UNCERTAINSUBNORMAL,
        // Generic error: surface as a Bad Unexpected Error
        TagQuality::Error(_) => ua::StatusCode::BADUNEXPECTEDERROR,
    }
}

/// Data source that backs a variable node and connects reads/writes to the core model.
pub(crate) struct TagDataSource {
    pub(crate) tag_id: String,
    pub(crate) registry: Arc<TagRegistry>,
    pub(crate) write_tx: SyncSender<BridgeWrite>,
    pub(crate) write_mode: WriteMode,
    /// End-to-end transmission and confirmation deadline for each admitted write.
    pub(crate) write_timeout: Duration,
}

impl TagDataSource {
    pub(crate) fn new(
        tag_id: String,
        registry: Arc<TagRegistry>,
        write_tx: SyncSender<BridgeWrite>,
        write_mode: WriteMode,
        write_timeout: Duration,
    ) -> Self {
        Self {
            tag_id,
            registry,
            write_tx,
            write_mode,
            write_timeout,
        }
    }

    fn enqueue_write(&self, value: TagValue) -> DataSourceResult {
        let bridge = BridgeWrite {
            tag_id: self.tag_id.clone(),
            value,
            deadline: Instant::now() + self.write_timeout,
            await_confirmation: self.write_mode == WriteMode::ConfirmedAck,
        };
        match self.write_tx.try_send(bridge) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => {
                debug!("Write admission queue full for {}", self.tag_id);
                Err(open62541::DataSourceError::from_status_code(
                    ua::StatusCode::BADRESOURCEUNAVAILABLE,
                ))
            }
            Err(TrySendError::Disconnected(_)) => {
                debug!("Write admission queue closed for {}", self.tag_id);
                Err(open62541::DataSourceError::from_status_code(
                    ua::StatusCode::BADINTERNALERROR,
                ))
            }
        }
    }

    /// Map a runtime `TagValue` into an OPC UA `ua::Variant`.
    pub(crate) fn tagvalue_to_variant(value: &TagValue) -> Option<ua::Variant> {
        use core_model::tag_value::TagValue::*;
        match value {
            Bool(b) => Some(ua::Variant::scalar(ua::Boolean::new(*b))),
            Int16(v) => Some(ua::Variant::scalar(ua::Int16::new(*v))),
            UInt16(v) => Some(ua::Variant::scalar(ua::UInt16::new(*v))),
            Int32(v) => Some(ua::Variant::scalar(ua::Int32::new(*v))),
            UInt32(v) => Some(ua::Variant::scalar(ua::UInt32::new(*v))),
            Int64(v) => Some(ua::Variant::scalar(ua::Int64::new(*v))),
            UInt64(v) => Some(ua::Variant::scalar(ua::UInt64::new(*v))),
            Float(v) => Some(ua::Variant::scalar(ua::Float::new(*v))),
            Double(v) => Some(ua::Variant::scalar(ua::Double::new(*v))),
            String(s) => {
                let ua_str = ua::String::new(s).ok()?;
                Some(ua::Variant::scalar(ua_str))
            }
            DateTime(dt) => {
                let ua_dt =
                    ua::DateTime::try_from_unix_timestamp_nanos(dt.unix_timestamp_nanos()).ok()?;
                Some(ua::Variant::scalar(ua_dt))
            }
            ByteString(b) => {
                let ua_bytes = ua::ByteString::new(b);
                Some(ua::Variant::scalar(ua_bytes))
            }
        }
    }

    fn offset_to_ua_dt(dt: &OffsetDateTime) -> ua::DateTime {
        ua::DateTime::try_from_unix_timestamp_nanos(dt.unix_timestamp_nanos())
            .unwrap_or_else(|_| ua::DateTime::try_from_unix_timestamp_nanos(0).unwrap())
    }

    /// Convert an `ua::Variant` into a `TagValue` using an expected TagDataType.
    pub(crate) fn variant_to_tagvalue(
        var: &ua::Variant,
        expected: &TagDataType,
    ) -> Result<TagValue, String> {
        use TagDataType::*;
        match expected {
            Bool => var
                .to_scalar::<ua::Boolean>()
                .map(|b| TagValue::Bool(b.value()))
                .ok_or_else(|| "Expected Boolean".into()),
            Int16 => var
                .to_scalar::<ua::Int16>()
                .map(|v| TagValue::Int16(v.value()))
                .ok_or_else(|| "Expected Int16".into()),
            UInt16 => var
                .to_scalar::<ua::UInt16>()
                .map(|v| TagValue::UInt16(v.value()))
                .ok_or_else(|| "Expected UInt16".into()),
            Int32 => var
                .to_scalar::<ua::Int32>()
                .map(|v| TagValue::Int32(v.value()))
                .ok_or_else(|| "Expected Int32".into()),
            UInt32 => var
                .to_scalar::<ua::UInt32>()
                .map(|v| TagValue::UInt32(v.value()))
                .ok_or_else(|| "Expected UInt32".into()),
            Int64 => var
                .to_scalar::<ua::Int64>()
                .map(|v| TagValue::Int64(v.value()))
                .ok_or_else(|| "Expected Int64".into()),
            UInt64 => var
                .to_scalar::<ua::UInt64>()
                .map(|v| TagValue::UInt64(v.value()))
                .ok_or_else(|| "Expected UInt64".into()),
            Float => var
                .to_scalar::<ua::Float>()
                .map(|v| TagValue::Float(v.value()))
                .ok_or_else(|| "Expected Float".into()),
            Double => var
                .to_scalar::<ua::Double>()
                .map(|v| TagValue::Double(v.value()))
                .ok_or_else(|| "Expected Double".into()),
            String => var
                .to_scalar::<ua::String>()
                .map(|s| TagValue::String(s.as_str().unwrap_or("").to_owned()))
                .ok_or_else(|| "Expected String".into()),
            DateTime => var
                .to_scalar::<ua::DateTime>()
                .map(|dt| {
                    let nanos = dt.as_unix_timestamp_nanos();
                    TagValue::DateTime(
                        OffsetDateTime::from_unix_timestamp_nanos(nanos)
                            .unwrap_or(OffsetDateTime::UNIX_EPOCH),
                    )
                })
                .ok_or_else(|| "Expected DateTime".into()),
            ByteString => var
                .to_scalar::<ua::ByteString>()
                .map(|bs| TagValue::ByteString(bs.as_bytes().unwrap_or(&[]).to_vec()))
                .ok_or_else(|| "Expected ByteString".into()),
        }
    }
}

impl DataSource for TagDataSource {
    // Called synchronously from the server loop to fulfill a read.
    fn read(&mut self, ctx: &mut DataSourceReadContext) -> DataSourceResult {
        match self.registry.get_tag(&self.tag_id) {
            Ok(tag) => {
                if let Some(variant) = Self::tagvalue_to_variant(&tag.value) {
                    // Returning Ok(()) reports service-level read success to
                    // open62541 (so node type-checking accepts the variant),
                    // while `with_status` propagates the actual tag quality
                    // (e.g. Initializing -> UncertainSubNormal) to clients.
                    let status = tagquality_to_ua_status(&tag.quality);

                    let source_ts = Self::offset_to_ua_dt(&tag.source_timestamp);
                    let server_ts = Self::offset_to_ua_dt(&tag.server_timestamp);

                    let dv = ua::DataValue::new(variant)
                        .with_status(&status)
                        .with_source_timestamp(&source_ts)
                        .with_server_timestamp(&server_ts);
                    ctx.set_value(dv);
                    Ok(())
                } else {
                    Err(open62541::DataSourceError::from_status_code(
                        ua::StatusCode::BADINTERNALERROR,
                    ))
                }
            }
            Err(e) => {
                debug!("Tag read failed for {}: {}", self.tag_id, e);
                Err(open62541::DataSourceError::from_status_code(
                    ua::StatusCode::BADINTERNALERROR,
                ))
            }
        }
    }

    // Called synchronously from the server loop to handle a client write.
    fn write(&mut self, ctx: &mut DataSourceWriteContext) -> DataSourceResult {
        // Convert incoming variant into TagValue according to TagDefinition
        let data_value = ctx.value();
        // Extract the inner Variant reference from the DataValue; if there is no value present,
        // return a write failure so the client receives an appropriate status.
        let variant = match data_value.value() {
            Some(v) => v,
            None => {
                debug!("Write request for {} contained no value", self.tag_id);
                return Err(open62541::DataSourceError::from_status_code(
                    ua::StatusCode::BADINTERNALERROR,
                ));
            }
        };
        // Obtain expected type from the TagDefinition in the registry
        match self.registry.get_definition(&self.tag_id) {
            Ok(def) => {
                let expected = def.data_type.clone();
                match Self::variant_to_tagvalue(variant, &expected) {
                    Ok(tag_value) => self.enqueue_write(tag_value),
                    Err(conv_err) => {
                        debug!(
                            "Variant -> TagValue conversion failed for {}: {}",
                            self.tag_id, conv_err
                        );
                        Err(open62541::DataSourceError::from_status_code(
                            ua::StatusCode::BADINTERNALERROR,
                        ))
                    }
                }
            }
            Err(e) => {
                debug!("Tag definition not found for {}: {}", self.tag_id, e);
                Err(open62541::DataSourceError::from_status_code(
                    ua::StatusCode::BADINTERNALERROR,
                ))
            }
        }
    }
}

/// Extract the string NodeId portion from a tag id such as `ns=2;s=name`.
fn node_id_string(id: &str) -> &str {
    match id.split_once(";s=") {
        Some((_, string_id)) => string_id,
        None => id,
    }
}

/// Start a native open62541-backed server.
pub fn start_native_server(
    cfg: OpcUaConfig,
    registry: Arc<TagRegistry>,
    write_handler: WriteHandlerArc,
    login_cb: Option<crate::LoginCallback>,
) -> Result<crate::types::ServerHandle, ServerError> {
    cfg.validate()
        .map_err(|e| ServerError::Config(e.to_string()))?;

    if login_cb.is_some() && !cfg.username_password_enabled {
        return Err(ServerError::Config(
            "username/password authentication disabled in config".into(),
        ));
    }
    if cfg.username_password_enabled && login_cb.is_none() {
        return Err(ServerError::Config(
            "username_password_enabled is true but no login callback was provided; refusing to start"
                .into(),
        ));
    }

    let mut seen_node_ids: HashMap<String, String> = HashMap::new();
    for def in registry.all_definitions_sorted() {
        let string_id = node_id_string(def.id_str());
        if let Some(previous) =
            seen_node_ids.insert(string_id.to_string(), def.id_str().to_string())
        {
            return Err(ServerError::Config(format!(
                "Duplicate OPC UA NodeId '{}' derived from tags '{}' and '{}'",
                string_id,
                previous,
                def.id_str()
            )));
        }
    }

    // Determine the endpoint URL before constructing the builder. Validation rejects
    // every secure mode rather than silently exposing endpoints that were not requested.
    let endpoint = format!("opc.tcp://{}:{}", cfg.bind_addr, cfg.port);
    let write_timeout = Duration::from_millis(cfg.write_confirm_timeout_ms);
    let mut builder = open62541::ServerBuilder::default();

    // Set the server endpoint URL from configuration.
    builder = builder.server_urls(&[endpoint.as_str()]);

    // Always apply configured anonymous access, with or without a login callback.
    if let Some(cb) = login_cb {
        let access = DefaultAccessControlWithLoginCallback::new(
            cfg.anonymous_enabled,
            move |username: &ua::String, password: &ua::ByteString| -> ua::StatusCode {
                // open62541 routes anonymous tokens through the same callback with
                // null credentials. Keep anonymous policy independent of user login.
                if cfg.anonymous_enabled
                    && username.as_str().is_none()
                    && password.as_bytes().is_none()
                {
                    ua::StatusCode::GOOD
                } else {
                    (cb)(username, password)
                }
            },
        );

        builder = builder
            .access_control(access)
            .map_err(|e| ServerError::Backend(format!("Failed to apply access control: {}", e)))?;
    } else {
        let access = DefaultAccessControl::new(cfg.anonymous_enabled, &[]);
        builder = builder
            .access_control(access)
            .map_err(|e| ServerError::Backend(format!("Failed to apply access control: {}", e)))?;
    }

    // Build the server and runner from the builder.
    let (server, runner) = builder.build();

    // Register our namespace URI and obtain index.
    let ns_index = server.add_namespace(&cfg.namespace_uri);

    // Bound admission independently of the driver queues. The synchronous open62541
    // callback never waits for PLC I/O and receives backpressure when this queue is full.
    let (bridge_tx, bridge_rx): (SyncSender<BridgeWrite>, Receiver<BridgeWrite>) =
        mpsc::sync_channel(cfg.write_queue_capacity);

    let tokio_handle = match std::panic::catch_unwind(|| tokio::runtime::Handle::current()) {
        Ok(h) => h,
        Err(_) => {
            return Err(ServerError::Other(
                "start_native_server must be called from a Tokio runtime context".into(),
            ));
        }
    };

    let write_bridge_shutdown = Arc::new(AtomicBool::new(false));
    let write_bridge_shutdown_signal = write_bridge_shutdown.clone();

    let write_handler_clone = write_handler.clone();
    let processing_thread = std::thread::Builder::new()
        .name("opcua-write-bridge".into())
        .spawn(move || {
            while !write_bridge_shutdown_signal.load(Ordering::Acquire) {
                match bridge_rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(bw) => {
                        if write_bridge_shutdown_signal.load(Ordering::Acquire) {
                            break;
                        }
                        if Instant::now() >= bw.deadline {
                            debug!(tag = %bw.tag_id, "Discarding expired write before runtime handling");
                            continue;
                        }
                        let tag_id = bw.tag_id.clone();
                        let req = WriteRequest {
                            tag_id: bw.tag_id,
                            value: bw.value,
                            deadline: Some(bw.deadline),
                            await_confirmation: bw.await_confirmation,
                        };

                        let fut = write_handler_clone.handle_write(req);
                        let result = tokio_handle.block_on(async {
                            futures::pin_mut!(fut);
                            let shutdown = async {
                                while !write_bridge_shutdown_signal.load(Ordering::Acquire) {
                                    tokio::time::sleep(Duration::from_millis(10)).await;
                                }
                            };
                            futures::pin_mut!(shutdown);
                            match futures::future::select(fut, shutdown).await {
                                futures::future::Either::Left((result, _)) => Some(result),
                                futures::future::Either::Right(_) => None,
                            }
                        });
                        if let Some(Err(e)) = result {
                            warn!(tag = %tag_id, error = %e, "Asynchronous write failed");
                        }
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                }
            }
        })
        .map_err(|e| ServerError::Other(format!("Failed to spawn write bridge thread: {}", e)))?;

    // Build address-space
    let objects_folder = ua::NodeId::ns0(ns0::OBJECTSFOLDER);
    let organizes_ref = ua::NodeId::ns0(ns0::ORGANIZES);
    let folder_type = ua::NodeId::ns0(ns0::FOLDERTYPE);
    let base_data_variable = ua::NodeId::ns0(ns0::BASEDATAVARIABLETYPE);

    let plcs_folder = server
        .add_object_node(ObjectNode {
            requested_new_node_id: None,
            parent_node_id: objects_folder.clone(),
            reference_type_id: organizes_ref.clone(),
            browse_name: ua::QualifiedName::new(ns_index, "PLCs"),
            type_definition: folder_type.clone(),
            attributes: ua::ObjectAttributes::default(),
        })
        .map_err(|e| ServerError::Backend(format!("Failed creating PLCs folder: {}", e)))?;

    let mut plc_nodes: HashMap<String, ua::NodeId> = HashMap::new();
    let mut tag_node_map: HashMap<String, ua::NodeId> = HashMap::new();

    for def in registry.all_definitions_sorted() {
        let id_str = def.id_str().to_string();
        // Use the explicit plc_name from TagDefinition.
        let plc_name: String = def.plc_name.as_ref().to_string();

        let plc_node_id = if let Some(n) = plc_nodes.get(&plc_name) {
            n.clone()
        } else {
            let nn = server
                .add_object_node(ObjectNode {
                    requested_new_node_id: None,
                    parent_node_id: plcs_folder.clone(),
                    reference_type_id: organizes_ref.clone(),
                    browse_name: ua::QualifiedName::new(ns_index, plc_name.as_str()),
                    type_definition: folder_type.clone(),
                    attributes: ua::ObjectAttributes::default(),
                })
                .map_err(|e| {
                    ServerError::Backend(format!(
                        "Failed creating PLC folder '{}': {}",
                        plc_name, e
                    ))
                })?;
            plc_nodes.insert(plc_name.clone(), nn.clone());
            nn
        };

        let browse_name = def.name_str().to_string();

        let data_type_nodeid = match def.data_type {
            TagDataType::Bool => ua::NodeId::ns0(ns0::BOOLEAN),
            TagDataType::Int16 => ua::NodeId::ns0(ns0::INT16),
            TagDataType::UInt16 => ua::NodeId::ns0(ns0::UINT16),
            TagDataType::Int32 => ua::NodeId::ns0(ns0::INT32),
            TagDataType::UInt32 => ua::NodeId::ns0(ns0::UINT32),
            TagDataType::Int64 => ua::NodeId::ns0(ns0::INT64),
            TagDataType::UInt64 => ua::NodeId::ns0(ns0::UINT64),
            TagDataType::Float => ua::NodeId::ns0(ns0::FLOAT),
            TagDataType::Double => ua::NodeId::ns0(ns0::DOUBLE),
            TagDataType::String => ua::NodeId::ns0(ns0::STRING),
            TagDataType::DateTime => ua::NodeId::ns0(ns0::DATETIME),
            TagDataType::ByteString => ua::NodeId::ns0(ns0::BYTESTRING),
        };

        let mut attrs = ua::VariableAttributes::default().with_data_type(&data_type_nodeid);
        let mut access = ua::AccessLevelType::NONE.with_current_read(true);
        if def.writable {
            access = access.with_current_write(true);
        }
        attrs = attrs.with_access_level(&access);

        let ds = TagDataSource::new(
            def.id_str().to_string(),
            registry.clone(),
            bridge_tx.clone(),
            cfg.write_mode,
            write_timeout,
        );

        let string_node_id = node_id_string(&id_str);
        let requested_id = ua::NodeId::string(ns_index, string_node_id);
        info!(
            "Creating variable node: tag_id={}, string_id={}, ns_index={}, parent={:?}",
            id_str, string_node_id, ns_index, plc_node_id
        );
        let variable_node_id = server
            .add_data_source_variable_node(
                VariableNode {
                    requested_new_node_id: Some(requested_id),
                    parent_node_id: plc_node_id.clone(),
                    reference_type_id: organizes_ref.clone(),
                    browse_name: ua::QualifiedName::new(ns_index, browse_name.as_str()),
                    type_definition: base_data_variable.clone(),
                    attributes: attrs,
                },
                ds,
            )
            .map_err(|e| {
                ServerError::Backend(format!(
                    "Failed creating variable for tag {}: {}",
                    def.id_str(),
                    e
                ))
            })?;

        info!(
            "Created variable node for tag {}: assigned_node_id={:?}",
            id_str, variable_node_id
        );

        tag_node_map.insert(def.id_str().to_string(), variable_node_id.clone());
    }

    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel::<bool>(false);

    // Use AtomicBool for cross-thread shutdown signalling with ServerRunner.
    let shutdown_flag = Arc::new(AtomicBool::new(false));
    let shutdown_flag_for_runner = shutdown_flag.clone();

    info!(
        "Starting native open62541 OPC UA server on {}:{}",
        cfg.bind_addr, cfg.port
    );
    let runner_handle = tokio::task::spawn_blocking(move || {
        info!("Running open62541 server runner (blocking thread)");
        if let Err(e) =
            runner.run_until_cancelled(|| shutdown_flag_for_runner.load(Ordering::Relaxed))
        {
            error!("open62541 runner returned error: {:?}", e);
        }
    });

    // discovery_urls() blocks until startup finishes and returns None if the
    // listener could not be bound, letting callers observe bind failures.
    if server.discovery_urls().is_none() {
        shutdown_flag.store(true, Ordering::Relaxed);
        write_bridge_shutdown.store(true, Ordering::Release);
        drop(bridge_tx);
        return Err(ServerError::Io(format!(
            "Failed to bind OPC UA server listener on {}:{}",
            cfg.bind_addr, cfg.port
        )));
    }

    let join_handle = tokio::spawn(async move {
        loop {
            match shutdown_rx.changed().await {
                Ok(()) => {
                    if *shutdown_rx.borrow() {
                        info!(
                            "Shutdown requested for native OPC UA server; signalling runner and write bridge"
                        );
                        write_bridge_shutdown.store(true, Ordering::Release);
                        shutdown_flag.store(true, Ordering::Relaxed);
                        break;
                    }
                }
                Err(_) => {
                    info!(
                        "Shutdown channel closed for native OPC UA server; signalling runner and write bridge"
                    );
                    write_bridge_shutdown.store(true, Ordering::Release);
                    shutdown_flag.store(true, Ordering::Relaxed);
                    break;
                }
            }
        }

        let _ = runner_handle.await;
        write_bridge_shutdown.store(true, Ordering::Release);
        drop(bridge_tx);
        Ok(())
    });

    Ok(crate::types::ServerHandle::new(
        shutdown_tx,
        join_handle,
        processing_thread,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_model::{TagDataType, TagDefinition, TagRegistry, TagValue};
    use open62541::ua;
    use std::sync::Arc;
    use std::sync::mpsc;
    use std::time::Duration;

    fn free_local_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .expect("bind ephemeral port")
            .local_addr()
            .expect("local addr")
            .port()
    }

    #[test]
    fn node_id_string_strips_namespace_prefix() {
        assert_eq!(node_id_string("ns=2;s=holding_u16"), "holding_u16");
        assert_eq!(node_id_string("ns=2;s=a;s=b"), "a;s=b");
        assert_eq!(node_id_string("plain"), "plain");
    }

    async fn tag_node_id(
        client: &open62541::AsyncClient,
        namespace_uri: &str,
        string_id: &str,
    ) -> ua::NodeId {
        let namespaces = client
            .read_value(&ua::NodeId::ns0(2255))
            .await
            .expect("read NamespaceArray")
            .value()
            .expect("NamespaceArray value")
            .to_array::<ua::String>()
            .expect("NamespaceArray is string array");
        let index = namespaces
            .iter()
            .position(|uri| uri.as_str() == Some(namespace_uri))
            .expect("namespace URI registered");
        ua::NodeId::string(u16::try_from(index).expect("ns index fits u16"), string_id)
    }

    /// Simulate a FINS-like tag data source.
    ///
    /// - **Read path**: creates a registry with a pre-populated UInt16 tag
    ///   (mimicking a FINS D-register read), then asserts that
    ///   `tagvalue_to_variant` produces the expected OPC UA variant.
    /// - **Write path**: constructs a `TagDataSource` wired to a bridge-write
    ///   channel, enqueues a `BridgeWrite` (the same way the real `write()`
    ///   callback does), and verifies the bridge-write payload is received
    ///   intact on the other end.
    /// #feature UA-READ, UA-WRITE, UA-TYPES
    #[tokio::test]
    async fn fins_read_write_through_datasource() {
        // -- Arrange: build a FINS-like registry with two D-register tags -----
        let defs = vec![
            TagDefinition::new(
                "ns=1;s=fins.D100",
                "PLC1.D100",
                "D100",
                TagDataType::UInt16,
                "PLC1",
            ),
            TagDefinition::new(
                "ns=1;s=fins.D101",
                "PLC1.D101",
                "D101",
                TagDataType::Float,
                "PLC1",
            ),
        ];
        let registry = Arc::new(TagRegistry::from_definitions(&defs).expect("build registry"));

        // -- Read path: register inspection via tagvalue_to_variant -----------
        //
        // The registry populates each tag with a zero-equivalent initial value
        // (UInt16(0), Float(0.0)). We verify the conversion helpers produce
        // correct OPC UA variants.
        let tag_d100 = registry.get_tag("ns=1;s=fins.D100").expect("tag exists");
        let variant_d100 =
            TagDataSource::tagvalue_to_variant(&tag_d100.value).expect("convert to variant");
        let scalar_d100: ua::UInt16 = variant_d100.to_scalar().expect("extract UInt16 scalar");
        assert_eq!(scalar_d100.value(), 0u16);

        let tag_d101 = registry.get_tag("ns=1;s=fins.D101").expect("tag exists");
        let variant_d101 =
            TagDataSource::tagvalue_to_variant(&tag_d101.value).expect("convert to variant");
        let scalar_d101: ua::Float = variant_d101.to_scalar().expect("extract Float scalar");
        assert!((scalar_d101.value() - 0.0f32).abs() < f32::EPSILON);

        // Also test reverse conversion: variant -> TagValue
        let recovered: TagValue =
            TagDataSource::variant_to_tagvalue(&variant_d100, &TagDataType::UInt16)
                .expect("reverse conversion");
        assert_eq!(recovered, TagValue::UInt16(0));

        // -- Write path: bridge-write channel enqueue -------------------------
        let (write_tx, write_rx) = mpsc::sync_channel::<BridgeWrite>(1);

        let _ds = TagDataSource::new(
            "ns=1;s=fins.D100".into(),
            registry.clone(),
            write_tx,
            WriteMode::QueuedAck,
            Duration::from_secs(1),
        );

        // Enqueue a write (same pattern as the real DataSource::write callback)
        let bridge = BridgeWrite {
            tag_id: "ns=1;s=fins.D100".into(),
            value: TagValue::UInt16(4660), // 0x1234 — classic FINS test value
            deadline: Instant::now() + Duration::from_secs(1),
            await_confirmation: false,
        };
        // The TagDataSource holds a clone of write_tx; we use the same channel.
        _ds.write_tx.try_send(bridge).expect("send bridge write");

        // Verify the bridge-write payload arrived intact
        let received = write_rx.recv().expect("receive bridge write");
        assert_eq!(received.tag_id, "ns=1;s=fins.D100");
        assert_eq!(received.value, TagValue::UInt16(4660));
        assert!(!received.await_confirmation);
    }

    /// Test that `variant_to_tagvalue` correctly converts OPC UA variants for
    /// all scalar types commonly used with Modbus register mappings, and that
    /// the roundtrip `TagValue → Variant → TagValue` is lossless for each type.
    /// #feature UA-TYPES
    #[tokio::test]
    async fn modbus_variant_conversion_all_types() {
        // ----- UInt16 (common Modbus holding register) -----------------------
        let v_uint16 = ua::Variant::scalar(ua::UInt16::new(12345u16));
        let tv = TagDataSource::variant_to_tagvalue(&v_uint16, &TagDataType::UInt16)
            .expect("convert UInt16");
        assert_eq!(tv, TagValue::UInt16(12345));

        let back = TagDataSource::tagvalue_to_variant(&tv).expect("roundtrip UInt16");
        let scalar: ua::UInt16 = back.to_scalar().expect("extract UInt16");
        assert_eq!(scalar.value(), 12345u16);

        // ----- Int16 (signed Modbus register) --------------------------------
        let v_int16 = ua::Variant::scalar(ua::Int16::new(-1i16));
        let tv = TagDataSource::variant_to_tagvalue(&v_int16, &TagDataType::Int16)
            .expect("convert Int16");
        assert_eq!(tv, TagValue::Int16(-1));

        // ----- Float (IEEE 754, common in Modbus 2-register mappings) --------
        let v_float = ua::Variant::scalar(ua::Float::new(std::f32::consts::PI));
        let tv = TagDataSource::variant_to_tagvalue(&v_float, &TagDataType::Float)
            .expect("convert Float");
        match &tv {
            TagValue::Float(f) => assert!((f - std::f32::consts::PI).abs() < f32::EPSILON),
            other => panic!("expected Float, got {:?}", other),
        }

        let back = TagDataSource::tagvalue_to_variant(&tv).expect("roundtrip Float");
        let scalar: ua::Float = back.to_scalar().expect("extract Float");
        assert!((scalar.value() - std::f32::consts::PI).abs() < f32::EPSILON);

        // ----- Int32 (Modbus 32-bit signed) ----------------------------------
        let v_int32 = ua::Variant::scalar(ua::Int32::new(-100_000i32));
        let tv = TagDataSource::variant_to_tagvalue(&v_int32, &TagDataType::Int32)
            .expect("convert Int32");
        assert_eq!(tv, TagValue::Int32(-100_000));

        let back = TagDataSource::tagvalue_to_variant(&tv).expect("roundtrip Int32");
        let scalar: ua::Int32 = back.to_scalar().expect("extract Int32");
        assert_eq!(scalar.value(), -100_000i32);

        // ----- UInt32 (Modbus 32-bit unsigned) -------------------------------
        let v_uint32 = ua::Variant::scalar(ua::UInt32::new(3_000_000_000u32));
        let tv = TagDataSource::variant_to_tagvalue(&v_uint32, &TagDataType::UInt32)
            .expect("convert UInt32");
        assert_eq!(tv, TagValue::UInt32(3_000_000_000));

        let back = TagDataSource::tagvalue_to_variant(&tv).expect("roundtrip UInt32");
        let scalar: ua::UInt32 = back.to_scalar().expect("extract UInt32");
        assert_eq!(scalar.value(), 3_000_000_000u32);

        // ----- Double (IEEE 754 64-bit) --------------------------------------
        let v_double = ua::Variant::scalar(ua::Double::new(std::f64::consts::PI));
        let tv = TagDataSource::variant_to_tagvalue(&v_double, &TagDataType::Double)
            .expect("convert Double");
        match &tv {
            TagValue::Double(d) => assert!((d - std::f64::consts::PI).abs() < f64::EPSILON),
            other => panic!("expected Double, got {:?}", other),
        }

        let back = TagDataSource::tagvalue_to_variant(&tv).expect("roundtrip Double");
        let scalar: ua::Double = back.to_scalar().expect("extract Double");
        assert!((scalar.value() - std::f64::consts::PI).abs() < f64::EPSILON);

        // ----- Int64 ---------------------------------------------------------
        let v_int64 = ua::Variant::scalar(ua::Int64::new(-9_223_372_036_854_775_807i64));
        let tv = TagDataSource::variant_to_tagvalue(&v_int64, &TagDataType::Int64)
            .expect("convert Int64");
        assert_eq!(tv, TagValue::Int64(-9_223_372_036_854_775_807));

        let back = TagDataSource::tagvalue_to_variant(&tv).expect("roundtrip Int64");
        let scalar: ua::Int64 = back.to_scalar().expect("extract Int64");
        assert_eq!(scalar.value(), -9_223_372_036_854_775_807i64);

        // ----- UInt64 --------------------------------------------------------
        let v_uint64 = ua::Variant::scalar(ua::UInt64::new(18_446_744_073_709_551_615u64));
        let tv = TagDataSource::variant_to_tagvalue(&v_uint64, &TagDataType::UInt64)
            .expect("convert UInt64");
        assert_eq!(tv, TagValue::UInt64(18_446_744_073_709_551_615));

        // ----- Bool ----------------------------------------------------------
        let v_bool = ua::Variant::scalar(ua::Boolean::new(true));
        let tv =
            TagDataSource::variant_to_tagvalue(&v_bool, &TagDataType::Bool).expect("convert Bool");
        assert_eq!(tv, TagValue::Bool(true));

        let back = TagDataSource::tagvalue_to_variant(&tv).expect("roundtrip Bool");
        let scalar: ua::Boolean = back.to_scalar().expect("extract Boolean");
        assert!(scalar.value());

        // ----- Type mismatch produces an error -------------------------------
        let v_float_as_int = ua::Variant::scalar(ua::Float::new(1.0f32));
        let err = TagDataSource::variant_to_tagvalue(&v_float_as_int, &TagDataType::UInt16)
            .expect_err("type mismatch should fail");
        assert!(err.contains("UInt16"), "error should mention UInt16: {err}");
    }

    /// Admission is bounded and carries one deadline plus the confirmation policy.
    /// #feature UA-WRITE
    #[test]
    fn write_admission_is_bounded() {
        let def = TagDefinition::new(
            "ns=1;s=tag.confirm",
            "ConfirmTag",
            "W200",
            TagDataType::UInt16,
            "PLC",
        );
        let registry = Arc::new(TagRegistry::from_definitions(&[def]).expect("build registry"));
        let (write_tx, write_rx) = mpsc::sync_channel::<BridgeWrite>(1);
        let ds = TagDataSource::new(
            "ns=1;s=tag.confirm".into(),
            registry,
            write_tx,
            WriteMode::ConfirmedAck,
            Duration::from_millis(500),
        );

        ds.enqueue_write(TagValue::UInt16(99))
            .expect("first write admitted");
        assert!(
            ds.enqueue_write(TagValue::UInt16(100)).is_err(),
            "a full admission queue must apply backpressure"
        );
        let received = write_rx.recv().expect("admitted write");
        assert!(received.await_confirmation);
        assert!(received.deadline > Instant::now());

        drop(write_rx);
        assert!(
            ds.enqueue_write(TagValue::UInt16(101)).is_err(),
            "a disconnected admission queue must reject writes"
        );
    }

    /// A pending PLC confirmation must not stall the open62541 iteration thread.
    /// #feature UA-WRITE, UA-READ
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pending_write_confirmation_does_not_block_opcua_reads() {
        let mut def = TagDefinition::new(
            "ns=1;s=tag.slow",
            "SlowTag",
            "W400",
            TagDataType::UInt16,
            "PLC",
        );
        def.writable = true;
        let registry = Arc::new(TagRegistry::from_definitions(&[def]).expect("build registry"));

        let write_handler: WriteHandlerArc = Arc::new(|req: WriteRequest| async move {
            assert!(req.await_confirmation);
            assert!(req.deadline.is_some());
            std::future::pending::<()>().await;
            Ok(())
        });

        let mut cfg = OpcUaConfig::default_local();
        cfg.bind_addr = "127.0.0.1".into();
        cfg.port = free_local_port();
        cfg.write_confirm_timeout_ms = 150;
        let namespace_uri = cfg.namespace_uri.clone();
        let endpoint = cfg.endpoint_url();

        let handle =
            start_native_server(cfg, registry, write_handler, None).expect("start native server");

        let outcome = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(async {
            let endpoint_for_connect = endpoint.clone();
            let client = tokio::task::spawn_blocking(move || {
                let mut last_err = None;
                for _ in 0..60 {
                    match open62541::ClientBuilder::default()
                        .timeout(Duration::from_secs(5))
                        .connect(&endpoint_for_connect)
                    {
                        Ok(c) => return c,
                        Err(e) => {
                            last_err = Some(e);
                            std::thread::sleep(Duration::from_millis(50));
                        }
                    }
                }
                panic!("client failed to connect: {last_err:?}");
            })
            .await
            .expect("connect task");
            let async_client = client.into_async();
            let node_id = tag_node_id(&async_client, &namespace_uri, "tag.slow").await;

            async_client
                .write_value(
                    &node_id,
                    &ua::DataValue::new(ua::Variant::scalar(ua::UInt16::new(42))),
                )
                .await
                .expect("write is acknowledged after bounded admission");

            tokio::time::timeout(
                Duration::from_millis(100),
                async_client.read_value(&node_id),
            )
            .await
            .expect("read remains responsive while driver confirmation is pending")
            .expect("read request succeeds");

            async_client.disconnect().await;
        }))
        .await;

        handle.shutdown().expect("shutdown");
        tokio::time::timeout(Duration::from_secs(2), handle.wait())
            .await
            .expect("server stops within timeout")
            .expect("server exit");

        outcome.unwrap_or_else(|payload| std::panic::resume_unwind(payload));
    }
}
