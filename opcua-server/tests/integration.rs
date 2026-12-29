//! Integration tests for the `opcua-server` crate.
//!
//! These tests exercise the public `opcua_server::Server` facade — lifecycle,
//! endpoint security policies, access control, and tag quality mapping — without
//! access to `pub(crate)` internals or building standalone open62541 servers.

use std::sync::Arc;
use std::time::Duration;

use core_model::{TagDataType, TagDefinition, TagQuality, TagRegistry, TagValue};
use opcua_server::{
    OpcUaConfig, SecurityMode, SecurityPolicy, Server, ServerError, ServerHandle, WriteHandler,
};
use open62541::{ClientBuilder, ua};
use time::OffsetDateTime;

fn free_local_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .expect("local addr")
        .port()
}

fn make_registry(tag_id: &str, writable: bool) -> Arc<TagRegistry> {
    let mut def = TagDefinition::new(tag_id, "TestTag", "D100", TagDataType::UInt16, "PLC1");
    def.writable = writable;
    Arc::new(TagRegistry::from_definitions(&[def]).expect("build registry"))
}

fn ok_write_handler() -> Arc<dyn WriteHandler> {
    Arc::new(|_req| async { Ok(()) })
}

fn base_config() -> OpcUaConfig {
    let mut cfg = OpcUaConfig::default_local();
    cfg.bind_addr = "127.0.0.1".into();
    cfg.port = free_local_port();
    cfg
}

fn wait_tcp_ready(endpoint: &str) {
    let port: u16 = endpoint
        .rsplit(':')
        .next()
        .and_then(|p| p.parse().ok())
        .expect("endpoint port");
    let target = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    for _ in 0..60 {
        if std::net::TcpStream::connect_timeout(&target, Duration::from_millis(200)).is_ok() {
            std::thread::sleep(Duration::from_millis(50));
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("server TCP port did not become ready for {endpoint}");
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

async fn connect_retry(
    connect_fn: impl Fn() -> open62541::Result<open62541::Client> + Send + Sync + 'static,
    endpoint: &str,
) -> open62541::Client {
    let connect_fn: Arc<dyn Fn() -> open62541::Result<open62541::Client> + Send + Sync> =
        Arc::new(connect_fn);
    let mut last_err = None;
    for _ in 0..60 {
        let cf = Arc::clone(&connect_fn);
        let attempt = tokio::task::spawn_blocking(move || cf()).await;
        match attempt {
            Ok(Ok(client)) => return client,
            Ok(Err(e)) => last_err = Some(e),
            Err(join_err) => panic!("connect task panicked: {join_err}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("client failed to connect to {endpoint} within timeout: {last_err:?}");
}

async fn stop_server(handle: ServerHandle) {
    handle.shutdown().expect("shutdown signal");
    tokio::time::timeout(Duration::from_secs(10), handle.wait())
        .await
        .expect("server stopped within timeout")
        .expect("server exited cleanly");
}

async fn run_test_with_handles<F: std::future::Future<Output = ()>>(
    handles: Vec<ServerHandle>,
    body: F,
) {
    let outcome = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(body)).await;
    for handle in handles {
        stop_server(handle).await;
    }
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
}

/// Freshly registered tags have `TagQuality::Initializing`. A client reading
/// through `opcua_server::Server` must receive a non-Good status code rather
/// than a placeholder value masquerading as Good, and must see Good once the
/// tag transitions to `TagQuality::Good`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn initializing_read_is_non_good_over_opcua() {
    let tag_id = "ns=2;s=init.tag";
    let registry = make_registry(tag_id, false);
    assert_eq!(
        registry.get_tag(tag_id).expect("tag").quality,
        TagQuality::Initializing,
        "fresh tag must start in Initializing quality"
    );

    let cfg = base_config();
    let namespace_uri = cfg.namespace_uri.clone();
    let endpoint = cfg.endpoint_url();
    let server = Server::new(Arc::new(cfg), registry.clone(), ok_write_handler());
    let handle = server.start().expect("start plaintext server");
    run_test_with_handles(vec![handle], async {
        let client_ep = endpoint.clone();
        let client = connect_retry(
            move || ClientBuilder::default().connect(&client_ep),
            &endpoint,
        )
        .await;
        let async_client = client.into_async();
        let node_id = tag_node_id(&async_client, &namespace_uri, "init.tag").await;

        let dv = async_client
            .read_value(&node_id)
            .await
            .expect("read initializing tag");
        let status = dv.status().expect("initializing read has status code");
        assert!(
            !status.is_good(),
            "Initializing tag read must not report Good, got {}",
            status.name()
        );

        registry
            .update_tag_value(
                tag_id,
                TagValue::UInt16(77),
                TagQuality::Good,
                OffsetDateTime::now_utc(),
            )
            .expect("update tag to Good");
        let dv_good = async_client
            .read_value(&node_id)
            .await
            .expect("read good tag");
        assert!(
            dv_good.status().expect("status present").is_good(),
            "Good tag read must report Good status"
        );
        let scalar: ua::UInt16 = dv_good
            .value()
            .expect("variant")
            .to_scalar()
            .expect("UInt16 scalar");
        assert_eq!(scalar.value(), 77);

        async_client.disconnect().await;
    })
    .await;
}

/// Secure configurations must fail closed until exact endpoint and trust-store
/// enforcement is implemented; startup must never fall back to plaintext or accept-all.
/// #feature UA-SEC-POLICIES, UA-SECURE-CONV, UA-SEC-SIGN, UA-SEC-ENCRYPT
#[test]
fn secure_server_configuration_fails_closed() {
    for mode in [SecurityMode::SignAndEncrypt, SecurityMode::Sign] {
        let mut cfg = base_config();
        cfg.security_mode = mode;
        cfg.security_policy = SecurityPolicy::Basic256Sha256;
        let server = Server::new(
            Arc::new(cfg),
            make_registry("ns=2;s=secure.tag", false),
            ok_write_handler(),
        );
        assert!(
            matches!(server.start(), Err(ServerError::Config(_))),
            "{mode:?} must be rejected instead of exposing unenforceable endpoints"
        );
    }
}

/// `Server::start()` (no login callback, as used by runtime) must still apply
/// `anonymous_enabled = false` and reject anonymous sessions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn anonymous_disabled_without_login_callback_rejects_anonymous() {
    let mut cfg = base_config();
    cfg.anonymous_enabled = false;
    cfg.username_password_enabled = false;
    let endpoint = cfg.endpoint_url();

    let server = Server::new(
        Arc::new(cfg),
        make_registry("ns=2;s=t", false),
        ok_write_handler(),
    );
    let handle = server.start().expect("server with anonymous=false starts");
    run_test_with_handles(vec![handle], async {
        let url_for_anon = endpoint.clone();
        let anon_result = tokio::task::spawn_blocking(move || {
            // Wait until the TCP listener is accepting connections before testing
            // an anonymous session, so the error comes from session activation.
            wait_tcp_ready(&url_for_anon);
            ClientBuilder::default()
                .timeout(Duration::from_secs(3))
                .connect(&url_for_anon)
        })
        .await
        .expect("anon connect task");

        match anon_result {
            Ok(client) => {
                client.disconnect();
                panic!("anonymous client connected despite anonymous_enabled=false");
            }
            Err(err) => assert!(
                err.status_code().is_bad() || err.status_code().is_uncertain(),
                "anonymous rejection must carry a non-Good status code: {err}"
            ),
        }

        // Positive control: with anonymous_enabled = true an anonymous client connects.
        let mut open_cfg = base_config();
        open_cfg.anonymous_enabled = true;
        let open_endpoint = open_cfg.endpoint_url();
        let open_server = Server::new(
            Arc::new(open_cfg),
            make_registry("ns=2;s=t", false),
            ok_write_handler(),
        );
        let open_handle = open_server.start().expect("start anonymous-allowed server");
        let open_client_ep = open_endpoint.clone();
        let open_client = connect_retry(
            move || ClientBuilder::default().connect(&open_client_ep),
            &open_endpoint,
        )
        .await;
        open_client.disconnect();
        stop_server(open_handle).await;
    })
    .await;
}

/// `start_with_login_cb` must pass `anonymous_enabled` through to the access
/// control plugin rather than defaulting to allow-anonymous.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn login_callback_honors_anonymous_enabled_flag() {
    let mut cfg = base_config();
    cfg.anonymous_enabled = false;
    cfg.username_password_enabled = true;
    let endpoint = cfg.endpoint_url();

    let login_cb: opcua_server::LoginCallback = Arc::new(|username, password| {
        if username.as_str() == Some("operator") && password.as_bytes() == Some(b"secret-pw") {
            ua::StatusCode::GOOD
        } else {
            ua::StatusCode::BADUSERACCESSDENIED
        }
    });

    let server = Server::new(
        Arc::new(cfg),
        make_registry("ns=2;s=t", false),
        ok_write_handler(),
    );
    let handle = server
        .start_with_login_cb(Some(login_cb.clone()))
        .expect("start with login callback");
    run_test_with_handles(vec![handle], async {
        let anon_ep = endpoint.clone();
        let anon_login = tokio::task::spawn_blocking(move || {
            wait_tcp_ready(&anon_ep);
            ClientBuilder::default().connect(&anon_ep)
        })
        .await
        .expect("anon login task");
        if let Ok(client) = anon_login {
            client.disconnect();
            panic!("anonymous login must be rejected when anonymous_enabled=false");
        }
    })
    .await;

    // Positive control with the same callback and anonymous_enabled = true.
    let mut open_cfg = base_config();
    open_cfg.anonymous_enabled = true;
    open_cfg.username_password_enabled = true;
    let open_endpoint = open_cfg.endpoint_url();
    let open_server = Server::new(
        Arc::new(open_cfg),
        make_registry("ns=2;s=t", false),
        ok_write_handler(),
    );
    let open_handle = open_server
        .start_with_login_cb(Some(login_cb))
        .expect("start open server with login callback");
    run_test_with_handles(vec![open_handle], async {
        let open_ep = open_endpoint.clone();
        let open_client = connect_retry(
            move || ClientBuilder::default().connect(&open_ep),
            &open_endpoint,
        )
        .await;
        open_client.disconnect();
    })
    .await;
}

/// Dropping/waiting on the handle must stop the server without an explicit shutdown call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wait_stops_server_without_explicit_shutdown() {
    let cfg = base_config();
    let port = cfg.port;
    let endpoint = cfg.endpoint_url();
    let server = Server::new(
        Arc::new(cfg),
        make_registry("ns=2;s=wait.stop", false),
        ok_write_handler(),
    );
    let handle = server.start().expect("start server");
    let ready_ep = endpoint.clone();
    tokio::task::spawn_blocking(move || wait_tcp_ready(&ready_ep))
        .await
        .expect("readiness task");

    tokio::time::timeout(Duration::from_secs(10), handle.wait())
        .await
        .expect("wait must stop the server without explicit shutdown")
        .expect("server exited cleanly");

    let target = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    assert!(
        std::net::TcpStream::connect_timeout(&target, Duration::from_millis(200)).is_err(),
        "listener must be closed after wait() returns"
    );
}

/// Tags whose ids derive the same OPC UA string NodeId must fail startup.
#[tokio::test]
async fn duplicate_opcua_node_ids_are_rejected() {
    let defs = vec![
        TagDefinition::new("ns=2;s=dup", "DupA", "D100", TagDataType::UInt16, "PLC1"),
        TagDefinition::new("ns=3;s=dup", "DupB", "D101", TagDataType::UInt16, "PLC1"),
    ];
    let registry = Arc::new(TagRegistry::from_definitions(&defs).expect("registry"));
    let server = Server::new(Arc::new(base_config()), registry, ok_write_handler());
    let err = server
        .start()
        .err()
        .expect("duplicate NodeIds must be rejected");
    assert!(
        matches!(&err, ServerError::Config(msg) if msg.contains("Duplicate OPC UA NodeId")),
        "unexpected start error: {err}"
    );
}

/// Startup must fail synchronously when the configured listener cannot bind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bind_failure_is_reported_by_start() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("hold port");
    let port = listener.local_addr().expect("local addr").port();
    let mut cfg = base_config();
    cfg.port = port;

    let server = Server::new(
        Arc::new(cfg),
        make_registry("ns=2;s=bind.fail", false),
        ok_write_handler(),
    );
    let err = server
        .start()
        .err()
        .expect("starting on an occupied port must fail");
    assert!(
        matches!(&err, ServerError::Io(msg) if msg.contains("Failed to bind")),
        "unexpected start error: {err}"
    );
    drop(listener);
}

/// Unsupported trust-store / key-length settings, contradictory mode/policy
/// combinations, and missing login callbacks must fail startup explicitly.
#[test]
fn unsupported_security_settings_fail_startup() {
    let base_server = |cfg: OpcUaConfig| {
        Server::new(
            Arc::new(cfg),
            make_registry("ns=2;s=t", false),
            ok_write_handler(),
        )
    };

    let mut cfg = base_config();
    cfg.username_password_enabled = true;
    assert!(matches!(
        base_server(cfg).start(),
        Err(ServerError::Config(_))
    ));

    let mut cfg = base_config();
    cfg.certificates.trust_store_dir = Some("/tmp/trust".into());
    assert!(matches!(
        base_server(cfg).start(),
        Err(ServerError::Config(_))
    ));

    let mut cfg = base_config();
    cfg.certificates.reject_store_dir = Some("/tmp/reject".into());
    assert!(matches!(
        base_server(cfg).start(),
        Err(ServerError::Config(_))
    ));

    let mut cfg = base_config();
    cfg.certificates.min_key_length = 4096;
    assert!(matches!(
        base_server(cfg).start(),
        Err(ServerError::Config(_))
    ));

    let mut cfg = base_config();
    cfg.security_mode = SecurityMode::SignAndEncrypt;
    cfg.security_policy = SecurityPolicy::None;
    assert!(matches!(
        base_server(cfg).start(),
        Err(ServerError::Config(_))
    ));

    let mut cfg = base_config();
    cfg.security_mode = SecurityMode::None;
    cfg.security_policy = SecurityPolicy::Basic256Sha256;
    assert!(matches!(
        base_server(cfg).start(),
        Err(ServerError::Config(_))
    ));
}
