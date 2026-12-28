//! Integration tests for the FINS/TCP driver using an in-process fake PLC server.

use core_model::{TagDataType, TagDefinition, TagQuality, TagRegistry, TagValue, WordOrder};
use driver_common::ProtocolDriver;
use driver_fins::{FinsConfig, FinsDriver, TagMapping, WriteRequest};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use time::OffsetDateTime;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

const CLIENT_NODE: u8 = 0x11;
const SERVER_NODE: u8 = 0x05;

fn tcp_response(fins_frame: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(16 + fins_frame.len());
    out.extend_from_slice(b"FINS");
    out.extend_from_slice(&(8u32 + fins_frame.len() as u32).to_be_bytes());
    out.extend_from_slice(&2u32.to_be_bytes());
    out.extend_from_slice(&0u32.to_be_bytes());
    out.extend_from_slice(fins_frame);
    out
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

async fn perform_node_handshake(socket: &mut TcpStream, client_node: u8, server_node: u8) {
    let mut request = [0u8; 20];
    socket
        .read_exact(&mut request)
        .await
        .expect("read node handshake request");
    assert_eq!(
        request,
        [
            b'F', b'I', b'N', b'S', 0x00, 0x00, 0x00, 0x0C, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ]
    );

    let mut response = [0u8; 24];
    response[0..4].copy_from_slice(b"FINS");
    response[4..8].copy_from_slice(&16u32.to_be_bytes());
    response[8..12].copy_from_slice(&1u32.to_be_bytes());
    response[12..16].copy_from_slice(&0u32.to_be_bytes());
    response[16..20].copy_from_slice(&u32::from(client_node).to_be_bytes());
    response[20..24].copy_from_slice(&u32::from(server_node).to_be_bytes());
    socket
        .write_all(&response)
        .await
        .expect("write node handshake response");
}

async fn read_request_frame(socket: &mut TcpStream) -> (usize, Vec<u8>) {
    let mut header = [0u8; 16];
    socket.read_exact(&mut header).await.expect("read header");
    assert_eq!(&header[0..4], b"FINS");
    let length = u32::from_be_bytes(header[4..8].try_into().unwrap()) as usize;
    let command = u32::from_be_bytes(header[8..12].try_into().unwrap());
    let error = u32::from_be_bytes(header[12..16].try_into().unwrap());
    assert_eq!(command, 2, "expected FINS/TCP frame command");
    assert_eq!(error, 0, "expected zero FINS/TCP error code on request");
    assert!(length >= 8, "length must include command and error fields");
    let mut frame = vec![0u8; length - 8];
    socket.read_exact(&mut frame).await.expect("read frame");
    (length, frame)
}

fn make_driver_with_timeout(
    addr: SocketAddr,
    mappings: Vec<TagMapping>,
    io_timeout_ms: u64,
) -> (FinsDriver, Arc<TagRegistry>) {
    let defs: Vec<_> = mappings
        .iter()
        .map(|m| {
            TagDefinition::new(
                m.tag_id.as_ref(),
                m.tag_id.as_ref(),
                "D100",
                m.data_type.clone(),
                "plc",
            )
        })
        .collect();
    let registry = Arc::new(TagRegistry::from_definitions(&defs).expect("registry"));
    let mut config = FinsConfig::new("plc", addr, mappings);
    config.io_timeout_ms = io_timeout_ms;
    (FinsDriver::new(config, registry.clone()), registry)
}

fn make_driver(addr: SocketAddr, mappings: Vec<TagMapping>) -> (FinsDriver, Arc<TagRegistry>) {
    make_driver_with_timeout(addr, mappings, 2000)
}

async fn expect_read_and_respond(socket: &mut TcpStream, data: &[u8]) {
    let (_length, frame) = read_request_frame(socket).await;
    assert_eq!(
        &frame[10..12],
        &[0x01, 0x01],
        "expected FINS memory read as first frame after write drain"
    );
    let sid = frame[9];
    let response = fins_response_frame(0xC0, CLIENT_NODE, SERVER_NODE, sid, [0x01, 0x01], 0, data);
    socket
        .write_all(&tcp_response(&response))
        .await
        .expect("write read response");
}

/// #feature DRV-FINS, UA-READ
#[tokio::test]
async fn read_cycle_uses_16_byte_header_and_correct_d100_encoding() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        perform_node_handshake(&mut socket, CLIENT_NODE, SERVER_NODE).await;
        let (length, frame) = read_request_frame(&mut socket).await;
        // FINS header (10) + command (2) + memory read params (6).
        assert_eq!(length, 8 + 18);
        assert_eq!(frame.len(), 18);
        assert_eq!(frame[0], 0x80);
        assert_eq!(
            frame[4], SERVER_NODE,
            "DA1 must be the assigned server node"
        );
        assert_eq!(
            frame[7], CLIENT_NODE,
            "SA1 must be the assigned client node"
        );
        assert_eq!(frame[10..12], [0x01, 0x01]);
        assert_eq!(frame[12..18], [0x82, 0x00, 0x64, 0x00, 0x00, 0x01]);

        let sid = frame[9];
        let response_frame = fins_response_frame(
            0xC0,
            CLIENT_NODE,
            SERVER_NODE,
            sid,
            [0x01, 0x01],
            0,
            &[0xAB, 0xCD],
        );
        socket
            .write_all(&tcp_response(&response_frame))
            .await
            .expect("write response");
    });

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
    let (driver, registry) = make_driver(addr, vec![mapping]);

    driver.read_cycle().await.expect("read cycle");
    server.await.expect("server task");

    let tag = registry.get_tag("tag").expect("tag exists");
    assert_eq!(*tag.value, TagValue::UInt16(0xABCD));
    assert_eq!(tag.quality, TagQuality::Good);
}

/// #feature DRV-FINS, UA-QUALITY
#[tokio::test]
async fn end_code_marks_group_error_and_continues_remaining_groups() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        perform_node_handshake(&mut socket, CLIENT_NODE, SERVER_NODE).await;

        let (_length, first) = read_request_frame(&mut socket).await;
        assert_eq!(first[10..12], [0x01, 0x01]);
        assert_eq!(first[12..18], [0x82, 0x00, 0x64, 0x00, 0x00, 0x01]);
        let first_sid = first[9];
        let error_frame = fins_response_frame(
            0xC0,
            CLIENT_NODE,
            SERVER_NODE,
            first_sid,
            [0x01, 0x01],
            0x1101,
            &[],
        );
        socket
            .write_all(&tcp_response(&error_frame))
            .await
            .expect("write error response");

        let (_length, second) = read_request_frame(&mut socket).await;
        assert_eq!(second[10..12], [0x01, 0x01]);
        assert_eq!(second[12..18], [0x82, 0x00, 0xC8, 0x00, 0x00, 0x01]);
        let second_sid = second[9];
        let good_frame = fins_response_frame(
            0xC0,
            CLIENT_NODE,
            SERVER_NODE,
            second_sid,
            [0x01, 0x01],
            0,
            &[0x00, 0x2A],
        );
        socket
            .write_all(&tcp_response(&good_frame))
            .await
            .expect("write good response");
    });

    let mappings = vec![
        TagMapping::new(
            "a",
            0x82,
            100,
            0,
            1,
            false,
            WordOrder::ABCD,
            TagDataType::UInt16,
        ),
        TagMapping::new(
            "b",
            0x82,
            200,
            0,
            1,
            false,
            WordOrder::ABCD,
            TagDataType::UInt16,
        ),
    ];
    let (driver, registry) = make_driver(addr, mappings);
    let now = OffsetDateTime::now_utc();
    for id in ["a", "b"] {
        registry
            .update_tag_value(id, TagValue::UInt16(1), TagQuality::Good, now)
            .expect("seed good quality");
    }

    driver.read_cycle().await.expect("end code must be local");
    server.await.expect("server task");

    let a = registry.get_tag("a").expect("tag a");
    assert_eq!(a.quality, TagQuality::Error("FINS end code: 0x1101".into()));
    let b = registry.get_tag("b").expect("tag b");
    assert_eq!(b.quality, TagQuality::Good);
    assert_eq!(*b.value, TagValue::UInt16(0x002A));
}

/// #feature DRV-FINS, UA-QUALITY
#[tokio::test]
async fn per_tag_decode_failure_does_not_fail_cycle() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        perform_node_handshake(&mut socket, CLIENT_NODE, SERVER_NODE).await;
        // The group reads two words, but the response only carries one.
        expect_read_and_respond(&mut socket, &[0x00, 0x2A]).await;
    });

    let mappings = vec![
        TagMapping::new(
            "a",
            0x82,
            100,
            0,
            1,
            false,
            WordOrder::ABCD,
            TagDataType::UInt16,
        ),
        TagMapping::new(
            "b",
            0x82,
            101,
            0,
            1,
            false,
            WordOrder::ABCD,
            TagDataType::UInt16,
        ),
    ];
    let (driver, registry) = make_driver(addr, mappings);

    driver.read_cycle().await.expect("cycle continues");
    server.await.expect("server task");

    let a = registry.get_tag("a").expect("tag a");
    assert_eq!(a.quality, TagQuality::Good);
    assert_eq!(*a.value, TagValue::UInt16(0x002A));
    match &registry.get_tag("b").expect("tag b").quality {
        TagQuality::Error(msg) => assert!(
            msg.contains("decode_failed"),
            "unexpected decode error: {msg}"
        ),
        other => panic!("expected Error quality for tag b, got {other:?}"),
    }
}

/// #feature DRV-FINS, UA-QUALITY
#[tokio::test]
async fn end_code_on_coalesced_group_isolates_failing_mapping() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        perform_node_handshake(&mut socket, CLIENT_NODE, SERVER_NODE).await;
        for _ in 0..5 {
            let (_length, frame) = read_request_frame(&mut socket).await;
            assert_eq!(frame[10..12], [0x01, 0x01]);
            let sid = frame[9];
            let start = u16::from_be_bytes([frame[13], frame[14]]) as u32;
            let qty = u16::from_be_bytes([frame[16], frame[17]]) as u32;
            let end = start + qty - 1;
            if (start..=end).contains(&101) {
                let response = fins_response_frame(
                    0xC0,
                    CLIENT_NODE,
                    SERVER_NODE,
                    sid,
                    [0x01, 0x01],
                    0x1102,
                    &[],
                );
                socket
                    .write_all(&tcp_response(&response))
                    .await
                    .expect("error response");
            } else {
                let mut data = Vec::new();
                for word in start..=end {
                    let value: u16 = match word {
                        100 => 0x000A,
                        102 => 0x000C,
                        _ => 0,
                    };
                    data.extend_from_slice(&value.to_be_bytes());
                }
                let response = fins_response_frame(
                    0xC0,
                    CLIENT_NODE,
                    SERVER_NODE,
                    sid,
                    [0x01, 0x01],
                    0,
                    &data,
                );
                socket
                    .write_all(&tcp_response(&response))
                    .await
                    .expect("read response");
            }
        }
    });

    let mappings = vec![
        TagMapping::new(
            "a",
            0x82,
            100,
            0,
            1,
            false,
            WordOrder::ABCD,
            TagDataType::UInt16,
        ),
        TagMapping::new(
            "bad",
            0x82,
            101,
            0,
            1,
            false,
            WordOrder::ABCD,
            TagDataType::UInt16,
        ),
        TagMapping::new(
            "c",
            0x82,
            102,
            0,
            1,
            false,
            WordOrder::ABCD,
            TagDataType::UInt16,
        ),
    ];
    let (driver, registry) = make_driver(addr, mappings);

    driver.read_cycle().await.expect("isolated read cycle");
    server.await.expect("server task");

    assert_eq!(registry.get_tag("a").unwrap().quality, TagQuality::Good);
    assert_eq!(
        *registry.get_tag("a").unwrap().value,
        TagValue::UInt16(0x000A)
    );
    assert_eq!(
        registry.get_tag("bad").unwrap().quality,
        TagQuality::Error("FINS end code: 0x1102".into())
    );
    assert_eq!(registry.get_tag("c").unwrap().quality, TagQuality::Good);
    assert_eq!(
        *registry.get_tag("c").unwrap().value,
        TagValue::UInt16(0x000C)
    );
}

/// #feature DRV-FINS, UA-QUALITY
#[tokio::test]
async fn global_end_code_split_requests_are_bounded() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        perform_node_handshake(&mut socket, CLIENT_NODE, SERVER_NODE).await;
        let mut requests = 0usize;
        loop {
            let Ok((_length, frame)) =
                tokio::time::timeout(Duration::from_millis(250), read_request_frame(&mut socket))
                    .await
            else {
                break;
            };
            requests += 1;
            let sid = frame[9];
            let response = fins_response_frame(
                0xC0,
                CLIENT_NODE,
                SERVER_NODE,
                sid,
                [0x01, 0x01],
                0x1101,
                &[],
            );
            socket
                .write_all(&tcp_response(&response))
                .await
                .expect("error response");
        }
        requests
    });

    let ids: Vec<String> = (0..64).map(|i| format!("tag{i}")).collect();
    let mappings: Vec<TagMapping> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            TagMapping::new(
                id.clone(),
                0x82,
                i as u32,
                0,
                1,
                false,
                WordOrder::ABCD,
                TagDataType::UInt16,
            )
        })
        .collect();
    let (driver, registry) = make_driver(addr, mappings);

    driver.read_cycle().await.expect("bounded read cycle");
    let requests = server.await.expect("server task");
    assert!(
        requests <= 33,
        "split retries must be bounded by the 32-request budget, got {requests}"
    );
    for id in &ids {
        assert!(
            matches!(registry.get_tag(id).unwrap().quality, TagQuality::Error(_)),
            "tag {id} should be marked Error"
        );
    }
}

/// #feature DRV-FINS, UA-WRITE
#[tokio::test]
async fn malformed_write_response_drops_cached_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.expect("accept first");
        perform_node_handshake(&mut first, CLIENT_NODE, SERVER_NODE).await;
        let (_length, frame) = read_request_frame(&mut first).await;
        assert_eq!(frame[10..12], [0x01, 0x02]);
        let sid = frame[9];
        let malformed =
            fins_response_frame(0xC0, CLIENT_NODE, SERVER_NODE, sid, [0x01, 0x09], 0, &[]);
        first
            .write_all(&tcp_response(&malformed))
            .await
            .expect("malformed response");
        drop(first);

        let (mut second, _) = listener.accept().await.expect("accept second");
        perform_node_handshake(&mut second, CLIENT_NODE, SERVER_NODE).await;
        expect_read_and_respond(&mut second, &[0x00, 0x2A]).await;
    });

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
    let (driver, registry) = make_driver(addr, vec![mapping]);
    let (reply_tx, reply_rx) = oneshot::channel();
    driver
        .write_sender()
        .send(WriteRequest::new("tag", TagValue::UInt16(7)).with_reply(reply_tx))
        .await
        .expect("enqueue write");

    driver
        .read_cycle()
        .await
        .expect("cycle reconnects after malformed write response");
    server.await.expect("server task");

    let reply = reply_rx.await.expect("write reply");
    assert!(
        reply
            .expect_err("malformed response must fail write")
            .contains("Parse error"),
        "unexpected write failure"
    );
    let tag = registry.get_tag("tag").expect("tag");
    assert_eq!(tag.quality, TagQuality::Good);
    assert_eq!(*tag.value, TagValue::UInt16(0x002A));
}

/// #feature DRV-FINS, UA-READ
#[tokio::test]
async fn distinct_bool_bits_in_same_word_are_decoded_in_one_read() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        perform_node_handshake(&mut socket, CLIENT_NODE, SERVER_NODE).await;
        expect_read_and_respond(&mut socket, &[0x00, 0x0A]).await;
    });

    let mappings = vec![
        TagMapping::new(
            "bit1",
            0x82,
            100,
            1,
            1,
            false,
            WordOrder::ABCD,
            TagDataType::Bool,
        ),
        TagMapping::new(
            "bit3",
            0x82,
            100,
            3,
            1,
            false,
            WordOrder::ABCD,
            TagDataType::Bool,
        ),
    ];
    let (driver, registry) = make_driver(addr, mappings);
    driver
        .validate()
        .expect("distinct Bool bits share a FINS word");

    driver.read_cycle().await.expect("single read cycle");
    server.await.expect("server task");

    let bit1 = registry.get_tag("bit1").expect("bit1");
    let bit3 = registry.get_tag("bit3").expect("bit3");
    assert_eq!(bit1.quality, TagQuality::Good);
    assert_eq!(*bit1.value, TagValue::Bool(true));
    assert_eq!(bit3.quality, TagQuality::Good);
    assert_eq!(*bit3.value, TagValue::Bool(true));
}

/// #feature DRV-FINS, UA-QUALITY
#[tokio::test]
async fn stalled_handshake_returns_bounded_timeout_and_marks_tags_non_good() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let (release_tx, release_rx) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let (_socket, _) = listener.accept().await.expect("accept");
        let _ = release_rx.await;
    });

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
    let (driver, registry) = make_driver_with_timeout(addr, vec![mapping], 100);
    let now = OffsetDateTime::now_utc();
    registry
        .update_tag_value("tag", TagValue::UInt16(1), TagQuality::Good, now)
        .expect("seed good quality");

    let started = Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(2), driver.read_cycle())
        .await
        .expect("read cycle must not hang on a stalled handshake");
    let err = result.expect_err("stalled handshake must fail");
    assert!(
        err.to_string().contains("Timeout"),
        "unexpected error: {err}"
    );
    assert!(started.elapsed() < Duration::from_secs(2));

    let _ = release_tx.send(());
    server.await.expect("server task");

    let tag = registry.get_tag("tag").expect("tag exists");
    assert_ne!(
        tag.quality,
        TagQuality::Good,
        "tag must not remain Good after a failed connect"
    );
}

/// #feature DRV-FINS, UA-WRITE
#[tokio::test]
async fn expired_queued_write_emits_no_fins_write_command() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        perform_node_handshake(&mut socket, CLIENT_NODE, SERVER_NODE).await;
        expect_read_and_respond(&mut socket, &[0x00, 0x01]).await;
    });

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
    let (driver, _registry) = make_driver(addr, vec![mapping]);

    let deadline = Instant::now();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let (reply_tx, reply_rx) = oneshot::channel();
    let req = WriteRequest::new("tag", TagValue::UInt16(42))
        .with_reply(reply_tx)
        .with_deadline(deadline);
    driver
        .write_sender()
        .send(req)
        .await
        .expect("enqueue expired write");

    driver
        .read_cycle()
        .await
        .expect("read cycle should still run");
    server.await.expect("server task");

    let reply = reply_rx
        .await
        .expect("reply channel should receive a result");
    let msg = reply.expect_err("expired write must return an error");
    assert!(msg.contains("expired"), "unexpected reply: {msg}");
}

/// #feature DRV-FINS, UA-WRITE
#[tokio::test]
async fn oversized_variable_write_emits_no_fins_write_command() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        perform_node_handshake(&mut socket, CLIENT_NODE, SERVER_NODE).await;
        expect_read_and_respond(&mut socket, b"AB").await;
    });

    let mapping = TagMapping::new(
        "tag",
        0x82,
        100,
        0,
        1,
        true,
        WordOrder::ABCD,
        TagDataType::String,
    );
    let (driver, registry) = make_driver(addr, vec![mapping]);

    let (reply_tx, reply_rx) = oneshot::channel();
    let req = WriteRequest::new("tag", TagValue::String("ABCD".to_string())).with_reply(reply_tx);
    driver
        .write_sender()
        .send(req)
        .await
        .expect("enqueue oversized write");

    driver
        .read_cycle()
        .await
        .expect("read cycle should still run");
    server.await.expect("server task");

    let reply = reply_rx
        .await
        .expect("reply channel should receive a result");
    let msg = reply.expect_err("oversized write must return an error");
    assert!(msg.contains("word_count"), "unexpected reply: {msg}");

    let tag = registry.get_tag("tag").expect("tag exists");
    assert_eq!(tag.quality, TagQuality::Good);
}

/// #feature DRV-FINS, UA-WRITE
#[tokio::test]
async fn under_width_string_write_pads_to_mapping_width() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        perform_node_handshake(&mut socket, CLIENT_NODE, SERVER_NODE).await;
        let expected_writes: [[u8; 6]; 2] = [
            [0x41, 0x00, 0x00, 0x00, 0x00, 0x00],
            [0x00, 0x00, 0x00, 0x00, 0x00, 0x00],
        ];
        for expected in expected_writes {
            let (_length, frame) = read_request_frame(&mut socket).await;
            assert_eq!(frame[10..12], [0x01, 0x02], "expected FINS memory write");
            assert_eq!(frame[12..18], [0x82, 0x00, 0x64, 0x00, 0x00, 0x03]);
            assert_eq!(&frame[18..], &expected, "write must be padded to 3 words");
            let sid = frame[9];
            let response =
                fins_response_frame(0xC0, CLIENT_NODE, SERVER_NODE, sid, [0x01, 0x02], 0, &[]);
            socket
                .write_all(&tcp_response(&response))
                .await
                .expect("write response");
        }
        expect_read_and_respond(&mut socket, b"AB\0\0\0\0").await;
    });

    let mapping = TagMapping::new(
        "tag",
        0x82,
        100,
        0,
        3,
        true,
        WordOrder::ABCD,
        TagDataType::String,
    );
    let (driver, registry) = make_driver(addr, vec![mapping]);

    let (tx1, rx1) = oneshot::channel();
    driver
        .write_sender()
        .send(WriteRequest::new("tag", TagValue::String("A".into())).with_reply(tx1))
        .await
        .expect("enqueue short write");
    let (tx2, rx2) = oneshot::channel();
    driver
        .write_sender()
        .send(WriteRequest::new("tag", TagValue::String(String::new())).with_reply(tx2))
        .await
        .expect("enqueue empty write");

    driver.read_cycle().await.expect("read cycle");
    server.await.expect("server task");
    rx1.await.expect("reply 1").expect("short write ok");
    rx2.await.expect("reply 2").expect("empty write ok");
    assert_eq!(
        registry.get_tag("tag").expect("tag").quality,
        TagQuality::Good
    );
}
