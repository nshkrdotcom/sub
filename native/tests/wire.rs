use bytes::Bytes;
use serde_json::{Value, json};
use sub_guardian::workload::direct_profile;
use sub_native::wire::Hello;
use sub_wire::{spec::Start, *};

fn frame(kind: u8, request: u64, epoch: u64, value: &Value) -> Frame {
    Frame::decode(encode(kind, request, epoch, &serde_json::to_vec(value).unwrap()).unwrap())
        .unwrap()
}

#[test]
fn frozen_ping_and_raw_vectors() {
    let ping = Frame::encode_context(PING, 1, 9, test_subject(PING), b"{}", &[1; 48]).unwrap();
    assert_eq!(
        &ping[..24],
        b"\x03\x30\0\0\0\0\0\0\0\0\0\x01\0\0\0\0\0\0\0\x09\0\0\0\0"
    );
    let last = (u64::MAX - 1).to_be_bytes();
    let max = u64::MAX.to_be_bytes();
    let one = 1u32.to_be_bytes();
    let cases = [
        (WRITE, [&[0; 16][..], &max, &[1]].concat(), false),
        (WRITE, [&[0; 16][..], &last, &[1]].concat(), true),
        (OUTPUT, [&[1][..], &max, &[1]].concat(), false),
        (OUTPUT, [&[3][..], &last, &[1]].concat(), false),
        (OUTPUT, [&[4][..], &last, &[1]].concat(), false),
        (CREDIT, [&[2][..], &last, &one].concat(), true),
        (CREDIT, [&[2][..], &max, &one].concat(), false),
        (
            CREDIT,
            [&[2][..], &[0; 8], &131_073u32.to_be_bytes()].concat(),
            false,
        ),
        (CREDIT, [&[1][..], &[0; 8], &[0; 4]].concat(), false),
        (ACK, [&[3][..], &max].concat(), false),
        (ACK, [&[0][..], &max].concat(), false),
    ];
    for (kind, payload, valid) in cases {
        let req = 7;
        let result = encode(kind, req, 9, &payload);
        assert_eq!(result.is_ok(), valid, "kind {kind:#x}");
        if let Ok(packet) = result {
            let decoded = Frame::decode(packet).unwrap();
            assert_eq!(decoded.payload(), payload);
        }
    }
}

#[test]
fn invalid_headers_and_request_domains() {
    let good = encode(PING, 1, 9, b"{}").unwrap();
    for (at, bad) in [
        (0, 2),
        (1, 255),
        (2, 1),
        (3, 1),
        (20, 1),
        (23, 1),
        (76, 1),
        (79, 1),
    ] {
        let mut packet = good.to_vec();
        packet[at] = bad;
        assert!(Frame::decode(Bytes::from(packet)).is_err());
    }
    for n in 0..128 {
        assert!(Frame::decode(good.slice(..n)).is_err());
    }
    assert!(encode(PING, 0, 0, b"{}").is_err());
    {
        let kind = EVENT;
        assert!(encode(kind, 1, 9, b"{}").is_err());
        assert!(encode(kind, 0, 9, b"{}").is_ok());
    }
    for kind in [GAP, STREAM_END] {
        assert!(encode(kind, 0, 9, b"{}").is_err());
        assert!(encode(kind, 1, 9, b"{}").is_ok());
    }
}

#[test]
fn bounded_json_matches_container_depth_and_key_limits() {
    for data in [
        b"{\"x\":1,\"x\":2}".as_slice(),
        b"{\"x\":1,\"\\u0078\":2}",
        b"1.0",
        b"1e2",
        b"{}{}",
        b"[1,]",
        b"\"\xff\"",
    ] {
        assert!(parse_json(data).is_err());
    }
    for (n, valid) in [(16, true), (17, false)] {
        for atom in ["0", "[]", "{}"] {
            let layers = if atom == "0" { n } else { n - 1 };
            let text = format!("{}{atom}{}", "[".repeat(layers), "]".repeat(layers));
            assert_eq!(parse_json(text.as_bytes()).is_ok(), valid, "depth {n}");
        }
    }
    for (n, valid) in [(128, true), (129, false)] {
        let object: serde_json::Map<String, Value> =
            (0..n).map(|k| (k.to_string(), json!(0))).collect();
        assert_eq!(
            parse_json(&serde_json::to_vec(&object).unwrap()).is_ok(),
            valid
        );
    }
    for (n, valid) in [(4096, true), (4097, false)] {
        assert_eq!(
            parse_json(&serde_json::to_vec(&vec![0; n]).unwrap()).is_ok(),
            valid
        );
    }
    let mut text = vec![b'x'; MAX_CONTROL - 2];
    text.insert(0, b'"');
    text.push(b'"');
    assert!(parse_json(&text).is_ok());
    text.insert(1, b'x');
    assert!(parse_json(&text).is_err());
}

fn hello() -> Value {
    json!({"namespace_id":"01".repeat(16),"session_id":"02".repeat(16),"incarnation":"03".repeat(16),
        "vm_identity":"04".repeat(32),"minor":0})
}

#[test]
fn strict_direct_hello() {
    let good = hello();
    assert!(Hello::parse(&frame(HELLO, 1, 0, &good)).is_ok());
    assert!(Hello::parse(&frame(HELLO, 1, 1, &good)).is_err());
    assert!(Hello::parse(&frame(HELLO, 2, 0, &good)).is_err());
    for (key, val) in [
        ("minor", json!(1)),
        ("minor", json!("0")),
        ("takeover", json!(false)),
        ("client_nonce", json!("05".repeat(32))),
        ("namespace_id", json!("A0".repeat(16))),
        ("session_id", json!("00")),
        ("extra", json!(0)),
    ] {
        let mut bad = good.clone();
        bad[key] = val;
        assert!(Hello::parse(&frame(HELLO, 1, 0, &bad)).is_err(), "{key}");
    }
    let mut missing = good;
    missing.as_object_mut().unwrap().remove("minor");
    assert!(Hello::parse(&frame(HELLO, 1, 0, &missing)).is_err());
}

fn start() -> Value {
    json!({"op_id":"06".repeat(16),"spec_digest":"07".repeat(32),"spec":{
        "executable":std::env::current_exe().unwrap(), "args":["argument"], "cwd":std::env::current_dir().unwrap().to_str().unwrap(),
        "env":[["PATH","example"]], "containment":"root", "stdin":"pipe", "stdout":"capture", "stderr":"capture",
        "bootstrap":null,"deadline_ms":null, "idle_timeout_ms":null, "drain_timeout_ms":100,
        "required_capabilities":[],
        "overflow":"block", "output_bytes":1, "retention_ms":1,
        "cancel_plan":[["kill",0]]}})
}

#[test]
fn terminal_start_requires_the_exact_merged_layout_and_revision() {
    let mut v = start();
    let valid = json!({"revision":1,"rows":24,"cols":80});
    v["spec"]["terminal"] = valid.clone();
    let parse = |v: &Value| Start::parse(&frame(START, 2, 1, v));
    assert!(parse(&v).is_err());
    v["spec"]["stderr"] = json!("merge");
    assert!(parse(&v).is_ok());
    for bad in [
        Value::Null,
        json!({"rows":24,"cols":80}),
        json!({"revision":1,"cols":80}),
    ] {
        v["spec"]["terminal"] = bad;
        assert!(parse(&v).is_err());
    }
    for (field, n) in [
        ("revision", 2),
        ("rows", 0),
        ("cols", 32768),
        ("rows", -1),
        ("extra", 1),
    ] {
        v["spec"]["terminal"] = valid.clone();
        v["spec"]["terminal"][field] = json!(n);
        assert!(parse(&v).is_err());
    }
}

#[test]
fn start_pairs_and_constraints() {
    let mut good = start();
    good["spec"]["env"] = json!((0..300).map(|n| (format!("K{n}"), "v")).collect::<Vec<_>>());
    let parsed = Start::parse(&frame(START, 2, 1, &good)).unwrap();
    assert_eq!(parsed.spec.env.len(), 300);
    for (key, val) in [
        ("env", json!({"K":"v"})),
        ("env", json!([["K", "a"], ["K", "b"]])),
        ("env", json!([["K=1", "v"]])),
        ("env", json!([["K", "\0"]])),
        ("metadata", json!({"x":"a".repeat(4089)})),
        ("cwd", json!("relative")),
        ("executable", json!("relative")),
        ("cancel_plan", json!([["kill", 1]])),
        (
            "cancel_plan",
            json!([["interrupt", 1], ["interrupt", 2], ["kill", 0]]),
        ),
        (
            "cancel_plan",
            json!([["terminate", 2], ["interrupt", 1], ["kill", 0]]),
        ),
        ("output_bytes", json!(0)),
        ("output_bytes", json!(67_108_865)),
        ("cancel_plan", json!([["terminate", 1]])),
        ("limits", json!({"unknown":1})),
        ("deadline_ms", json!(9_007_199_254_740_992u64)),
        ("extra", json!(0)),
    ] {
        let mut bad = good.clone();
        bad["spec"][key] = val;
        assert!(Start::parse(&frame(START, 2, 1, &bad)).is_err(), "{key}");
    }
    let mut bad = good.clone();
    bad["op_id"] = json!("bad");
    assert!(Start::parse(&frame(START, 2, 1, &bad)).is_err());
    assert!(encode(START, 2, 0, &serde_json::to_vec(&good).unwrap()).is_err());
    good["spec"]["env"] = json!([["Path", "a"], ["PATH", "b"]]);
    assert_eq!(
        Start::parse(&frame(START, 2, 1, &good)).is_ok(),
        !cfg!(windows)
    );
}

#[test]
fn unsupported_opcode_gaps_are_rejected() {
    let good = encode(PING, 1, 1, b"{}").unwrap();
    for kind in [0x15, 0x18, 0x19, 0x33] {
        let mut bytes = good.to_vec();
        bytes[1] = kind;
        assert!(Frame::decode(Bytes::from(bytes)).is_err());
        assert!(encode(kind, 1, 1, b"{}").is_err());
    }
}

#[test]
fn requirements_match_the_selected_session() {
    let mut v = start();
    let parse = |v: &Value| Start::parse(&frame(START, 2, 1, v)).unwrap().spec;
    let offer = json!({"platform":"linux","supported":true,"terminal":"unix_pty","terminal_revision":1,"terminal_resize":true,"limitations":[],"pipe_binary":true,"stdin_half_close":true,"independent_stderr":true});
    v["spec"]["required_capabilities"] = json!([["terminal", "unix_pty"]]);
    assert!(direct_profile(&parse(&v), offer.clone()).is_none());
    v["spec"]["stderr"] = json!("merge");
    v["spec"]["terminal"] = json!({"revision":1,"rows":512,"cols":512});
    let spec = parse(&v);
    assert!(
        sub_guardian::workload::direct_profile(&spec, sub_native::startup::capabilities())
            .is_none()
    );
    let effective = direct_profile(&spec, offer.clone()).unwrap();
    assert_eq!(effective["terminal_resize"], true);
    assert_eq!(
        effective["limitations"],
        json!(["terminal_no_half_close", "terminal_control_byte_explicit"])
    );
    for key in ["stdin_half_close", "independent_stderr", "pipe_binary"] {
        assert_eq!(effective[key], false);
        v["spec"]["required_capabilities"] = json!([[key, true]]);
        assert!(direct_profile(&parse(&v), offer.clone()).is_none());
    }
    v["spec"]["required_capabilities"] = json!([]);
    v["spec"]["terminal"]["cols"] = json!(1);
    assert!(direct_profile(&parse(&v), offer.clone()).is_some());
    for key in ["cols", "rows"] {
        let mut bad = v.clone();
        bad["spec"]["terminal"][key] = json!(513);
        assert!(direct_profile(&parse(&bad), offer.clone()).is_none());
    }
    for (key, value) in [
        ("terminal_revision", json!(2)),
        ("terminal", json!("conpty")),
        ("supported", json!(false)),
    ] {
        let mut bad = offer.clone();
        bad[key] = value;
        assert!(direct_profile(&parse(&v), bad).is_none());
    }
}

fn encode(kind: u8, request: u64, epoch: u64, payload: &[u8]) -> std::io::Result<bytes::Bytes> {
    Frame::encode_context(kind, request, epoch, test_subject(kind), payload, &[1; 48])
}

fn test_subject(kind: u8) -> sub_wire::Subject {
    let subject = sub_wire::Subject::control([
        "01".repeat(16).as_str(),
        "02".repeat(16).as_str(),
        "03".repeat(16).as_str(),
    ])
    .unwrap();
    if matches!(
        kind,
        sub_wire::WRITE
            | sub_wire::CLOSE_STDIN
            | sub_wire::CREDIT
            | sub_wire::OUTPUT
            | sub_wire::ACK
            | sub_wire::GAP
            | sub_wire::STREAM_END
    ) {
        subject.data(1).unwrap()
    } else {
        subject
    }
}
