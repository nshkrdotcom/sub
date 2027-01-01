use serde_json::Value;
use sha2::{Digest, Sha256};
use sub_wire::Frame;

#[test]
fn shared_frame_vectors() {
    let corpus: Value = serde_json::from_str(include_str!("contracts/frames.json")).unwrap();
    assert_eq!(corpus["schema"], 2);
    assert_eq!(corpus["generation"], 1);
    assert_eq!(corpus["record"], 1);
    assert_eq!(corpus["header_bytes"], 128);
    let contract = &corpus["transactions"];
    assert_eq!(contract["packet_max"], sub_wire::MAX_PACKET);
    assert_eq!(contract["control_max"], sub_wire::MAX_CONTROL);
    assert_eq!(contract["chunk_max"], sub_wire::CHUNK);
    for (name, code) in contract["kinds"].as_object().unwrap() {
        let id = u8::try_from(code.as_u64().unwrap()).unwrap();
        let request = u64::from(name != "event");
        let payload = match id {
            sub_wire::WRITE => vec![0; 25],
            sub_wire::OUTPUT => vec![1; 10],
            sub_wire::CREDIT => {
                let mut data = vec![0; 13];
                data[0] = 1;
                data[12] = 1;
                data
            }
            sub_wire::ACK => vec![1; 9],
            _ => b"{}".to_vec(),
        };
        if let Some(widths) = contract["raw_bytes"].get(name) {
            assert_eq!(widths[0], payload.len());
        }
        assert!(encode(id, request, 1, &payload).is_ok(), "{name}");
        assert_eq!(
            encode(id, 1 - request, 1, &payload).is_ok(),
            id == sub_wire::CHALLENGE,
            "{name}"
        );
    }
    let decode = |hex: &str| {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect::<Vec<_>>()
    };
    for (kind, value) in corpus["golden"].as_object().unwrap() {
        let frame = Frame::decode(decode(value.as_str().unwrap()).into()).unwrap();
        assert_eq!(frame.kind, contract["kinds"][kind]);
    }
    for c in corpus["frames"].as_array().unwrap() {
        let mut bytes = decode(c["hex"].as_str().unwrap());
        bytes.resize(bytes.len() + c["zero_bytes"].as_u64().unwrap() as usize, 0);
        assert_eq!(
            Frame::decode(bytes.into()).is_ok(),
            c["accept"],
            "{}",
            c["id"]
        );
    }
    for c in corpus["starts"].as_array().unwrap() {
        let raw = c["raw"].as_str().unwrap();
        let actual = format!("{:x}", Sha256::digest(raw.as_bytes()));
        assert_eq!(c["digest"] == actual, c["accept"], "{}", c["id"]);
    }
    for c in corpus["receipts"].as_array().unwrap() {
        use sub_core::input::{Completion, Cursor, Input, Operation};
        let mut ledger = Input::default();
        let op = Operation([0; 16]);
        ledger.admit(op, Cursor(0), 2, [0; 32], true).unwrap();
        ledger.advance(op, c["written"].as_u64().unwrap() as usize);
        if c["state"] != "accepted" {
            ledger.stop(c["uncertain"].as_bool().unwrap());
        }
        let state = match ledger.status(op).unwrap().state {
            Completion::Pending => "accepted",
            Completion::Written => "written",
            Completion::Partial => "partial",
            Completion::Unknown => "unknown",
        };
        assert_eq!(c["state"] == state, c["accept"], "{}", c["id"]);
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
