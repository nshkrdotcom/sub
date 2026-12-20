use serde_json::Value;
use sha2::{Digest, Sha256};
use sub_native::wire::Frame;

#[test]
fn sp1_shared_vectors() {
    let corpus: Value = serde_json::from_str(include_str!("contracts/sp1.json")).unwrap();
    assert_eq!(corpus["schema"], 1);
    assert_eq!(corpus["generation"], 1);
    assert_eq!(corpus["record"], 1);
    assert_eq!(corpus["header_bytes"], 24);
    for c in corpus["frames"].as_array().unwrap() {
        let hex = c["hex"].as_str().unwrap();
        let mut bytes: Vec<_> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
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
