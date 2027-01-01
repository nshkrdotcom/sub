use super::*;
use futures_util::{SinkExt, TryStreamExt};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};
use tokio::runtime::Builder;
use tokio::time::timeout;

#[test]
fn canonical_bootstrap_is_bounded_and_debug_is_redacted() -> io::Result<()> {
    use crate::spec::Bootstrap;
    for bytes in [vec![], vec![0, 255, 254], vec![1; 4096]] {
        let encoded: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        let value = serde_json::json!({"bytes_hex": encoded});
        let parsed: Bootstrap = serde_json::from_value(value)?;
        assert_eq!(parsed.bytes(), bytes);
        assert_eq!(parsed.digest(), crate::spec::digest(&bytes));
    }
    for bad in [
        serde_json::json!({"bytes_hex":"0"}),
        serde_json::json!({"bytes_hex":"AF"}),
        serde_json::json!({"bytes_hex":"gg"}),
        serde_json::json!({"bytes_hex":"00 "}),
        serde_json::json!({"bytes_hex":"00".repeat(4097)}),
        serde_json::json!({"bytes_hex":"", "length":0}),
    ] {
        assert!(serde_json::from_value::<Bootstrap>(bad).is_err());
    }
    assert!(serde_json::from_str::<Bootstrap>(r#"{"bytes_hex":"00","bytes_hex":"01"}"#).is_err());
    let secret: Bootstrap =
        serde_json::from_value(serde_json::json!({"bytes_hex":"736563726574"}))?;
    let debug = format!("{secret:?}");
    assert!(!debug.contains("secret") && !debug.contains("736563726574"));
    Ok(())
}

fn run(test: impl Future<Output = io::Result<()>>) -> io::Result<()> {
    Builder::new_current_thread()
        .enable_time()
        .build()?
        .block_on(async { timeout(Duration::from_secs(5), test).await? })
}

#[test]
fn partial_frames_survive_interrupted_reads() -> io::Result<()> {
    run(async {
        let (mut peer, input) = duplex(32);
        let mut rx = packets(input);
        for part in [&[0, 0][..], &[0, 3, 1]] {
            peer.write_all(part).await?;
            assert!(timeout(Duration::ZERO, rx.try_next()).await.is_err());
        }
        peer.write_all(&[2, 3, 0, 0, 0, 1, 4]).await?;
        drop(peer);
        assert_eq!(rx.try_next().await?.unwrap(), &[1, 2, 3][..]);
        assert_eq!(rx.try_next().await?.unwrap(), &[4][..]);
        assert!(rx.try_next().await?.is_none());
        Ok(())
    })
}

#[test]
fn truncated_and_oversized_frames_are_errors() -> io::Result<()> {
    run(async {
        for prefix in [&[0][..], &[0, 0, 0, 2], &[0, 0, 0, 2, 1]] {
            assert!(packets(prefix).try_next().await.is_err());
        }
        let (mut peer, input) = duplex(4);
        peer.write_all(&(MAX_PACKET as u32 + 1).to_be_bytes())
            .await?;
        // No body and no EOF. The header alone must trigger rejection.
        assert_eq!(
            packets(input).try_next().await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert!(
            writer(tokio::io::sink())
                .send(Bytes::from(vec![0; MAX_PACKET + 1]))
                .await
                .is_err()
        );
        Ok(())
    })
}

#[test]
fn stalled_write_retains_exact_progress() -> io::Result<()> {
    run(async {
        let (mut peer, output) = duplex(3);
        let mut tx = writer(output);
        tx.feed(Bytes::from_static(b"abc")).await?;
        let mut bytes = [0; 7];
        for part in bytes[..6].chunks_mut(3) {
            assert!(timeout(Duration::ZERO, tx.flush()).await.is_err());
            peer.read_exact(part).await?;
        }
        tx.flush().await?;
        peer.read_exact(&mut bytes[6..]).await?;
        assert_eq!(&bytes, b"\0\0\0\x03abc");
        Ok(())
    })
}

#[test]
fn cumulative_json_node_budget_is_shared_by_all_siblings() {
    let value = serde_json::json!([
        vec![0u8; 4096],
        vec![0u8; 4096],
        vec![0u8; 4096],
        vec![0u8; 4091]
    ]);
    let encoded = encode_json(&value).unwrap();
    assert_eq!(parse_json(&encoded).unwrap(), value);
    let mut over = value;
    over[3].as_array_mut().unwrap().push(0.into());
    assert!(encode_json(&over).is_err());
    assert!(parse_json(&serde_json::to_vec(&over).unwrap()).is_err());
    assert!(encode_json(&serde_json::json!(1.5)).is_err());
}

#[test]
fn encoded_string_expansion_is_charged_to_the_writer() {
    assert!(encode_json(&serde_json::json!("\0".repeat(40_959))).is_ok());
    assert!(encode_json(&serde_json::json!("\0".repeat(40_960))).is_err());
    assert!(encode_json(&serde_json::json!("x".repeat(MAX_CONTROL - 2))).is_ok());
    assert!(encode_json(&serde_json::json!("x".repeat(MAX_CONTROL - 1))).is_err());
}
