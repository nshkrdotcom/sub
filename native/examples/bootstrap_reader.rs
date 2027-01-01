//! Independently compiled fixed Q09 parser. No production bootstrap decoder.
mod bootstrap;
#[path = "support/marker.rs"]
mod marker;
use std::{io, path::Path};
fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [mode, path] if mode == "absent" => bootstrap::absent(Path::new(path)),
        [mode, report] if mode == "consume" => bootstrap::consume(Path::new(report), false),
        [mode, report, ready] if mode == "read" => {
            bootstrap::consume_ready(Path::new(report), false, Some(Path::new(ready)), None)
        }
        [mode, report, ready] if mode == "descendant" => {
            bootstrap::consume_ready(Path::new(report), true, Some(Path::new(ready)), None)
        }
        [mode, report, ready, gate] if mode == "gated" => bootstrap::consume_ready(
            Path::new(report),
            true,
            Some(Path::new(ready)),
            Some(Path::new(gate)),
        ),
        [mode, report] if mode == "close" => bootstrap::early_close(Path::new(report)),
        [mode, report, ready] if mode == "mid-close" => {
            bootstrap::close_midrecord(Path::new(report), Path::new(ready))
        }
        [mode, report] if mode == "bootstrap-descendant-probe" => {
            bootstrap::descendant_probe(Path::new(report))
        }
        _ => Err(io::ErrorKind::InvalidInput.into()),
    }
}
