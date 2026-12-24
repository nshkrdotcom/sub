use std::io;
use sub_independent::wire::invalid;
use sub_platform::command::line;
fn package_version() -> &'static str {
    #[cfg(debug_assertions)]
    if let Some(version) = option_env!("SUB_TEST_PEER_VERSION") {
        return version;
    }
    env!("CARGO_PKG_VERSION")
}

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["version"] | ["version", "--await-receipt"] => line(
            &format!("subd_ind {} protocol 2.0", package_version()),
            args.len() == 2,
        ),
        [
            "independent-prepare"
            | "independent-owner"
            | "independent-manage"
            | "independent-admission"
            | "independent-generation"
            | "independent-retire"
            | "independent-inspect"
            | "independent-claim"
            | "independent-resolve"
            | "independent-bridge",
            ..,
        ] => sub_independent::bootstrap::command(&args),
        _ => Err(invalid()),
    }
}
