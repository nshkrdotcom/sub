use std::io;
use sub_guardian::command::line;
use sub_wire::invalid;
fn package_version() -> &'static str {
    #[cfg(debug_assertions)]
    if let Some(version) = option_env!("SUB_TEST_PEER_VERSION") {
        return version;
    }
    env!("CARGO_PKG_VERSION")
}

fn main() -> std::process::ExitCode {
    let args: Vec<_> = std::env::args().skip(1).collect();
    sub_guardian::command::finish(&args, run(&args))
}

fn run(args: &[String]) -> io::Result<()> {
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["version"] | ["version", "--await-receipt"] => line(
            &format!("subd_ind {} protocol 3.0", package_version()),
            args.len() == 2,
        ),
        #[cfg(windows)]
        ["data-bridge", endpoint, remaining] => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(sub_custody::local_channel::data_bridge(
                endpoint,
                remaining.parse().map_err(|_| invalid())?,
            )),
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
        ] => sub_independent::bootstrap::command(args),
        _ => Err(invalid()),
    }
}
