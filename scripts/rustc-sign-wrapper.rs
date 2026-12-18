//! Cargo compiler wrapper for opt-in Windows development Authenticode signing.
//! Only compiler-emitted PE link artifacts are sent to the PowerShell signer.
use std::ffi::{OsStr, OsString};
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{self, Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

fn values<'a>(args: &'a [String], flag: &str) -> Vec<&'a str> {
    let prefix = format!("{flag}=");
    args.iter()
        .enumerate()
        .filter_map(|(i, arg)| {
            if arg == flag {
                args.get(i + 1).map(String::as_str)
            } else {
                arg.strip_prefix(prefix.as_str())
            }
        })
        .collect()
}

fn expects_pe(args: &[String]) -> bool {
    if args.iter().any(|a| {
        matches!(
            a.as_str(),
            "-vV" | "-V" | "--version" | "-h" | "--help" | "--print"
        ) || a.starts_with("--print=")
    }) {
        return false;
    }
    let emits = values(args, "--emit");
    if !emits.is_empty()
        && !emits.iter().any(|v| {
            v.split(',')
                .any(|kind| kind.split('=').next() == Some("link"))
        })
    {
        return false;
    }
    if args.iter().any(|a| a == "--test") {
        return true;
    }
    let types = values(args, "--crate-type");
    if types.is_empty() {
        return args.iter().any(|a| a.ends_with(".rs"));
    }
    types.iter().any(|v| {
        v.split(',')
            .any(|kind| matches!(kind, "bin" | "proc-macro" | "dylib" | "cdylib"))
    })
}

fn artifact(line: &[u8]) -> bool {
    let line = String::from_utf8_lossy(line);
    line.trim_start().starts_with('{')
        && line
            .split_once("\"$message_type\"")
            .is_some_and(|(_, tail)| {
                tail.trim_start()
                    .strip_prefix(':')
                    .is_some_and(|v| v.trim_start().starts_with("\"artifact\""))
            })
}

fn maybe_pe(line: &[u8]) -> bool {
    let text = String::from_utf8_lossy(line).to_ascii_lowercase();
    text.contains(".exe\"") || text.contains(".dll\"")
}

fn required_env(name: &str) -> io::Result<OsString> {
    std::env::var_os(name)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| io::Error::other(format!("missing {name} in signed development session")))
}

struct ArtifactList(PathBuf);
impl Drop for ArtifactList {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn sign(artifacts: &[Vec<u8>], expect: bool) -> io::Result<()> {
    if expect && artifacts.is_empty() {
        return Err(io::Error::other(
            "compiler omitted required artifact notifications",
        ));
    }
    if !expect && !artifacts.iter().any(|a| maybe_pe(a)) {
        return Ok(());
    }
    if required_env("SUB_DEV_SIGNING")?.as_os_str() != OsStr::new("required") {
        return Err(io::Error::other(
            "compiler wrapper requires signed development mode",
        ));
    }
    let root = PathBuf::from(required_env("CARGO_TARGET_DIR")?);
    let script = PathBuf::from(required_env("SUB_DEV_SIGN_SCRIPT")?);
    let shell = PathBuf::from(required_env("SystemRoot")?)
        .join("System32/WindowsPowerShell/v1.0/powershell.exe");
    if !root.is_absolute() || !script.is_absolute() || !shell.is_absolute() {
        return Err(io::Error::other("signing paths must be absolute"));
    }
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_nanos();
    let path = root.join(format!(".sub-artifacts-{}-{stamp}.jsonl", process::id()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)?;
    let list = ArtifactList(path);
    for line in artifacts {
        file.write_all(line)?;
        if !line.ends_with(b"\n") {
            file.write_all(b"\n")?;
        }
    }
    drop(file);
    let mut command = Command::new(shell);
    command
        .args(["-NoProfile", "-NonInteractive", "-File"])
        .arg(script)
        .arg("-ArtifactList")
        .arg(&list.0);
    if expect {
        command.arg("-RequireLinkedPE");
    }
    let output = command.output()?;
    if !output.status.success() {
        io::stderr().write_all(&output.stdout)?;
        io::stderr().write_all(&output.stderr)?;
        return Err(io::Error::other(format!(
            "development signing failed: {}",
            output.status
        )));
    }
    Ok(())
}

fn run() -> io::Result<i32> {
    let mut args = std::env::args_os().skip(1);
    let compiler = args
        .next()
        .ok_or_else(|| io::Error::other("missing compiler argument"))?;
    let args: Vec<_> = args.collect();
    let text: Vec<_> = args
        .iter()
        .map(|a| a.to_string_lossy().into_owned())
        .collect();
    let expect = expects_pe(&text);
    let mut child = Command::new(compiler)
        .args(&args)
        .stderr(Stdio::piped())
        .spawn()?;
    let mut reader = BufReader::new(child.stderr.take().expect("piped compiler stderr"));
    let mut artifacts = Vec::new();
    let read = (|| -> io::Result<()> {
        let mut line = Vec::new();
        let mut stderr = io::stderr().lock();
        loop {
            line.clear();
            if reader.read_until(b'\n', &mut line)? == 0 {
                break;
            }
            if artifact(&line) {
                // Never let Cargo observe a linked artifact before signing.
                artifacts.push(line.clone());
            } else {
                stderr.write_all(&line)?;
                stderr.flush()?;
            }
        }
        Ok(())
    })();
    if let Err(error) = read {
        let _ = child.kill();
        let _ = child.wait();
        return Err(error);
    }
    let status = child.wait()?;
    if !status.success() {
        return Ok(status.code().unwrap_or(1));
    }
    sign(&artifacts, expect)?;
    let mut stderr = io::stderr().lock();
    for line in artifacts {
        stderr.write_all(&line)?;
    }
    stderr.flush()?;
    Ok(0)
}

fn main() {
    match run() {
        Ok(code) => process::exit(code),
        Err(error) => {
            eprintln!("[sub development signing] {error}");
            process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn args(s: &str) -> Vec<String> {
        s.split_whitespace().map(str::to_owned).collect()
    }
    #[test]
    fn link_detection_distinguishes_queries_and_metadata() {
        for command in [
            "--crate-type bin --emit=dep-info,link",
            "--crate-type=proc-macro --emit=link",
            "--test --emit=link",
        ] {
            assert!(expects_pe(&args(command)));
        }
        for command in [
            "--crate-type bin --print=file-names",
            "--test --emit=metadata",
            "--crate-type rlib --emit=link",
            "-vV",
        ] {
            assert!(!expects_pe(&args(command)));
        }
        assert!(artifact(
            br#"{"$message_type":"artifact","artifact":"a.exe","emit":"link"}"#
        ));
        assert!(maybe_pe(br#"{"artifact":"a.DLL"}"#));
        assert!(!artifact(
            br#"{"$message_type":"diagnostic","message":"error"}"#
        ));
    }
}
