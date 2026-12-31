//! Fixed one-shot command ownership barriers. The watchdog bounds a failed
//! harness; only the original stdin release byte permits a positive exit.
use std::io::{self,Read,Write};

fn byte(expected:u8)->io::Result<()> {
    let mut value=[0];io::stdin().read_exact(&mut value)?;
    if value[0]!=expected{return Err(io::ErrorKind::InvalidData.into());}Ok(())
}

pub(super) fn eof_held()->io::Result<()> {
    let _guard=crate::workload::watchdog(35);
    io::stdout().write_all(b"ready\n")?;io::stdout().flush()?;
    byte(1)?; // NativeCommand's ordinary complete-line receipt.
    close_output()?;
    byte(2) // The original root is still alive after actual stdout EOF.
}

pub(super) fn root_exit()->io::Result<()> {
    let _guard=crate::workload::watchdog(35);
    io::stdout().write_all(b"root-held\n")?;io::stdout().flush()?;
    byte(2)?; // Independent observer has pinned this still-live root.
    // Keep the same original pipe physically open in a bounded fixture child
    // after this command root exits. No arbitrary child command is accepted.
    let child=std::process::Command::new(std::env::current_exe()?)
        .arg("native-command-pipe-held").stdin(std::process::Stdio::inherit())
        .stdout(std::process::Stdio::inherit()).stderr(std::process::Stdio::inherit()).spawn()?;
    writeln!(io::stdout(),"original_child={}",child.id())?;io::stdout().flush()?;
    // This exact root must cease before the child is released. The owning
    // fixture requires original OS-death and subsequent inherited pipe EOF.
    std::process::exit(0)
}

pub(super) fn pipe_held()->io::Result<()> {
    let _guard=crate::workload::watchdog(35);
    io::stdout().write_all(b"pipe-held\n")?;io::stdout().flush()?;
    byte(3)
}

#[cfg(target_os="linux")]
fn close_output()->io::Result<()> {
    if unsafe{libc::close(1)}!=0{return Err(io::Error::last_os_error());}
    if unsafe{libc::close(2)}!=0{return Err(io::Error::last_os_error());}Ok(())
}

#[cfg(windows)]
fn close_output()->io::Result<()> {
    use windows_sys::Win32::{Foundation::{CloseHandle,INVALID_HANDLE_VALUE},System::Console::{GetStdHandle,STD_OUTPUT_HANDLE,STD_ERROR_HANDLE}};
    let output=unsafe{GetStdHandle(STD_OUTPUT_HANDLE)};let error=unsafe{GetStdHandle(STD_ERROR_HANDLE)};
    if output.is_null()||output==INVALID_HANDLE_VALUE||unsafe{CloseHandle(output)}==0{return Err(io::Error::last_os_error());}
    if error!=output&&!error.is_null()&&error!=INVALID_HANDLE_VALUE&&unsafe{CloseHandle(error)}==0{return Err(io::Error::last_os_error());}
    Ok(())
}
