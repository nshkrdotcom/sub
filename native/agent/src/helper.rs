//! The configured standalone helper is a child resource, not another custody
//! engine. Its wait and inherited control handles stay in one route owner.
use super::*;
use tokio::io::{AsyncRead,AsyncWrite};
pub(super) type Reader=Box<dyn AsyncRead+Unpin+Send>;
pub(super) type Writer=Box<dyn AsyncWrite+Unpin+Send>;

#[cfg(target_os="linux")]
pub(super) struct Child(tokio::process::Child);
#[cfg(target_os="linux")]
pub(super) async fn spawn(path:&PathBuf,args:&[String],end:Instant)->io::Result<(Child,Reader,Writer)> {
    use std::process::Stdio;
    if Instant::now()>=end { return Err(io::ErrorKind::TimedOut.into()); }
    let mut child=tokio::process::Command::new(path).args(args)
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).spawn()?;
    // Once spawn succeeds the child is retained even if startup is now late.
    let input=child.stdout.take().expect("configured child stdout pipe");
    let output=child.stdin.take().expect("configured child stdin pipe");
    Ok((Child(child),Box::new(input),Box::new(output)))
}
#[cfg(target_os="linux")]
impl Child {
    pub async fn wait(&mut self)->io::Result<std::process::ExitStatus> { self.0.wait().await }
    pub async fn close_input(&mut self)->io::Result<()> {Ok(())}
    pub async fn close_output(&mut self)->io::Result<()> {Ok(())}
}

#[cfg(windows)]
mod windows {
    use super::*;
    use std::{os::windows::io::{AsHandle,AsRawHandle},ptr::{null,null_mut}};
    use tokio::sync::Notify;
    use windows_sys::Win32::System::Threading::*;
    struct Watch { wait:PTP_WAIT, ready:Arc<Notify> }
    impl Watch {
        fn new()->io::Result<Self> {
            let ready=Arc::new(Notify::new());
            let wait=unsafe { CreateThreadpoolWait(Some(exited),Arc::as_ptr(&ready).cast_mut().cast(),null()) };
            if wait==0 { return Err(io::Error::last_os_error()); }
            Ok(Self { wait,ready })
        }
    }
    unsafe extern "system" fn exited(_:PTP_CALLBACK_INSTANCE,context:*mut std::ffi::c_void,_:PTP_WAIT,_:u32) {
        unsafe { &*context.cast::<Notify>() }.notify_one();
    }
    impl Drop for Watch {
        fn drop(&mut self) { unsafe {
            SetThreadpoolWait(self.wait,null_mut(),null());
            WaitForThreadpoolWaitCallbacks(self.wait,1);CloseThreadpoolWait(self.wait);
        } }
    }
    pub(crate) struct Child { watch:Option<Watch>, process:windows_spawn::Child,
        input:Option<sub_custody::windows_pipe::Retirement>,output:Option<sub_custody::windows_pipe::Retirement> }
    pub(crate) async fn spawn(path:&PathBuf,args:&[String],end:Instant)->io::Result<(Child,Reader,Writer)> {
        let (input,child_output)=sub_custody::local_channel::inherited_pipe_pair(true,end).await?;
        let (output,child_input)=match sub_custody::local_channel::inherited_pipe_pair(false,end).await{
            Ok(pair)=>pair,
            Err(error)=>{drop(child_output);input.retire().await?;return Err(error);}
        };
        let attempt=(||{
            let error=std::fs::OpenOptions::new().write(true).open("NUL")?;
            let watch=Watch::new()?;
            if Instant::now()>=end{return Err(io::ErrorKind::TimedOut.into());}
            let mut command=windows_spawn::Command::new(path);
            command.args(args).stdin(child_input).stdout(child_output).stderr(error);
            let process=command.spawn_with(windows_spawn::SpawnOptions::new()
                .creation_flags(windows_spawn::CreationFlags::DETACHED_PROCESS))?;
            Ok::<_,io::Error>((watch,process))
        })();
        let (watch,process)=match attempt{
            Ok(child)=>child,
            Err(error)=>{input.retire().await?;output.retire().await?;return Err(error);}
        };
        // Commit the exact child before registering its wait. The restricted
        // standard-handle transfer is windows-spawn's existing transaction.
        let child=Child { watch:Some(watch),process,input:Some(output.retirement()),output:Some(input.retirement()) };
        unsafe { SetThreadpoolWait(child.watch.as_ref().unwrap().wait,child.process.as_handle().as_raw_handle(),null()) }
        Ok((child,Box::new(input),Box::new(output)))
    }
    impl Child {
        pub async fn close_input(&mut self)->io::Result<()> {if let Some(owner)=self.input.take(){owner.finish().await?;}Ok(())}
        pub async fn close_output(&mut self)->io::Result<()> {if let Some(owner)=self.output.take(){owner.finish().await?;}Ok(())}
        pub async fn wait(&mut self)->io::Result<std::process::ExitStatus> {
            let observed=match self.process.try_wait(){
                Ok(Some(status))=>Ok(status),
                Ok(None)=>{self.watch.as_ref().expect("original child wait").ready.notified().await;self.process.wait()},
                Err(error)=>Err(error),
            };
            if let Some(watch)=self.watch.take(){sub_custody::windows_pipe::join_callback_owner(watch).await?;}
            observed
        }
    }
}
#[cfg(windows)]
pub(super) use windows::{Child,spawn};
