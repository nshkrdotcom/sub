//! Exact asynchronous Windows pipe operations. Each submitted OVERLAPPED and
//! buffer stays at its original address until GetOverlappedResult observes its
//! completion. CancelIoEx is only a request; it never releases an operation.
use std::{io, os::windows::io::{AsRawHandle,FromRawHandle,OwnedHandle},
    pin::Pin,ptr::{null,null_mut},sync::{Arc,Mutex,OnceLock,atomic::{AtomicU64,AtomicUsize,Ordering}},task::{Context,Poll,Waker}};
use tokio::io::{AsyncRead,AsyncWrite,ReadBuf};
use windows_sys::Win32::{Foundation::*,Storage::FileSystem::*,System::{IO::*,Pipes::*,Threading::*}};
const BLOCK:usize=65_536;
#[derive(Default)]
struct Wake(Mutex<Option<Waker>>);
impl Wake {
    fn register(&self,cx:&Context<'_>) { *self.0.lock().expect("pipe wake owner")=Some(cx.waker().clone()); }
    fn wake(&self) { let wake=self.0.lock().expect("pipe wake owner").clone();if let Some(wake)=wake{wake.wake();} }
}
unsafe extern "system" fn notified(_:PTP_CALLBACK_INSTANCE,context:*mut std::ffi::c_void,_:PTP_WAIT,_:u32) {
    // Watch retains this context through disarm and actual callback return.
    unsafe { &*context.cast::<Wake>() }.wake();
}
struct Watch { wait:PTP_WAIT,wake:Arc<Wake>,armed:bool }
impl Watch {
    fn new()->io::Result<Self> {
        let wake=Arc::new(Wake::default());
        let wait=unsafe{CreateThreadpoolWait(Some(notified),Arc::as_ptr(&wake).cast_mut().cast(),null())};
        if wait==0{return Err(io::Error::last_os_error());}Ok(Self{wait,wake,armed:false})
    }
    fn arm(&mut self,event:HANDLE){self.armed=true;unsafe{SetThreadpoolWait(self.wait,event,null());}}
    fn disarm(&self){unsafe{SetThreadpoolWait(self.wait,null_mut(),null());}}
}
impl Drop for Watch {fn drop(&mut self){self.disarm();unsafe{
    // Entered watches reach Drop in the one charged callback join per pipe.
    if self.armed{WaitForThreadpoolWaitCallbacks(self.wait,1);}CloseThreadpoolWait(self.wait);
}}}
struct Operation {
    watch:Option<Watch>,handle:Arc<OwnedHandle>,event:OwnedHandle,overlapped:Box<OVERLAPPED>,
    buffer:Box<[u8]>,pending:bool,entered:u64,completed:u64,
}
// The OS only accesses pinned heap allocations while pending. All mutation,
// completion and cancellation is serialized by the containing State mutex.
unsafe impl Send for Operation {}
impl Operation {
    fn new(handle:Arc<OwnedHandle>)->io::Result<Self> {
        let raw=unsafe{CreateEventW(null(),1,0,null())};
        if raw.is_null(){return Err(io::Error::last_os_error());}
        let event=unsafe{OwnedHandle::from_raw_handle(raw)};
        let mut overlapped=Box::new(unsafe{std::mem::zeroed::<OVERLAPPED>()});overlapped.hEvent=event.as_raw_handle();
        Ok(Self{watch:Some(Watch::new()?),handle,event,overlapped,buffer:vec![0;BLOCK].into_boxed_slice(),pending:false,entered:0,completed:0})
    }
    fn prepare(&mut self,cx:&Context<'_>)->io::Result<()> {
        if self.pending{return Err(io::ErrorKind::WouldBlock.into());}
        self.watch.as_ref().unwrap().wake.register(cx);
        if unsafe{ResetEvent(self.event.as_raw_handle())}==0{return Err(io::Error::last_os_error());}
        *self.overlapped=unsafe{std::mem::zeroed()};self.overlapped.hEvent=self.event.as_raw_handle();
        self.entered=self.entered.checked_add(1).ok_or(io::ErrorKind::QuotaExceeded)?;Ok(())
    }
    fn submitted(&mut self,ok:i32,completed:u32)->Poll<io::Result<usize>> {
        if ok!=0 {self.completed+=1;return Poll::Ready(Ok(completed as usize));}
        let error=io::Error::last_os_error();
        if error.raw_os_error()==Some(ERROR_IO_PENDING as i32) {
            self.pending=true;self.watch.as_mut().unwrap().arm(self.event.as_raw_handle());Poll::Pending
        }else{self.completed+=1;Poll::Ready(Err(error))}
    }
    fn finish(&mut self,cx:&Context<'_>)->Poll<io::Result<usize>> {
        if !self.pending{return Poll::Ready(Ok(0));}
        self.watch.as_ref().unwrap().wake.register(cx);
        let mut completed=0;
        let ok=unsafe{GetOverlappedResult(self.handle.as_raw_handle(),&*self.overlapped,&mut completed,0)};
        if ok==0 {
            let error=io::Error::last_os_error();
            if error.raw_os_error()==Some(ERROR_IO_INCOMPLETE as i32){return Poll::Pending;}
            self.pending=false;self.completed+=1;self.watch.as_ref().unwrap().disarm();Poll::Ready(Err(error))
        }else{self.pending=false;self.completed+=1;self.watch.as_ref().unwrap().disarm();Poll::Ready(Ok(completed as usize))}
    }
    fn cancel(&self) {if self.pending {unsafe{CancelIoEx(self.handle.as_raw_handle(),&*self.overlapped);}}}
}
#[derive(Clone,Copy,Debug,Default,PartialEq,Eq)]
pub struct Receipt {pub resource_id:u64,pub read_entered:u64,pub read_completed:u64,pub write_entered:u64,pub write_completed:u64,
    pub cancel_requested:bool,pub retired:bool}
const RESOURCE_LIMIT:usize=256;
static LIVE:AtomicUsize=AtomicUsize::new(0);
static NEXT:AtomicU64=AtomicU64::new(1);
struct Charge(u64);
impl Charge {
    fn reserve()->io::Result<Self>{
        LIVE.fetch_update(Ordering::AcqRel,Ordering::Acquire,|n|(n<RESOURCE_LIMIT).then_some(n+1)).map_err(|_|io::ErrorKind::WouldBlock)?;
        let id=NEXT.fetch_update(Ordering::AcqRel,Ordering::Acquire,|n|n.checked_add(1));
        match id{Ok(id)=>Ok(Self(id)),Err(_)=>{LIVE.fetch_sub(1,Ordering::AcqRel);Err(io::ErrorKind::QuotaExceeded.into())}}
    }
}
impl Drop for Charge{fn drop(&mut self){LIVE.fetch_sub(1,Ordering::AcqRel);}}
type PermitFuture=Pin<Box<dyn std::future::Future<Output=Result<tokio::sync::OwnedSemaphorePermit,tokio::sync::AcquireError>>+Send>>;
static CLEANUP:OnceLock<Arc<tokio::sync::Semaphore>>=OnceLock::new();
pub async fn join_callback_owner<T:Send+'static>(owner:T)->io::Result<()> {
    let permit=CLEANUP.get_or_init(||Arc::new(tokio::sync::Semaphore::new(8))).clone()
        .acquire_owned().await.map_err(io::Error::other)?;
    tokio::task::spawn_blocking(move||{let _held=permit;drop(owner)}).await.map_err(io::Error::other)
}
struct Debt{read:Operation,write:Operation,charge:Charge,join:Option<tokio::task::JoinHandle<()>>,join_failed:bool,permit:Option<PermitFuture>}
static DEBT:OnceLock<Mutex<Vec<Debt>>>=OnceLock::new();
static WAKE:OnceLock<tokio::sync::Notify>=OnceLock::new();
static WORKER:OnceLock<Mutex<Option<tokio::task::JoinHandle<()>>>>=OnceLock::new();
fn ensure_owner()->io::Result<()> {
    let runtime=tokio::runtime::Handle::try_current().map_err(io::Error::other)?;
    let mut worker=WORKER.get_or_init(||Mutex::new(None)).lock().map_err(|_|io::ErrorKind::Other)?;
    if worker.as_ref().is_none_or(|worker|worker.is_finished()){
        *worker=Some(runtime.spawn(async{
            loop{
                WAKE.get_or_init(tokio::sync::Notify::new).notified().await;
                loop{
                    let debt=DEBT.get_or_init(||Mutex::new(Vec::new())).lock().expect("pipe debt owner").pop();
                    let Some(debt)=debt else{break;};
                    let mut state=State{read:Some(debt.read),write:Some(debt.write),charge:Some(debt.charge),
                        offset:0,available:0,write_size:0,connecting:false,retiring:true,
                        join:debt.join,joined:false,join_failed:debt.join_failed,permit:debt.permit};
                    let _=std::future::poll_fn(|cx|state.poll_retired(cx)).await;
                }
            }
        }));
    }
    Ok(())
}
pub fn charged_resources()->usize{LIVE.load(Ordering::Acquire)}
struct State {read:Option<Operation>,write:Option<Operation>,offset:usize,available:usize,
    write_size:usize,connecting:bool,retiring:bool,charge:Option<Charge>,
    join:Option<tokio::task::JoinHandle<()>>,joined:bool,join_failed:bool,permit:Option<PermitFuture>}
impl State {
    fn receipt(&self)->Receipt {let read=self.read.as_ref().expect("read owner");let write=self.write.as_ref().expect("write owner");
        Receipt{resource_id:self.charge.as_ref().unwrap().0,read_entered:read.entered,read_completed:read.completed,write_entered:write.entered,
            write_completed:write.completed,cancel_requested:self.retiring,
            retired:self.retiring&&!read.pending&&!write.pending&&self.joined}}
    fn begin_retirement(&mut self) {if !self.retiring{self.retiring=true;self.read.as_ref().unwrap().cancel();self.write.as_ref().unwrap().cancel();}}
    fn poll_retired(&mut self,cx:&Context<'_>)->Poll<io::Result<Receipt>> {
        self.begin_retirement();
        let read=self.read.as_mut().unwrap().finish(cx);let write=self.write.as_mut().unwrap().finish(cx);
        // Error/aborted are completion observations too. Only IO_INCOMPLETE
        // retains an entered operation and its original handle/buffer.
        if read.is_pending()||write.is_pending()||self.join_failed{return Poll::Pending;}
        if self.joined{return Poll::Ready(Ok(self.receipt()));}
        use std::future::Future;
        if self.join.is_none(){
            if self.permit.is_none(){
                let pool=CLEANUP.get_or_init(||Arc::new(tokio::sync::Semaphore::new(8))).clone();
                self.permit=Some(Box::pin(pool.acquire_owned()));
            }
            let permit=match self.permit.as_mut().unwrap().as_mut().poll(&mut Context::from_waker(cx.waker())){
                Poll::Pending=>return Poll::Pending,
                Poll::Ready(Ok(permit))=>permit,
                Poll::Ready(Err(_))=>{self.join_failed=true;return Poll::Pending;}
            };
            self.permit=None;
            let watches=[self.read.as_mut().unwrap().watch.take(),self.write.as_mut().unwrap().watch.take()];
            // At most eight physical callback joins run in this process. This
            // disposal-only pool has no dependency on agent management slots;
            // an inspect holder cannot wait for a permit it already owns.
            // Waiting, running and unresolved pipes retain the same charge.
            self.join=Some(tokio::task::spawn_blocking(move||{let _held=permit;drop(watches)}));
        }
        match Pin::new(self.join.as_mut().unwrap()).poll(&mut Context::from_waker(cx.waker())){
            Poll::Pending=>Poll::Pending,
            Poll::Ready(Ok(()))=>{self.join=None;self.joined=true;Poll::Ready(Ok(self.receipt()))},
            Poll::Ready(Err(_))=>{self.join=None;self.join_failed=true;Poll::Pending},
        }
    }
}
impl Drop for State {
    fn drop(&mut self) {
        self.begin_retirement();
        if !self.joined {
            // Transfer actual original operations and their admission to one
            // bounded retirement owner. No bare leak or cancellation receipt.
            let debt=Debt{read:self.read.take().unwrap(),write:self.write.take().unwrap(),
                charge:self.charge.take().unwrap(),join:self.join.take(),join_failed:self.join_failed,permit:self.permit.take()};
            DEBT.get_or_init(||Mutex::new(Vec::new())).lock().expect("pipe debt owner").push(debt);
            WAKE.get_or_init(tokio::sync::Notify::new).notify_one();
        }
    }
}
pub struct Pipe(Arc<Mutex<State>>);
pub struct Retirement(Arc<Mutex<State>>);
impl Pipe {
    pub fn from_handle(handle:OwnedHandle)->io::Result<Self> {
        ensure_owner()?;let charge=Charge::reserve()?;
        let handle=Arc::new(handle);let read=Operation::new(handle.clone())?;let write=Operation::new(handle)?;
        Ok(Self(Arc::new(Mutex::new(State{read:Some(read),write:Some(write),offset:0,available:0,
            write_size:0,connecting:false,retiring:false,charge:Some(charge),join:None,joined:false,join_failed:false,permit:None}))))
    }
    pub fn retirement(&self)->Retirement {Retirement(self.0.clone())}
    pub fn receipt(&self)->Receipt {self.0.lock().expect("pipe owner").receipt()}
    pub fn raw_handle(&self)->HANDLE {self.0.lock().expect("pipe owner").read.as_ref().unwrap().handle.as_raw_handle()}
    pub fn open(path:&str,read:bool,write:bool)->io::Result<Self> {
        use std::os::windows::fs::OpenOptionsExt;
        let file=std::fs::OpenOptions::new().read(read).write(write).custom_flags(FILE_FLAG_OVERLAPPED).open(path)?;
        Self::from_handle(file.into())
    }
    pub fn server(name:&str,first:bool,read:bool,write:bool,instances:u32)->io::Result<Self> {
        let name:Vec<u16>=name.encode_utf16().chain([0]).collect();
        if name.len()>256||name[..name.len()-1].contains(&0){return Err(io::ErrorKind::InvalidInput.into());}
        crate::windows_create::with_private_security(|security| {
            let access=match(read,write){(true,true)=>PIPE_ACCESS_DUPLEX,(true,false)=>PIPE_ACCESS_INBOUND,
                (false,true)=>PIPE_ACCESS_OUTBOUND,_=>return Err(io::ErrorKind::InvalidInput.into())};
            let raw=unsafe{CreateNamedPipeW(name.as_ptr(),access|FILE_FLAG_OVERLAPPED|if first{FILE_FLAG_FIRST_PIPE_INSTANCE}else{0},
                PIPE_TYPE_BYTE|PIPE_READMODE_BYTE|PIPE_WAIT|PIPE_REJECT_REMOTE_CLIENTS,instances,BLOCK as u32,BLOCK as u32,0,security)};
            if raw==INVALID_HANDLE_VALUE{return Err(io::Error::last_os_error());}
            Self::from_handle(unsafe{OwnedHandle::from_raw_handle(raw)})
        })
    }
    pub async fn connect(&mut self)->io::Result<()> {
        std::future::poll_fn(|cx| {
            let mut state=self.0.lock().expect("pipe owner");
            if state.retiring{return Poll::Ready(Err(io::ErrorKind::Interrupted.into()));}
            if state.connecting {
                return state.read.as_mut().unwrap().finish(cx).map(|result|result.map(|_|()));
            }
            state.connecting=true;let op=state.read.as_mut().unwrap();op.prepare(cx)?;
            let ok=unsafe{ConnectNamedPipe(op.handle.as_raw_handle(),&mut *op.overlapped)};
            if ok==0&&unsafe{GetLastError()}==ERROR_PIPE_CONNECTED {op.completed+=1;return Poll::Ready(Ok(()));}
            op.submitted(ok,0).map(|result|result.map(|_|()))
        }).await
    }
    pub fn begin_retirement(&mut self){self.0.lock().expect("pipe owner").begin_retirement();}
    pub fn poll_retired(&mut self,cx:&mut Context<'_>)->Poll<io::Result<Receipt>> {self.0.lock().expect("pipe owner").poll_retired(cx)}
    pub async fn retire(self)->io::Result<Receipt> {self.retirement().finish().await}
}
impl Retirement {pub async fn finish(self)->io::Result<Receipt> {
    std::future::poll_fn(|cx|self.0.lock().expect("pipe retirement owner").poll_retired(cx)).await
}}
impl AsyncRead for Pipe {
    fn poll_read(self:Pin<&mut Self>,cx:&mut Context<'_>,out:&mut ReadBuf<'_>)->Poll<io::Result<()>> {
        if out.remaining()==0{return Poll::Ready(Ok(()));}
        let mut state=self.0.lock().expect("pipe owner");
        if state.retiring{return Poll::Ready(Err(io::ErrorKind::Interrupted.into()));}
        if state.available==0 {
            let op=state.read.as_mut().unwrap();
            let result=if op.pending{op.finish(cx)}else{
                op.prepare(cx)?;let mut n=0;
                let ok=unsafe{ReadFile(op.handle.as_raw_handle(),op.buffer.as_mut_ptr(),BLOCK as u32,&mut n,&mut *op.overlapped)};
                op.submitted(ok,n)
            };
            let n=match result{Poll::Pending=>return Poll::Pending,Poll::Ready(Ok(n))=>n,
                Poll::Ready(Err(error)) if error.raw_os_error()==Some(ERROR_BROKEN_PIPE as i32)=>0,
                Poll::Ready(Err(error))=>return Poll::Ready(Err(error))};
            state.offset=0;state.available=n;
        }
        let count=state.available.min(out.remaining());
        out.put_slice(&state.read.as_ref().unwrap().buffer[state.offset..state.offset+count]);
        state.offset+=count;state.available-=count;Poll::Ready(Ok(()))
    }
}
impl AsyncWrite for Pipe {
    fn poll_write(self:Pin<&mut Self>,cx:&mut Context<'_>,bytes:&[u8])->Poll<io::Result<usize>> {
        let mut state=self.0.lock().expect("pipe owner");
        if state.retiring{return Poll::Ready(Err(io::ErrorKind::Interrupted.into()));}
        let count=bytes.len().min(BLOCK);
        if state.write.as_ref().unwrap().pending {
            let size=state.write_size;
            if bytes.len()<size||bytes[..size]!=state.write.as_ref().unwrap().buffer[..size] {return Poll::Ready(Err(io::ErrorKind::InvalidInput.into()));}
            state.write.as_mut().unwrap().finish(cx)
        }else{
            if count==0{return Poll::Ready(Ok(0));}
            state.write_size=count;let op=state.write.as_mut().unwrap();op.buffer[..count].copy_from_slice(&bytes[..count]);
            op.prepare(cx)?;let mut n=0;
            let ok=unsafe{WriteFile(op.handle.as_raw_handle(),op.buffer.as_ptr(),count as u32,&mut n,&mut *op.overlapped)};
            op.submitted(ok,n)
        }
    }
    fn poll_flush(self:Pin<&mut Self>,cx:&mut Context<'_>)->Poll<io::Result<()>> {
        let mut state=self.0.lock().expect("pipe owner");
        state.write.as_mut().unwrap().finish(cx).map(|result|result.map(|_|()))
    }
    fn poll_shutdown(mut self:Pin<&mut Self>,cx:&mut Context<'_>)->Poll<io::Result<()>> {
        self.poll_retired(cx).map(|result|result.map(|_|()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cancelled_read_keeps_original_overlapped_until_actual_completion()->io::Result<()> {
        tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async {
            let name=format!(r"\\.\pipe\sub-v3-owned-{}-{:x}",std::process::id(),u128::from_le_bytes(crate::random()?[..16].try_into().unwrap()));
            let mut server=Pipe::server(&name,true,true,true,1)?;let client=Pipe::open(&name,true,true)?;
            server.connect().await?;
            let before=server.receipt();
            std::future::poll_fn(|cx|{let mut bytes=[0;1];let mut buffer=ReadBuf::new(&mut bytes);
                assert!(Pin::new(&mut server).poll_read(cx,&mut buffer).is_pending());Poll::Ready(())}).await;
            let entered=server.receipt();assert_eq!(entered.read_entered,before.read_entered+1);
            assert_eq!(entered.read_completed,before.read_completed);
            server.begin_retirement();assert!(!server.receipt().retired);
            let receipt=tokio::time::timeout(std::time::Duration::from_secs(5),server.retire()).await??;
            assert!(receipt.retired&&receipt.cancel_requested);assert_eq!(receipt.read_entered,receipt.read_completed);
            assert!(client.retire().await?.retired);Ok(())
        })
    }
    #[test]
    fn dropped_reader_retains_original_identity_through_completion_and_callback_join()->io::Result<()> {
        tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async {
            let name=format!(r"\\.\pipe\sub-v3-drop-{}-{:x}",std::process::id(),u128::from_le_bytes(crate::random()?[..16].try_into().unwrap()));
            let mut server=Pipe::server(&name,true,true,true,1)?;let client=Pipe::open(&name,true,true)?;
            server.connect().await?;
            std::future::poll_fn(|cx|{let mut bytes=[0;1];let mut buffer=ReadBuf::new(&mut bytes);
                assert!(Pin::new(&mut server).poll_read(cx,&mut buffer).is_pending());Poll::Ready(())}).await;
            let original=server.receipt();let retirement=server.retirement();drop(server);
            let observed=tokio::time::timeout(std::time::Duration::from_secs(5),retirement.finish()).await??;
            assert_eq!(observed.resource_id,original.resource_id);
            assert_eq!(observed.read_entered,original.read_entered);
            assert_eq!(observed.read_entered,observed.read_completed);
            assert!(observed.retired&&observed.cancel_requested);
            assert!(client.retire().await?.retired);Ok(())
        })
    }
}
