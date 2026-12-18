//! Linux controlling PTY, one registered master shared by input, output and resize.
//! The master is nonblocking; the child owns only blocking slave descriptors.
use crate::spec::Terminal;
use std::{
    fs::File,
    io::{self, Read, Write},
    mem::MaybeUninit,
    os::fd::{AsRawFd, FromRawFd},
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, ready},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf, unix::AsyncFd};

fn check(result: libc::c_int) -> io::Result<libc::c_int> {
    if result < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(result)
    }
}
fn size(rows: u16, columns: u16) -> libc::winsize {
    libc::winsize {
        ws_row: rows,
        ws_col: columns,
        ws_xpixel: 0,
        ws_ypixel: 0,
    }
}

#[derive(Clone)]
pub(crate) struct Pty(Rc<AsyncFd<File>>);
impl Pty {
    pub(crate) fn open(config: &Terminal) -> io::Result<(Self, [File; 3])> {
        // SAFETY: each successful open transfers a new descriptor exactly once.
        // TIOCGPTPEER opens the peer of this pinned master, not a pathname;
        // both ends are close-on-exec from creation. No inherited extra slave.
        let (master, slave) = unsafe {
            let master = File::from_raw_fd(check(libc::posix_openpt(
                libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC | libc::O_NONBLOCK,
            ))?);
            let fd = master.as_raw_fd();
            check(libc::grantpt(fd))?;
            check(libc::unlockpt(fd))?;
            let slave = File::from_raw_fd(check(libc::ioctl(
                fd,
                libc::TIOCGPTPEER,
                libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC,
            ))?);
            let fd = slave.as_raw_fd();
            let mut term = MaybeUninit::<libc::termios>::uninit();
            check(libc::tcgetattr(fd, term.as_mut_ptr()))?;
            let mut term = term.assume_init();
            if config.echo {
                term.c_lflag |= libc::ECHO;
            } else {
                term.c_lflag &= !(libc::ECHO | libc::ECHONL);
            }
            check(libc::tcsetattr(fd, libc::TCSANOW, &term))?;
            check(libc::ioctl(
                fd,
                libc::TIOCSWINSZ,
                &size(config.rows, config.columns),
            ))?;
            (master, slave)
        };
        // SAFETY: AsyncFd owns the original file until deregistration. The Rc
        // shares this one registration, not duplicate descriptor registrations.
        let master = Self(Rc::new(unsafe { AsyncFd::register(master)? }));
        Ok((master, [slave.try_clone()?, slave.try_clone()?, slave]))
    }
    pub(crate) fn resize(&self, rows: u16, columns: u16) -> io::Result<()> {
        // SAFETY: the master is pinned and the kernel reads a fully initialized size.
        check(unsafe {
            libc::ioctl(
                self.0.get_ref().as_raw_fd(),
                libc::TIOCSWINSZ,
                &size(rows, columns),
            )
        })?;
        Ok(())
    }
}
impl AsyncRead for Pty {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            let mut ready = ready!(self.0.poll_read_ready(cx))?;
            match ready.try_io(|inner| inner.get_ref().read(buf.initialize_unfilled())) {
                Ok(Ok(n)) => {
                    buf.advance(n);
                    return Poll::Ready(Ok(()));
                }
                // A Linux master with its last slave closed reports EIO, not
                // zero. Only translate this on the PTY master, never pipes.
                Ok(Err(e)) if e.raw_os_error() == Some(libc::EIO) => return Poll::Ready(Ok(())),
                Ok(Err(e)) if e.kind() == io::ErrorKind::Interrupted => continue,
                Ok(Err(e)) => return Poll::Ready(Err(e)),
                Err(_) => continue,
            }
        }
    }
}
impl AsyncWrite for Pty {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        loop {
            let mut ready = ready!(self.0.poll_write_ready(cx))?;
            match ready.try_io(|inner| inner.get_ref().write(data)) {
                Ok(Err(e)) if e.kind() == io::ErrorKind::Interrupted => continue,
                Ok(result) => return Poll::Ready(result),
                Err(_) => continue,
            }
        }
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        // A PTY has no independent input half-close.
        Poll::Ready(Err(io::ErrorKind::Unsupported.into()))
    }
}
