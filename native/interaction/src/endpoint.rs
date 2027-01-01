//! Typed endpoint disposal supplied by the product's actual platform owner.
//! This crate never imports custody, launch policy, guardian or wire.
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
pub trait ReadOwner: AsyncRead + Unpin + Send {
    fn retire(&mut self);
    fn poll_retired(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>>;
}
pub trait WriteOwner: AsyncWrite + Unpin + Send {
    fn retire(&mut self);
    fn poll_retired(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>>;
}
pub struct Endpoint<T> {
    io: T,
    begin: fn(&mut T),
    finish: fn(&mut T, &mut Context<'_>) -> Poll<io::Result<()>>,
}
impl<T> Endpoint<T> {
    pub fn new(
        io: T,
        begin: fn(&mut T),
        finish: fn(&mut T, &mut Context<'_>) -> Poll<io::Result<()>>,
    ) -> Self {
        Self { io, begin, finish }
    }
}
impl<T: AsyncRead + Unpin> AsyncRead for Endpoint<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().io).poll_read(cx, buffer)
    }
}
impl<T: AsyncWrite + Unpin> AsyncWrite for Endpoint<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().io).poll_write(cx, bytes)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().io).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().io).poll_shutdown(cx)
    }
}
impl<T: AsyncRead + Unpin + Send> ReadOwner for Endpoint<T> {
    fn retire(&mut self) {
        (self.begin)(&mut self.io)
    }
    fn poll_retired(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        (self.finish)(&mut self.io, cx)
    }
}
impl<T: AsyncWrite + Unpin + Send> WriteOwner for Endpoint<T> {
    fn retire(&mut self) {
        (self.begin)(&mut self.io)
    }
    fn poll_retired(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        (self.finish)(&mut self.io, cx)
    }
}
