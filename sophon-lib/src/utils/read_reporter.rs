//! An utility for downloading large files with progress reporting

use std::{
    io::{BufRead, Read},
    pin::Pin,
    task::Poll,
};

use rand::seq::IndexedRandom;
use tokio::io::{AsyncBufRead, AsyncRead};

/// Calls `callback` with the amount of bytes read in each operation. The callback closure is
/// responsible for keeping track of total amount read.
pub struct ReadReporter<R, F> {
    reader: R,
    callback: F,
}

impl<R, F> ReadReporter<R, F> {
    pub fn new(reader: R, callback: F) -> Self {
        Self { reader, callback }
    }
}

impl<R, F> Read for ReadReporter<R, F>
where
    R: Read,
    F: FnMut(u64),
{
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.reader
            .read(buf)
            .inspect(|read_amount| (self.callback)(*read_amount as u64))
    }

    fn read_vectored(&mut self, bufs: &mut [std::io::IoSliceMut<'_>]) -> std::io::Result<usize> {
        self.reader
            .read_vectored(bufs)
            .inspect(|read_amount| (self.callback)(*read_amount as u64))
    }
}

impl<R, F> BufRead for ReadReporter<R, F>
where
    R: BufRead,
    F: FnMut(u64),
{
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        self.reader.fill_buf()
    }

    fn consume(&mut self, amount: usize) {
        self.reader.consume(amount);
        (self.callback)(amount as u64)
    }

    fn read_until(&mut self, byte: u8, buf: &mut Vec<u8>) -> std::io::Result<usize> {
        self.reader
            .read_until(byte, buf)
            .inspect(|read_amount| (self.callback)(*read_amount as u64))
    }

    fn skip_until(&mut self, byte: u8) -> std::io::Result<usize> {
        self.reader
            .skip_until(byte)
            .inspect(|read_amount| (self.callback)(*read_amount as u64))
    }

    fn read_line(&mut self, buf: &mut String) -> std::io::Result<usize> {
        self.reader
            .read_line(buf)
            .inspect(|read_amount| (self.callback)(*read_amount as u64))
    }
}

impl<W: AsyncRead + Unpin, F> AsyncRead for ReadReporter<W, F>
where
    F: Fn(u64) + Unpin,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let prev_len = buf.filled().len() as u64;
        let poll = Pin::new(&mut self.reader).poll_read(cx, buf);
        if let Poll::Ready(_e) = &poll {
            let inc = buf.filled().len() as u64 - prev_len;
            (self.callback)(inc)
        }
        poll
    }
}

impl<W: AsyncBufRead + Unpin + AsyncRead, F> AsyncBufRead for ReadReporter<W, F>
where
    F: Fn(u64) + Unpin,
{
    fn poll_fill_buf(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<&[u8]>> {
        let this = self.get_mut();
        Pin::new(&mut this.reader).poll_fill_buf(cx)
    }

    fn consume(mut self: Pin<&mut Self>, amt: usize) {
        Pin::new(&mut self.reader).consume(amt);
        (self.callback)(amt as u64)
    }
}
