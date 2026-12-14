//! Connection: turns a raw TCP byte stream into whole [`Frame`]s and back.
//!
//! TCP delivers a *stream of bytes*, not messages. One `read()` might return
//! half a command, exactly one command, or several pipelined commands. So each
//! connection keeps an input buffer:
//!
//!   1. Try to parse a frame from the buffer.
//!   2. Success?    → remove those bytes from the buffer, return the frame.
//!      Incomplete? → read more bytes from the socket into the buffer, go to 1.
//!
//! Replies are collected in an output buffer and sent with [`Connection::flush`].
//! The client loop flushes only when no more pipelined input is waiting, so 100
//! pipelined commands are answered with one `write()` instead of 100.

use bytes::{Buf, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::frame::{self, Frame, ParseError};

pub struct Connection {
    stream: TcpStream,
    /// Bytes received but not yet parsed into a frame.
    input: BytesMut,
    /// Encoded replies not yet written to the socket.
    output: Vec<u8>,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Connection {
        Connection {
            stream,
            input: BytesMut::with_capacity(16 * 1024),
            output: Vec::with_capacity(16 * 1024),
        }
    }

    /// Read the next complete frame.
    ///
    ///   Ok(Some(frame)) → got a frame
    ///   Ok(None)        → peer closed the connection cleanly
    ///   Err(..)         → protocol error, or closed in the middle of a frame
    ///
    /// Cancel-safe: if this future is dropped (e.g. in `tokio::select!`), any
    /// bytes already read stay in the buffer for the next call.
    pub async fn read_frame(&mut self) -> anyhow::Result<Option<Frame>> {
        loop {
            match frame::parse(&self.input) {
                Ok((frame, used)) => {
                    self.input.advance(used);
                    return Ok(Some(frame));
                }
                Err(ParseError::Incomplete) => {}
                Err(e @ ParseError::Invalid(_)) => return Err(e.into()),
            }

            if self.stream.read_buf(&mut self.input).await? == 0 {
                return if self.input.is_empty() {
                    Ok(None)
                } else {
                    anyhow::bail!("connection closed in the middle of a frame")
                };
            }
        }
    }

    /// Parse one complete frame from the bytes already received, without
    /// reading from the socket. `Ok(None)` means "need more data".
    pub fn parse_buffered(&mut self) -> Result<Option<Frame>, ParseError> {
        match frame::parse(&self.input) {
            Ok((frame, used)) => {
                self.input.advance(used);
                Ok(Some(frame))
            }
            Err(ParseError::Incomplete) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Read more bytes from the socket into the input buffer.
    /// Returns 0 when the peer closed the connection. Cancel-safe.
    pub async fn fill(&mut self) -> std::io::Result<usize> {
        self.stream.read_buf(&mut self.input).await
    }

    /// True if some (possibly partial) input is already buffered.
    pub fn has_buffered_input(&self) -> bool {
        !self.input.is_empty()
    }

    /// Number of reply bytes waiting to be flushed.
    pub fn pending_output(&self) -> usize {
        self.output.len()
    }

    /// Add a reply to the output buffer (does not send it yet).
    pub fn queue_frame(&mut self, frame: &Frame) {
        frame.encode(&mut self.output);
    }

    /// Add already-encoded bytes to the output buffer.
    pub fn queue_raw(&mut self, bytes: &[u8]) {
        self.output.extend_from_slice(bytes);
    }

    /// Send everything in the output buffer.
    pub async fn flush(&mut self) -> std::io::Result<()> {
        if !self.output.is_empty() {
            self.stream.write_all(&self.output).await?;
            self.output.clear();
            // Don't keep a huge buffer around after one giant reply.
            if self.output.capacity() > 1024 * 1024 {
                self.output.shrink_to(16 * 1024);
            }
        }
        Ok(())
    }

    /// Queue a frame and send it immediately.
    pub async fn write_frame(&mut self, frame: &Frame) -> std::io::Result<()> {
        self.queue_frame(frame);
        self.flush().await
    }
}
