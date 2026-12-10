//! Stage 3 — Connection: turns a raw TCP byte stream into whole Frames.
//!
//! The problem: TCP delivers a *stream of bytes*, not messages. One read()
//! might return half a command, exactly one command, or several commands.
//!
//! The solution: keep a growing buffer per client.
//!   1. Try to parse a frame from the buffer.
//!   2. Success?    → remove those bytes from the buffer, return the frame.
//!      Incomplete? → read more bytes from the socket into the buffer, go to 1.
//!
//!   buffer: [*1\r\n$4\r\nPI]           → Incomplete, read more
//!   buffer: [*1\r\n$4\r\nPING\r\n*1\r] → parse PING (14 bytes), remove them
//!   buffer: [*1\r]                     → leftover start of the NEXT command

use bytes::{Buf, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::TcpStream;

use crate::frame::{self, Frame, ParseError};

pub struct Connection {
    /// The socket, wrapped so small writes are collected and sent together.
    stream: BufWriter<TcpStream>,
    /// Bytes received from the client but not yet parsed into a frame.
    buffer: BytesMut,
}

impl Connection {
    pub fn new(socket: TcpStream) -> Connection {
        Connection {
            stream: BufWriter::new(socket),
            buffer: BytesMut::with_capacity(4096),
        }
    }

    /// Read the next complete frame from the client.
    ///
    ///   Ok(Some(frame)) → got a frame
    ///   Ok(None)        → client closed the connection cleanly
    ///   Err(..)         → protocol error, or closed in the middle of a frame
    pub async fn read_frame(&mut self) -> anyhow::Result<Option<Frame>> {
        loop {
            // 1. Maybe the buffer already holds a full frame
            //    (e.g. the client pipelined several commands).
            match frame::parse(&self.buffer) {
                Ok((frame, used)) => {
                    self.buffer.advance(used); // drop the bytes we just parsed
                    return Ok(Some(frame));
                }
                Err(ParseError::Incomplete) => {} // need more bytes, see below
                Err(e @ ParseError::Invalid(_)) => return Err(e.into()),
            }

            // 2. Not enough data yet → read more from the socket.
            //    read_buf appends to the end of `buffer` and grows it if needed.
            let n = self.stream.read_buf(&mut self.buffer).await?;

            if n == 0 {
                // The client closed the connection.
                return if self.buffer.is_empty() {
                    Ok(None) // clean close, between frames
                } else {
                    anyhow::bail!("connection closed in the middle of a frame")
                };
            }
        }
    }

    /// Send one frame to the client.
    pub async fn write_frame(&mut self, frame: &Frame) -> anyhow::Result<()> {
        let mut out = Vec::new();
        frame.encode(&mut out);
        self.stream.write_all(&out).await?;
        // BufWriter holds data in memory until flushed — without this the
        // client would wait forever for the reply.
        self.stream.flush().await?;
        Ok(())
    }
}
