//! RESP (REdis Serialization Protocol) — parsing and encoding.
//!
//! A *frame* is one complete RESP message. Every line ends with "\r\n".
//! The first byte says what type of frame it is:
//!
//!   +OK\r\n                      Simple string
//!   -ERR something\r\n           Error
//!   :42\r\n                      Integer
//!   $5\r\nhello\r\n              Bulk string (length-prefixed, may contain ANY bytes)
//!   $-1\r\n                      Null
//!   *-1\r\n                      Null array (e.g. BLPOP timeout, aborted EXEC)
//!   *2\r\n$3\r\nGET\r\n$1\r\nk\r\n  Array (here: ["GET", "k"])
//!
//! Clients send every command as an Array of Bulk strings:
//!   SET foo bar  →  *3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n
//!
//! This file has two jobs:
//!   parse()  : bytes  → Frame   (reading what the client sent)
//!   encode() : Frame  → bytes   (writing our reply)

use bytes::Bytes;
use std::fmt;

/// One RESP message.
#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Bytes),
    Null,
    NullArray,
    Array(Vec<Frame>),
}

impl Frame {
    /// `+OK`
    pub fn ok() -> Frame {
        Frame::Simple("OK".to_string())
    }

    pub fn simple(s: impl Into<String>) -> Frame {
        Frame::Simple(s.into())
    }

    pub fn error(msg: impl Into<String>) -> Frame {
        Frame::Error(msg.into())
    }

    pub fn bulk(data: impl Into<Bytes>) -> Frame {
        Frame::Bulk(data.into())
    }

    /// A bulk string from a static string, e.g. `Frame::text("message")`.
    pub fn text(s: &'static str) -> Frame {
        Frame::Bulk(Bytes::from_static(s.as_bytes()))
    }

    /// An array of bulk strings.
    pub fn bulks<I: IntoIterator<Item = Bytes>>(items: I) -> Frame {
        Frame::Array(items.into_iter().map(Frame::Bulk).collect())
    }

    /// `Some(bytes)` → bulk string, `None` → null.
    pub fn bulk_or_null(value: Option<Bytes>) -> Frame {
        value.map(Frame::Bulk).unwrap_or(Frame::Null)
    }

    pub fn is_error(&self) -> bool {
        matches!(self, Frame::Error(_))
    }

    /// Encode into a fresh byte vector.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode(&mut out);
        out
    }
}

/// Encode a command (`["SET", "k", "v"]`) as a RESP array of bulk strings.
/// Used for the append-only file and for replication.
pub fn encode_command(argv: &[Bytes], out: &mut Vec<u8>) {
    out.push(b'*');
    out.extend_from_slice(argv.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    for arg in argv {
        out.push(b'$');
        out.extend_from_slice(arg.len().to_string().as_bytes());
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
}

/// Why parsing stopped.
#[derive(Debug, PartialEq)]
pub enum ParseError {
    /// The buffer holds only PART of a frame. Not a real error:
    /// read more bytes from the socket and try again.
    Incomplete,
    /// The bytes are not valid RESP. The client is broken; close the connection.
    Invalid(String),
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParseError::Incomplete => write!(f, "incomplete frame"),
            ParseError::Invalid(msg) => write!(f, "protocol error: {msg}"),
        }
    }
}

impl std::error::Error for ParseError {}

/// Biggest bulk string we accept (same limit as real Redis).
const MAX_BULK_LEN: i64 = 512 * 1024 * 1024;
/// Biggest array we accept.
const MAX_ARRAY_LEN: i64 = 1024 * 1024;
/// Longest inline command line (`PING\r\n` typed into nc) we accept.
const MAX_INLINE_LEN: usize = 64 * 1024;
/// How deep arrays may be nested. Stops "*1\r\n*1\r\n*1\r\n..." from
/// making our recursive parser use too much stack.
const MAX_DEPTH: usize = 32;

// ─────────────────────────────── PARSING ───────────────────────────────

/// Try to parse ONE frame from the start of `buf`.
///
/// On success returns the frame AND how many bytes it used, so the caller
/// can remove exactly those bytes from its buffer. Any bytes after that
/// belong to the next frame (pipelining).
///
/// Never consumes anything on `Incomplete` — the caller just reads more
/// data and calls `parse` again with the bigger buffer.
pub fn parse(buf: &[u8]) -> Result<(Frame, usize), ParseError> {
    if buf.is_empty() {
        return Err(ParseError::Incomplete);
    }

    let mut pos = 0;
    let frame = if is_type_byte(buf[0]) {
        parse_frame(buf, &mut pos, 0)?
    } else {
        // Not RESP — treat as an "inline command" like `PING\r\n`.
        // This is what you send when you type into `nc` or `telnet`.
        parse_inline(buf, &mut pos)?
    };
    Ok((frame, pos))
}

fn is_type_byte(b: u8) -> bool {
    matches!(b, b'+' | b'-' | b':' | b'$' | b'*')
}

/// Parse one frame starting at `*pos`, moving `*pos` forward past it.
fn parse_frame(buf: &[u8], pos: &mut usize, depth: usize) -> Result<Frame, ParseError> {
    if depth > MAX_DEPTH {
        return Err(ParseError::Invalid("too many nested arrays".into()));
    }

    // Every frame starts with a line: <type byte><text>\r\n
    let line = read_line(buf, pos)?;
    let (type_byte, rest) = match line.split_first() {
        Some(parts) => parts,
        None => return Err(ParseError::Invalid("empty line".into())),
    };

    match type_byte {
        b'+' => Ok(Frame::Simple(to_string(rest)?)),
        b'-' => Ok(Frame::Error(to_string(rest)?)),
        b':' => Ok(Frame::Integer(to_int(rest)?)),

        b'$' => {
            let len = to_int(rest)?;
            if len == -1 {
                return Ok(Frame::Null);
            }
            if !(0..=MAX_BULK_LEN).contains(&len) {
                return Err(ParseError::Invalid(format!("invalid bulk length {len}")));
            }
            let len = len as usize;

            // We need `len` data bytes + the closing "\r\n".
            if buf.len() < *pos + len + 2 {
                return Err(ParseError::Incomplete);
            }
            let data = &buf[*pos..*pos + len];
            if &buf[*pos + len..*pos + len + 2] != b"\r\n" {
                return Err(ParseError::Invalid(
                    "bulk string not followed by \\r\\n".into(),
                ));
            }
            *pos += len + 2;
            Ok(Frame::Bulk(Bytes::copy_from_slice(data)))
        }

        b'*' => {
            let count = to_int(rest)?;
            if count == -1 {
                return Ok(Frame::NullArray);
            }
            if !(0..=MAX_ARRAY_LEN).contains(&count) {
                return Err(ParseError::Invalid(format!("invalid array length {count}")));
            }
            let mut items = Vec::with_capacity(count as usize);
            for _ in 0..count {
                // Each element is itself a full frame → recursion.
                items.push(parse_frame(buf, pos, depth + 1)?);
            }
            Ok(Frame::Array(items))
        }

        other => Err(ParseError::Invalid(format!(
            "unknown type byte '{}'",
            *other as char
        ))),
    }
}

/// Inline command: words separated by spaces, ending with "\r\n" (or just "\n").
///   "SET name vikas\r\n"  →  Array([Bulk("SET"), Bulk("name"), Bulk("vikas")])
fn parse_inline(buf: &[u8], pos: &mut usize) -> Result<Frame, ParseError> {
    let newline = match buf.iter().position(|&b| b == b'\n') {
        Some(i) => i,
        None if buf.len() > MAX_INLINE_LEN => {
            return Err(ParseError::Invalid("too big inline request".into()))
        }
        None => return Err(ParseError::Incomplete),
    };
    let mut line = &buf[..newline];
    if line.last() == Some(&b'\r') {
        line = &line[..line.len() - 1];
    }
    *pos = newline + 1;

    let words = line
        .split(|b| b.is_ascii_whitespace())
        .filter(|word| !word.is_empty())
        .map(|word| Frame::Bulk(Bytes::copy_from_slice(word)))
        .collect();
    Ok(Frame::Array(words))
}

/// Return the bytes from `*pos` up to (not including) the next "\r\n",
/// and move `*pos` past the "\r\n".
fn read_line<'a>(buf: &'a [u8], pos: &mut usize) -> Result<&'a [u8], ParseError> {
    let start = *pos;
    let remaining = &buf[start..];
    match remaining.windows(2).position(|w| w == b"\r\n") {
        Some(i) => {
            *pos = start + i + 2;
            Ok(&remaining[..i])
        }
        None => Err(ParseError::Incomplete),
    }
}

fn to_string(bytes: &[u8]) -> Result<String, ParseError> {
    String::from_utf8(bytes.to_vec()).map_err(|_| ParseError::Invalid("invalid UTF-8".into()))
}

fn to_int(bytes: &[u8]) -> Result<i64, ParseError> {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or_else(|| {
            ParseError::Invalid(format!(
                "invalid integer {:?}",
                String::from_utf8_lossy(bytes)
            ))
        })
}

// ─────────────────────────────── ENCODING ──────────────────────────────

impl Frame {
    /// Append this frame, in RESP format, to `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Frame::Simple(s) => {
                out.push(b'+');
                out.extend_from_slice(s.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Frame::Error(s) => {
                out.push(b'-');
                out.extend_from_slice(s.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Frame::Integer(n) => {
                out.push(b':');
                out.extend_from_slice(n.to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Frame::Bulk(data) => {
                out.push(b'$');
                out.extend_from_slice(data.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(data);
                out.extend_from_slice(b"\r\n");
            }
            Frame::Null => out.extend_from_slice(b"$-1\r\n"),
            Frame::NullArray => out.extend_from_slice(b"*-1\r\n"),
            Frame::Array(items) => {
                out.push(b'*');
                out.extend_from_slice(items.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                for item in items {
                    item.encode(out);
                }
            }
        }
    }
}

// ──────────────────────────────── TESTS ────────────────────────────────
// Run with: cargo test

#[cfg(test)]
mod tests {
    use super::*;

    /// Shortcut: Frame::Bulk from a string.
    fn bulk(s: &str) -> Frame {
        Frame::Bulk(Bytes::copy_from_slice(s.as_bytes()))
    }

    /// Parse and expect the WHOLE input to be used.
    fn parse_all(input: &[u8]) -> Frame {
        let (frame, used) = parse(input).expect("should parse");
        assert_eq!(used, input.len(), "should use every byte");
        frame
    }

    #[test]
    fn simple_types() {
        assert_eq!(parse_all(b"+OK\r\n"), Frame::Simple("OK".into()));
        assert_eq!(parse_all(b"-ERR bad\r\n"), Frame::Error("ERR bad".into()));
        assert_eq!(parse_all(b":1000\r\n"), Frame::Integer(1000));
        assert_eq!(parse_all(b":-5\r\n"), Frame::Integer(-5));
        assert_eq!(parse_all(b"$5\r\nhello\r\n"), bulk("hello"));
        assert_eq!(parse_all(b"$0\r\n\r\n"), bulk(""));
        assert_eq!(parse_all(b"$-1\r\n"), Frame::Null);
        assert_eq!(parse_all(b"*-1\r\n"), Frame::NullArray);
    }

    #[test]
    fn set_command() {
        let input = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n";
        assert_eq!(
            parse_all(input),
            Frame::Array(vec![bulk("SET"), bulk("foo"), bulk("bar")])
        );
    }

    #[test]
    fn bulk_is_binary_safe() {
        // The value itself contains \r\n and a zero byte — the length prefix
        // tells us where it ends, so this must still work.
        let input = b"$6\r\na\r\nb\0c\r\n";
        assert_eq!(
            parse_all(input),
            Frame::Bulk(Bytes::from_static(b"a\r\nb\0c"))
        );
    }

    #[test]
    fn every_partial_input_is_incomplete() {
        // TCP may deliver the command in ANY number of pieces.
        // Every prefix shorter than the full command must say "Incomplete".
        let input = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n";
        for cut in 0..input.len() {
            assert_eq!(
                parse(&input[..cut]),
                Err(ParseError::Incomplete),
                "prefix of length {cut} should be Incomplete"
            );
        }
    }

    #[test]
    fn pipelined_commands() {
        // Two commands arrive in one read: parse must stop after the first.
        let input = b"*1\r\n$4\r\nPING\r\n*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n";
        let (first, used) = parse(input).unwrap();
        assert_eq!(first, Frame::Array(vec![bulk("PING")]));
        assert_eq!(used, 14);

        let (second, used2) = parse(&input[used..]).unwrap();
        assert_eq!(second, Frame::Array(vec![bulk("ECHO"), bulk("hi")]));
        assert_eq!(used + used2, input.len());
    }

    #[test]
    fn inline_commands() {
        assert_eq!(parse_all(b"PING\r\n"), Frame::Array(vec![bulk("PING")]));
        assert_eq!(
            parse_all(b"SET  name   vikas\n"),
            Frame::Array(vec![bulk("SET"), bulk("name"), bulk("vikas")])
        );
        assert_eq!(parse(b"PIN"), Err(ParseError::Incomplete));
    }

    #[test]
    fn invalid_input() {
        assert!(matches!(parse(b"*x\r\n"), Err(ParseError::Invalid(_))));
        assert!(matches!(parse(b"$-5\r\n"), Err(ParseError::Invalid(_))));
        assert!(matches!(parse(b"*-2\r\n"), Err(ParseError::Invalid(_))));
        assert!(matches!(parse(b"$3\r\nabcXY"), Err(ParseError::Invalid(_))));
        assert!(matches!(
            parse(b"*1\r\n?oops\r\n"),
            Err(ParseError::Invalid(_))
        ));
    }

    #[test]
    fn deep_nesting_is_rejected() {
        let input = b"*1\r\n".repeat(100);
        assert!(matches!(parse(&input), Err(ParseError::Invalid(_))));
    }

    #[test]
    fn encode_every_type() {
        let cases: Vec<(Frame, &[u8])> = vec![
            (Frame::Simple("OK".into()), b"+OK\r\n"),
            (Frame::Error("ERR x".into()), b"-ERR x\r\n"),
            (Frame::Integer(-42), b":-42\r\n"),
            (bulk("hi"), b"$2\r\nhi\r\n"),
            (Frame::Null, b"$-1\r\n"),
            (Frame::Array(vec![]), b"*0\r\n"),
        ];
        for (frame, expected) in cases {
            let mut out = Vec::new();
            frame.encode(&mut out);
            assert_eq!(out, expected, "encoding {frame:?}");
        }
    }

    #[test]
    fn encode_then_parse_gives_same_frame() {
        let frame = Frame::Array(vec![
            bulk("SET"),
            Frame::Integer(7),
            Frame::Null,
            Frame::Array(vec![Frame::Simple("nested".into())]),
        ]);
        let mut out = Vec::new();
        frame.encode(&mut out);
        assert_eq!(parse_all(&out), frame);
    }
}
