//! Binary snapshot file (our own compact format, similar in spirit to Redis RDB).
//!
//! ```text
//! "RCLONE" 0x00 0x01                  magic + format version
//! repeated:
//!   [0xFC <u64 expires_at_ms>]        optional TTL for the next key
//!   <type u8> <key> <value>           0=string 1=list 2=hash 3=set 4=zset
//! 0xFF                                end of data
//! <u64 checksum>                      FNV-1a of everything above
//! ```
//! Strings ("blobs") are written as `<u32 length><bytes>`, counts as `u32`,
//! scores as `f64`, all little-endian. The file is written to a temp file
//! and atomically renamed, so a crash never leaves a half-written snapshot.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::Path;

use bytes::Bytes;

use crate::db::{Snapshot, SortedSet, Value};
use crate::util::Fnv;

const MAGIC: &[u8; 8] = b"RCLONE\x00\x01";
const OP_EXPIRE: u8 = 0xFC;
const OP_EOF: u8 = 0xFF;
const T_STRING: u8 = 0;
const T_LIST: u8 = 1;
const T_HASH: u8 = 2;
const T_SET: u8 = 3;
const T_ZSET: u8 = 4;

/// Writer that also checksums everything it writes.
struct Out<W: Write> {
    inner: W,
    hash: Fnv,
}

impl<W: Write> Out<W> {
    fn bytes(&mut self, b: &[u8]) -> io::Result<()> {
        self.hash.update(b);
        self.inner.write_all(b)
    }
    fn u8(&mut self, v: u8) -> io::Result<()> {
        self.bytes(&[v])
    }
    fn u32(&mut self, v: usize) -> io::Result<()> {
        let v = u32::try_from(v).map_err(|_| io::Error::other("value too large for snapshot"))?;
        self.bytes(&v.to_le_bytes())
    }
    fn u64(&mut self, v: u64) -> io::Result<()> {
        self.bytes(&v.to_le_bytes())
    }
    fn blob(&mut self, b: &[u8]) -> io::Result<()> {
        self.u32(b.len())?;
        self.bytes(b)
    }
}

/// Write a snapshot to `path` (via a temp file + rename).
pub fn save(path: &Path, snapshot: &Snapshot) -> io::Result<()> {
    let temp = path.with_extension(format!("tmp-{}", std::process::id()));
    let result = write_file(&temp, snapshot).and_then(|_| std::fs::rename(&temp, path));
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

fn write_file(path: &Path, snapshot: &Snapshot) -> io::Result<()> {
    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)?;
    let mut out = Out {
        inner: BufWriter::with_capacity(256 * 1024, file),
        hash: Fnv::default(),
    };
    out.bytes(MAGIC)?;
    for (key, value, expires_at) in snapshot {
        if let Some(at) = expires_at {
            out.u8(OP_EXPIRE)?;
            out.u64(*at)?;
        }
        match value {
            Value::Str(s) => {
                out.u8(T_STRING)?;
                out.blob(key)?;
                out.blob(s)?;
            }
            Value::List(list) => {
                out.u8(T_LIST)?;
                out.blob(key)?;
                out.u32(list.len())?;
                for item in list {
                    out.blob(item)?;
                }
            }
            Value::Hash(hash) => {
                out.u8(T_HASH)?;
                out.blob(key)?;
                out.u32(hash.len())?;
                for (f, v) in hash {
                    out.blob(f)?;
                    out.blob(v)?;
                }
            }
            Value::Set(set) => {
                out.u8(T_SET)?;
                out.blob(key)?;
                out.u32(set.len())?;
                for m in set {
                    out.blob(m)?;
                }
            }
            Value::ZSet(zset) => {
                out.u8(T_ZSET)?;
                out.blob(key)?;
                out.u32(zset.len())?;
                for (m, score) in zset.iter() {
                    out.blob(m)?;
                    out.bytes(&score.to_le_bytes())?;
                }
            }
        }
    }
    out.u8(OP_EOF)?;
    let checksum = out.hash.finish();
    out.inner.write_all(&checksum.to_le_bytes())?;
    let file: File = out.inner.into_inner().map_err(|e| e.into_error())?;
    file.sync_all()
}

/// Reader over an in-memory file.
struct In<'a> {
    data: &'a [u8],
    pos: usize,
}

fn corrupt(msg: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("snapshot is corrupt: {msg}"),
    )
}

impl In<'_> {
    fn take(&mut self, n: usize) -> io::Result<&[u8]> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|&e| e <= self.data.len())
            .ok_or_else(|| corrupt("unexpected end of file"))?;
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Ok(slice)
    }
    fn u8(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> io::Result<usize> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()) as usize)
    }
    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn f64(&mut self) -> io::Result<f64> {
        Ok(f64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn blob(&mut self) -> io::Result<Bytes> {
        let len = self.u32()?;
        Ok(Bytes::copy_from_slice(self.take(len)?))
    }
}

/// Read a snapshot file.
pub fn load(path: &Path) -> io::Result<Snapshot> {
    let data = std::fs::read(path)?;
    if data.len() < MAGIC.len() + 9 || &data[..MAGIC.len()] != MAGIC {
        return Err(corrupt("bad header (not a redis-clone snapshot?)"));
    }
    let (body, checksum) = data.split_at(data.len() - 8);
    let mut hash = Fnv::default();
    hash.update(body);
    if hash.finish() != u64::from_le_bytes(checksum.try_into().unwrap()) {
        return Err(corrupt("checksum mismatch"));
    }

    let mut input = In {
        data: body,
        pos: MAGIC.len(),
    };
    let mut snapshot = Vec::new();
    let mut expires_at = None;
    loop {
        let op = input.u8()?;
        let value = match op {
            OP_EOF => break,
            OP_EXPIRE => {
                expires_at = Some(input.u64()?);
                continue;
            }
            T_STRING => {
                let key = input.blob()?;
                (key, Value::Str(input.blob()?))
            }
            T_LIST => {
                let key = input.blob()?;
                let n = input.u32()?;
                let mut list = VecDeque::with_capacity(n.min(1 << 20));
                for _ in 0..n {
                    list.push_back(input.blob()?);
                }
                (key, Value::List(list))
            }
            T_HASH => {
                let key = input.blob()?;
                let n = input.u32()?;
                let mut hash = HashMap::with_capacity(n.min(1 << 20));
                for _ in 0..n {
                    let f = input.blob()?;
                    hash.insert(f, input.blob()?);
                }
                (key, Value::Hash(hash))
            }
            T_SET => {
                let key = input.blob()?;
                let n = input.u32()?;
                let mut set = HashSet::with_capacity(n.min(1 << 20));
                for _ in 0..n {
                    set.insert(input.blob()?);
                }
                (key, Value::Set(set))
            }
            T_ZSET => {
                let key = input.blob()?;
                let n = input.u32()?;
                let mut zset = SortedSet::new();
                for _ in 0..n {
                    let m = input.blob()?;
                    zset.insert(m, input.f64()?);
                }
                (key, Value::ZSet(zset))
            }
            other => return Err(corrupt(&format!("unknown record type {other}"))),
        };
        snapshot.push((value.0, value.1, expires_at.take()));
    }
    Ok(snapshot)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_every_type() {
        let mut zset = SortedSet::new();
        zset.insert(Bytes::from("m"), 1.5);
        let snapshot: Snapshot = vec![
            (
                Bytes::from("s"),
                Value::Str(Bytes::from("hello")),
                Some(4_000_000_000_000),
            ),
            (
                Bytes::from("l"),
                Value::List(VecDeque::from(vec![Bytes::from("a"), Bytes::from("b")])),
                None,
            ),
            (
                Bytes::from("h"),
                Value::Hash(HashMap::from([(Bytes::from("f"), Bytes::from("v"))])),
                None,
            ),
            (
                Bytes::from("e"),
                Value::Set(HashSet::from([Bytes::from("x")])),
                None,
            ),
            (Bytes::from("z"), Value::ZSet(zset), None),
        ];
        let path =
            std::env::temp_dir().join(format!("rclone-snap-test-{}.rcdb", std::process::id()));
        save(&path, &snapshot).unwrap();
        let loaded = load(&path).unwrap();
        assert_eq!(loaded.len(), 5);
        let s = loaded.iter().find(|e| e.0 == "s").unwrap();
        assert!(matches!(&s.1, Value::Str(v) if v == "hello"));
        assert_eq!(s.2, Some(4_000_000_000_000));
        let z = loaded.iter().find(|e| e.0 == "z").unwrap();
        assert!(matches!(&z.1, Value::ZSet(z) if z.score(b"m") == Some(1.5)));

        // Flip one byte: the checksum must catch it.
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[12] ^= 0xFF;
        std::fs::write(&path, bytes).unwrap();
        assert!(load(&path).is_err());
        std::fs::remove_file(&path).unwrap();
    }
}
