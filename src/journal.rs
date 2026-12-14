use crate::store::{Store, Value};
use bytes::Bytes;
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    path::Path,
};

pub type Changes = Vec<(Bytes, Option<Value>)>;
pub struct Journal(File);

impl Journal {
    pub fn open(path: &Path, db: &Store) -> io::Result<Self> {
        let mut f = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(path)?;
        let size = f.metadata()?.len();
        let mut offset = 0;
        while offset < size {
            if size - offset < 8 {
                break;
            }
            let mut header = [0; 8];
            f.read_exact(&mut header)?;
            let len = u32::from_le_bytes(header[..4].try_into().unwrap()) as u64;
            if len > 32 * 1024 * 1024 {
                return Err(io::Error::other("oversized journal record"));
            }
            if size - offset < 8 + len {
                break;
            }
            let mut data = vec![0; len as usize];
            f.read_exact(&mut data)?;
            if crc32fast::hash(&data).to_le_bytes() != header[4..] {
                return Err(io::Error::other("journal checksum mismatch"));
            }
            db.restore(serde_json::from_slice(&data)?);
            offset += 8 + len;
        }
        if offset < size {
            tracing::warn!(offset, "removing incomplete journal tail");
            f.set_len(offset)?;
            f.sync_all()?;
        }
        db.expire();
        Ok(Self(f))
    }

    pub fn append(&mut self, changes: &Changes) -> io::Result<()> {
        let data = serde_json::to_vec(changes)?;
        if data.len() > 32 * 1024 * 1024 {
            return Err(io::Error::other("record too large"));
        }
        self.0.write_all(&(data.len() as u32).to_le_bytes())?;
        self.0.write_all(&crc32fast::hash(&data).to_le_bytes())?;
        self.0.write_all(&data)?;
        self.0.sync_data()
    }
}
