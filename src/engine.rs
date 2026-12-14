use crate::{
    journal::{Changes, Journal},
    store::Store,
};
use bytes::Bytes;
use std::{collections::HashSet, io, path::Path, sync::RwLock};

type Command = Vec<Bytes>;
#[derive(Default)]
pub struct Engine {
    db: Store,
    gate: RwLock<Option<Journal>>,
}

impl Engine {
    pub fn open(path: &Path) -> io::Result<Self> {
        let db = Store::default();
        let log = Journal::open(path, &db)?;
        Ok(Self {
            db,
            gate: RwLock::new(Some(log)),
        })
    }
    pub fn expire(&self) {
        let _guard = self.gate.read().unwrap();
        self.db.expire();
    }
    fn commit(&self, commands: Vec<Command>, multi: bool) -> Vec<u8> {
        let mut keys = HashSet::new();
        for a in &commands {
            match a[0].to_ascii_uppercase().as_slice() {
                b"DEL" => keys.extend(a[1..].iter().cloned()),
                b"INCR" | b"SET" | b"EXPIRE" => {
                    keys.insert(a[1].clone());
                }
                _ => (),
            }
        }
        if keys.is_empty() && !multi {
            let _guard = self.gate.read().unwrap();
            return self.db.execute(&commands[0]);
        }
        // Hold the publication barrier through sync. Roll back oversized batches.
        let mut gate = self.gate.write().unwrap();
        let snapshot = || {
            keys.iter()
                .map(|k| (k.clone(), self.db.snapshot(k)))
                .collect::<Changes>()
        };
        let before = snapshot();
        let mut out = if multi {
            format!("*{}\r\n", commands.len()).into_bytes()
        } else {
            vec![]
        };
        for a in commands {
            out.extend(self.db.execute(&a));
            if out.len() > 8 * 1024 * 1024 {
                self.db.restore(before);
                return b"-ERR reply too large; transaction cancelled\r\n".to_vec();
            }
        }
        if let Some(log) = gate.as_mut().filter(|_| !keys.is_empty()) {
            let changes = snapshot();
            let size: usize = changes
                .iter()
                .map(|(k, v)| k.len() + v.as_ref().map_or(0, |x| x.body.len()))
                .sum();
            if size > 4 * 1024 * 1024 {
                self.db.restore(before);
                return b"-ERR change limit; transaction cancelled\r\n".to_vec();
            }
            if let Err(e) = log.append(&changes) {
                tracing::error!(kind=?e.kind(),"persistence failed; stopping before acknowledgement");
                std::process::exit(1)
            }
        }
        out
    }
}

#[derive(Default)]
pub struct Session {
    queue: Option<Vec<Command>>,
    bytes: usize,
    dirty: bool,
}
impl Session {
    pub fn run(&mut self, engine: &Engine, a: Command) -> Vec<u8> {
        let n = a.len();
        let cmd = a[0].to_ascii_uppercase();
        let valid = match cmd.as_slice() {
            b"MULTI" if n == 1 => {
                if self.queue.is_some() {
                    return b"-ERR nested MULTI\r\n".to_vec();
                }
                self.queue = Some(vec![]);
                self.bytes = 0;
                self.dirty = false;
                return b"+OK\r\n".to_vec();
            }
            b"EXEC" | b"DISCARD" if n == 1 => {
                let Some(batch) = self.queue.take() else {
                    return b"-ERR no transaction\r\n".to_vec();
                };
                if cmd == b"DISCARD" {
                    return b"+OK\r\n".to_vec();
                }
                if self.dirty {
                    return b"-EXECABORT invalid queued command\r\n".to_vec();
                }
                return engine.commit(batch, true);
            }
            b"PING" => n <= 2,
            b"GET" | b"ECHO" | b"INCR" | b"TTL" | b"PTTL" => n == 2,
            b"EXPIRE" => n == 3,
            b"SET" => n == 3 || n == 5,
            b"EXISTS" | b"DEL" => n >= 2,
            _ => false,
        };
        if !valid {
            self.dirty = true;
            return b"-ERR unknown command or invalid arity\r\n".to_vec();
        }
        if let Some(q) = self.queue.as_mut() {
            self.bytes = self.bytes.saturating_add(a.iter().map(Bytes::len).sum());
            if q.len() >= 128 || self.bytes > 1024 * 1024 {
                self.dirty = true;
                return b"-ERR queue limit\r\n".to_vec();
            }
            q.push(a);
            return b"+QUEUED\r\n".to_vec();
        }
        engine.commit(vec![a], false)
    }
}
