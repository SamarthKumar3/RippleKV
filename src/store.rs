use bytes::Bytes;
use dashmap::DashMap;
use std::time::Duration;
use std::time::SystemTime as Instant;

#[derive(Default)]
pub struct Store(DashMap<Bytes, Value>);
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Value {
    pub body: Bytes,
    deadline: Option<Instant>,
}
impl Value {
    fn live(&self) -> bool {
        self.deadline.is_none_or(|d| d > Instant::now())
    }
}

fn bulk(value: &Bytes) -> Vec<u8> {
    let mut out = format!("${}\r\n", value.len()).into_bytes();
    out.extend_from_slice(value);
    out.extend_from_slice(b"\r\n");
    out
}

impl Store {
    pub fn snapshot(&self, key: &Bytes) -> Option<Value> {
        self.0.get(key).filter(|v| v.live()).map(|v| v.clone())
    }

    pub fn restore(&self, changes: Vec<(Bytes, Option<Value>)>) {
        for (key, value) in changes {
            if let Some(v) = value {
                self.0.insert(key, v);
            } else {
                self.0.remove(&key);
            }
        }
    }

    pub fn expire(&self) {
        self.0.retain(|_, v| v.live());
    }

    pub fn execute(&self, args: &[Bytes]) -> Vec<u8> {
        const ERROR: &[u8] = b"-ERR unknown command or invalid arguments\r\n";
        match args {
            [cmd] if cmd.eq_ignore_ascii_case(b"PING") => b"+PONG\r\n".to_vec(),
            [cmd, msg]
                if cmd.eq_ignore_ascii_case(b"PING") || cmd.eq_ignore_ascii_case(b"ECHO") =>
            {
                bulk(msg)
            }
            [cmd, key] if cmd.eq_ignore_ascii_case(b"GET") => self
                .0
                .get(key)
                .filter(|v| v.live())
                .map_or_else(|| b"$-1\r\n".to_vec(), |v| bulk(&v.body)),
            [cmd, key, value, options @ ..] if cmd.eq_ignore_ascii_case(b"SET") => {
                let deadline = match options {
                    [] => None,
                    [unit, n] => {
                        let Some(amount) = std::str::from_utf8(n)
                            .ok()
                            .and_then(|s| s.parse::<u64>().ok())
                            .filter(|n| *n > 0)
                        else {
                            return ERROR.to_vec();
                        };
                        let ttl = if unit.eq_ignore_ascii_case(b"EX") {
                            Duration::from_secs(amount)
                        } else if unit.eq_ignore_ascii_case(b"PX") {
                            Duration::from_millis(amount)
                        } else {
                            return ERROR.to_vec();
                        };
                        let Some(end) = Instant::now().checked_add(ttl) else {
                            return ERROR.to_vec();
                        };
                        Some(end)
                    }
                    _ => return ERROR.to_vec(),
                };
                self.0.insert(
                    key.clone(),
                    Value {
                        body: value.clone(),
                        deadline,
                    },
                );
                b"+OK\r\n".to_vec()
            }
            [cmd, key] if cmd.eq_ignore_ascii_case(b"INCR") => {
                let mut value = self.snapshot(key).unwrap_or(Value {
                    body: Bytes::from_static(b"0"),
                    deadline: None,
                });
                let Some(n) = std::str::from_utf8(&value.body)
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                    .and_then(|i| i.checked_add(1))
                else {
                    return b"-ERR integer or overflow\r\n".to_vec();
                };
                value.body = n.to_string().into();
                self.0.insert(key.clone(), value);
                format!(":{n}\r\n").into_bytes()
            }
            [cmd, key] if cmd.eq_ignore_ascii_case(b"TTL") || cmd.eq_ignore_ascii_case(b"PTTL") => {
                let n = self.snapshot(key).map_or(-2, |v| {
                    v.deadline.map_or(-1, |end| {
                        let ms = end
                            .duration_since(Instant::now())
                            .unwrap_or_default()
                            .as_millis() as i128;
                        if cmd.eq_ignore_ascii_case(b"TTL") {
                            (ms + 500) / 1000
                        } else {
                            ms
                        }
                    })
                });
                format!(":{n}\r\n").into_bytes()
            }
            [cmd, key, n] if cmd.eq_ignore_ascii_case(b"EXPIRE") => {
                let Some(s) = std::str::from_utf8(n)
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                else {
                    return ERROR.to_vec();
                };
                let Some(end) = Instant::now().checked_add(Duration::from_secs(s.max(0) as u64))
                else {
                    return ERROR.to_vec();
                };
                let Some(mut value) = self.snapshot(key) else {
                    return b":0\r\n".to_vec();
                };
                value.deadline = Some(end);
                self.0.insert(key.clone(), value);
                b":1\r\n".to_vec()
            }
            [cmd, keys @ ..] if cmd.eq_ignore_ascii_case(b"EXISTS") && !keys.is_empty() => format!(
                ":{}\r\n",
                keys.iter().filter(|k| self.snapshot(k).is_some()).count()
            )
            .into_bytes(),
            [cmd, keys @ ..] if cmd.eq_ignore_ascii_case(b"DEL") && !keys.is_empty() => {
                let count = keys
                    .iter()
                    .filter(|k| self.0.remove(*k).is_some_and(|(_, v)| v.live()))
                    .count();
                format!(":{count}\r\n").into_bytes()
            }
            _ => ERROR.to_vec(),
        }
    }
}
