use bytes::Bytes;
use std::io::{self, ErrorKind::InvalidData};
use tokio::io::{AsyncRead, AsyncReadExt};

async fn length(input: &mut (impl AsyncRead + Unpin), prefix: u8) -> io::Result<usize> {
    if input.read_u8().await? != prefix {
        return Err(InvalidData.into());
    }
    let mut n = 0;
    for i in 0..=7 {
        match input.read_u8().await? {
            b'\r' if i > 0 && input.read_u8().await? == b'\n' => return Ok(n),
            digit @ b'0'..=b'9' => n = 10 * n + usize::from(digit - b'0'),
            _ => return Err(InvalidData.into()),
        }
    }
    Err(InvalidData.into())
}

/// One RESP2 array of bulk strings. Check the aggregate size before allocating.
pub async fn read(input: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<Bytes>> {
    let count = length(input, b'*').await?;
    if !(1..=64).contains(&count) {
        return Err(InvalidData.into());
    }
    let mut budget = 1024 * 1024;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        let n = length(input, b'$').await?;
        if n > budget {
            return Err(InvalidData.into());
        }
        budget -= n;
        let mut buf = vec![0; n];
        input.read_exact(&mut buf).await?;
        if input.read_u16().await? != 0x0d0a {
            return Err(InvalidData.into());
        }
        args.push(Bytes::from(buf));
    }
    Ok(args)
}
