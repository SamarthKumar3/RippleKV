mod engine;
mod journal;
use engine::{Engine, Session};
mod protocol;
mod store;
use std::{io, sync::Arc, time::Duration};

use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    time::{sleep, timeout},
};

async fn client(socket: TcpStream, db: Arc<Engine>) -> io::Result<()> {
    let mut session = Session::default();
    let mut stream = BufReader::new(socket);
    loop {
        let request = timeout(Duration::from_secs(60), protocol::read(&mut stream)).await?;
        let reply = match request {
            Ok(args) => {
                let engine = db.clone();
                let (next, result) = tokio::task::spawn_blocking(move || {
                    let result = session.run(&engine, args);
                    (session, result)
                })
                .await?;
                session = next;
                result
            }
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                stream.write_all(b"-ERR protocol error\r\n").await?;
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        timeout(Duration::from_secs(10), stream.write_all(&reply)).await??;
    }
}

#[tokio::main]
async fn main() -> io::Result<()> {
    tracing_subscriber::fmt::init();
    let addr = std::env::var("BIND").unwrap_or_else(|_| "127.0.0.1:6379".into());
    let listener = TcpListener::bind(&addr).await?;
    let db = Arc::new(match std::env::var_os("AOF_PATH") {
        Some(path) => Engine::open(std::path::Path::new(&path))?,
        None => Engine::default(),
    });
    let slots = Arc::new(Semaphore::new(128));
    let cleaner = db.clone();
    tokio::spawn(async move {
        loop {
            sleep(Duration::from_secs(1)).await;
            let c = cleaner.clone();
            tokio::task::spawn_blocking(move || c.expire())
                .await
                .unwrap();
        }
    });
    tracing::info!(%addr,"listening");
    loop {
        let permit = slots.clone().acquire_owned().await.unwrap();
        let (socket, _) = listener.accept().await?;
        let shared = db.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(e) = client(socket, shared).await {
                tracing::debug!(kind=?e.kind(),"client disconnected");
            }
        });
    }
}

#[cfg(test)]
mod tests;
