use super::*;
use bytes::Bytes;
use tokio::io::AsyncReadExt;

#[test]
fn expiry_and_overwrite() {
    let db = store::Store::default();
    let run = |s: &str| {
        db.execute(
            &s.split_whitespace()
                .map(|p| Bytes::copy_from_slice(p.as_bytes()))
                .collect::<Vec<_>>(),
        )
    };
    assert_eq!(run("set k v PX 20000"), b"+OK\r\n");
    assert!(run("set k bad EX 0").starts_with(b"-ERR"));
    assert_eq!(run("get k"), b"$1\r\nv\r\n");
    run("expire k 0");
    assert_eq!(run("get k"), b"$-1\r\n");
    run("set k old EX 1");
    run("set k new");
    assert_eq!(run("TTL k"), b":-1\r\n");
    db.expire();
    assert_eq!(run("del k k absent"), b":1\r\n");
}

#[tokio::test]
async fn rejects_bad_frames() {
    for bad in [
        "*0\r\n",
        "*1\r\n$1048577\r\n",
        "*1\r\n$1\r\nabc",
        "*65\r\n",
        "*1\r\n$3\r\na",
    ] {
        assert!(protocol::read(&mut bad.as_bytes()).await.is_err());
    }
}

#[tokio::test]
async fn shared_tcp_and_pipeline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let db = Arc::new(Engine::default());
        for _ in 0..2 {
            tokio::spawn(client(listener.accept().await.unwrap().0, db.clone()));
        }
    });
    let mut a = TcpStream::connect(address).await.unwrap();
    let mut b = TcpStream::connect(address).await.unwrap();
    a.write_all(b"*3\r\n$3\r\nSE").await.unwrap();
    a.write_all(b"T\r\n$1\r\nk\r\n$3\r\n\0\r\n\r\n*1\r\n$4\r\nPING\r\n")
        .await
        .unwrap();
    let mut reply = [0; 12];
    a.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"+OK\r\n+PONG\r\n");
    b.write_all(b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n")
        .await
        .unwrap();
    b.read_exact(&mut reply[..9]).await.unwrap();
    assert_eq!(&reply[..9], b"$3\r\n\0\r\n\r\n");
}

fn args(s: &str) -> Vec<Bytes> {
    s.split_whitespace()
        .map(|v| Bytes::copy_from_slice(v.as_bytes()))
        .collect()
}

#[test]
fn transactions_and_abort() {
    let db = Engine::default();
    let mut s = Session::default();
    let run = |s: &mut Session, v| s.run(&db, args(v));
    run(&mut s, "MULTI");
    run(&mut s, "INCR x");
    assert_eq!(run(&mut Session::default(), "GET x"), b"$-1\r\n");
    run(&mut s, "INCR x");
    assert_eq!(run(&mut s, "EXEC"), b"*2\r\n:1\r\n:2\r\n");
    for end in ["DISCARD", "EXEC"] {
        run(&mut s, "MULTI");
        run(&mut s, "DEL x");
        if end == "EXEC" {
            run(&mut s, "BAD");
        }
        run(&mut s, end);
        assert_eq!(run(&mut s, "GET x"), b"$1\r\n2\r\n");
    }
}

#[test]
fn simultaneous_increments() {
    let db = Engine::default();
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for _ in 0..500 {
                    Session::default().run(&db, args("INCR count"));
                }
            });
        }
    });
    assert_eq!(
        Session::default().run(&db, args("GET count")),
        b"$4\r\n4000\r\n"
    );
}

#[test]
fn replay_and_torn_tail() {
    use std::{fs, io::Write};
    let path = std::env::temp_dir().join(format!("ripple-{}.aof", std::process::id()));
    let mut s = Session::default();
    {
        let db = Engine::open(&path).unwrap();
        for cmd in ["MULTI", "SET k 40", "INCR k", "SET t temp EX 60", "EXEC"] {
            s.run(&db, args(cmd));
        }
    }
    let len = fs::metadata(&path).unwrap().len();
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(&[1, 2, 3])
        .unwrap();
    let db = Engine::open(&path).unwrap();
    assert_eq!(s.run(&db, args("GET k")), b"$2\r\n41\r\n");
    assert_eq!(s.run(&db, args("EXISTS t")), b":1\r\n");
    assert_eq!(fs::metadata(&path).unwrap().len(), len);
    drop(db);
    let mut data = fs::read(&path).unwrap();
    data[8] ^= 1;
    fs::write(&path, data).unwrap();
    assert!(Engine::open(&path).is_err());
    fs::remove_file(path).unwrap();
}

#[test]
fn expired_records_do_not_resurrect() {
    let path = std::env::temp_dir().join(format!("expiry-{}.aof", std::process::id()));
    let mut s = Session::default();
    let db = Engine::open(&path).unwrap();
    assert_eq!(s.run(&db, args("SET temp short PX 1")), b"+OK\r\n");
    drop(db);
    std::thread::sleep(Duration::from_millis(5));
    let reopened = Engine::open(&path).unwrap();
    assert_eq!(s.run(&reopened, args("TTL temp")), b":-2\r\n");
    drop(reopened);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn overflow_and_runtime_errors() {
    let engine = Engine::default();
    let mut session = Session::default();
    for cmd in ["SET k 9223372036854775807", "MULTI", "INCR k", "GET k"] {
        session.run(&engine, args(cmd));
    }
    let reply = session.run(&engine, args("EXEC"));
    assert!(reply.starts_with(b"*2\r\n-ERR"));
    assert!(reply.ends_with(b"9223372036854775807\r\n"));
}
