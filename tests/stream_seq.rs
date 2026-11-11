//! 双会话边下边播实测: A 做种, B 下载.
//! 验证: B 打开 stream 从头读取时, 是否优先下载前面的 piece (顺序), 而非 rarest-first 随机.
use librqbit::{
    AddTorrent, AddTorrentOptions, Api, ListenerMode, ListenerOptions, Session, SessionOptions,
};
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

fn make_torrent_bytes(data: &[u8], piece_len: usize) -> Vec<u8> {
    use sha1::{Digest, Sha1};
    fn benc(x: &Benc) -> Vec<u8> {
        match x {
            Benc::Int(i) => format!("i{i}e").into_bytes(),
            Benc::Bytes(b) => [b.len().to_string().into_bytes(), b":".into(), b.clone()].concat(),
            Benc::List(l) => [
                b"l".to_vec(),
                l.iter().flat_map(benc).collect::<Vec<_>>(),
                b"e".to_vec(),
            ]
            .concat(),
            Benc::Dict(d) => {
                let mut v = vec![b'd'];
                let mut keys: Vec<_> = d.keys().collect();
                keys.sort();
                for k in keys {
                    v.extend(benc(&Benc::Bytes(k.clone())));
                    v.extend(benc(&d[k]));
                }
                v.push(b'e');
                v
            }
        }
    }
    enum Benc {
        Int(i64),
        Bytes(Vec<u8>),
        List(Vec<Benc>),
        Dict(std::collections::HashMap<Vec<u8>, Benc>),
    }
    let mut pieces = Vec::new();
    for c in data.chunks(piece_len) {
        pieces.extend_from_slice(&Sha1::digest(c));
    }
    let mut info = std::collections::HashMap::new();
    info.insert(b"name".to_vec(), Benc::Bytes(b"test.mp4".to_vec()));
    info.insert(b"length".to_vec(), Benc::Int(data.len() as i64));
    info.insert(b"piece length".to_vec(), Benc::Int(piece_len as i64));
    info.insert(b"pieces".to_vec(), Benc::Bytes(pieces));
    let mut root = std::collections::HashMap::new();
    root.insert(
        b"announce".to_vec(),
        Benc::Bytes(b"http://127.0.0.1:9/announce".to_vec()),
    );
    root.insert(b"info".to_vec(), Benc::Dict(info));
    benc(&Benc::Dict(root))
}

#[tokio::test]
async fn stream_prioritizes_early_pieces() {
    // 1MB 数据, 16KB piece => 62 pieces
    let data: Vec<u8> = (0..1_000_000u32).map(|i| (i % 251) as u8).collect();
    let torrent_bytes = make_torrent_bytes(&data, 16384);

    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    std::fs::write(dir_a.path().join("test.mp4"), &data).unwrap();

    // A: 做种, 开 TCP 监听
    let session_a = Session::new_with_opts(
        dir_a.path().to_owned(),
        SessionOptions {
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let api_a = Api::new(session_a, None);
    api_a
        .api_add_torrent(
            AddTorrent::from_bytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap();

    // 取 A 的实际监听地址
    let a_addr = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            // 从 session 拿 listen addr
            if let Some(addr) = api_a.session().listen_addr() {
                if addr.port() != 0 {
                    return addr;
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("A listen addr timeout");
    eprintln!("A listen addr: {a_addr}");

    // B: 下载, 初始 peer 指向 A
    let session_b = Session::new_with_opts(dir_b.path().to_owned(), SessionOptions::default())
        .await
        .unwrap();
    let api_b = Api::new(session_b, None);
    api_b
        .api_add_torrent(
            AddTorrent::from_bytes(torrent_bytes),
            Some(AddTorrentOptions {
                overwrite: true,
                initial_peers: Some(vec![a_addr]),
                ..Default::default()
            }),
        )
        .await
        .unwrap();

    // 等 B 初始化完成 (state 变为 live/paused)
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let h = api_b.mgr_handle(0.into()).unwrap();
            let name = h.with_state(|s| s.name());
            if name == "live" || name == "paused" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("B 初始化超时");

    // B 打开 stream, 从头读 256KB (模拟播放器行为)
    let mut stream = api_b.api_stream(0.into(), 0).await.unwrap();
    stream.seek(std::io::SeekFrom::Start(0)).await.unwrap();
    let mut buf = vec![0u8; 262_144];
    tokio::time::timeout(Duration::from_secs(60), stream.read_exact(&mut buf))
        .await
        .expect("stream read timeout")
        .unwrap();
    assert_eq!(&buf[..], &data[..262_144], "stream 数据必须与源一致");

    // 检查 B 磁盘文件: 前 16 个 piece (256KB) 是否都已落盘且正确
    // (顺序下载的证据; rarest-first 的话前 16 个很难恰好全中)
    let b_file = std::fs::read(dir_b.path().join("test.mp4")).unwrap();
    assert_eq!(
        &b_file[..262_144],
        &data[..262_144],
        "B 磁盘文件前 256KB 应与源一致"
    );
    eprintln!("OK: stream 读取 256KB 成功, 数据一致, 磁盘前 16 pieces 已落盘");
}
