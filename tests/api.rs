//! 集成测试: 起真实服务进程, 验证 HTTP API / 直链下载 / 代理 / 种子端到端.
//!
//! 种子测试完全走本地回环: 本地 seeder 会话 + initial_peers 直连,
//! 不依赖外网 DHT / tracker.

use std::{
    net::SocketAddr,
    path::PathBuf,
    process::{Child, Stdio},
    time::Duration,
};

use axum::{
    Router,
    body::Body,
    http::{HeaderMap, HeaderValue, header},
    response::IntoResponse,
    routing::get,
};

fn bin_path() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_seedstream"))
}

fn tmp_dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("seedstream-test-{}-{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// 确定性伪随机字节 (避免引入 rand 依赖)
fn pseudo_random(n: usize, seed: u64) -> Vec<u8> {
    let mut x = seed;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x & 0xff) as u8
        })
        .collect()
}

struct TestServer {
    child: Child,
    base: String,
    client: reqwest::Client,
}

impl TestServer {
    async fn spawn(port: u16, data_dir: &std::path::Path) -> Self {
        Self::spawn_with_env(port, data_dir, &[]).await
    }

    async fn spawn_with_env(port: u16, data_dir: &std::path::Path, envs: &[(&str, &str)]) -> Self {
        let mut child = std::process::Command::new(bin_path())
            .args([
                "--bind",
                &format!("127.0.0.1:{port}"),
                "--data-dir",
                data_dir.to_str().unwrap(),
            ])
            .envs(envs.iter().copied())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("启动 seedstream 失败");
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap();
        let base = format!("http://127.0.0.1:{port}");
        // 等待就绪 (健康检查接口免鉴权)
        for _ in 0..100 {
            if let Ok(r) = client.get(format!("{base}/health")).send().await
                && r.status().is_success()
            {
                return Self {
                    child,
                    base,
                    client,
                };
            }
            if child.try_wait().unwrap().is_some() {
                panic!("seedstream 进程异常退出");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let _ = child.kill();
        panic!("seedstream 启动超时");
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
    }
}

/// 起一个本地静态文件服务 (直链源 / .torrent 源), 支持 Range 206
async fn spawn_file_server(
    port: u16,
    files: Vec<(String, Vec<u8>)>,
) -> tokio::task::JoinHandle<()> {
    use std::sync::Arc;
    let map: Arc<std::collections::HashMap<String, Vec<u8>>> =
        Arc::new(files.into_iter().collect());
    let app = Router::new().route(
        "/{*path}",
        get(
            move |axum::extract::Path(p): axum::extract::Path<String>, headers: HeaderMap| {
                let map = map.clone();
                async move {
                    match map.get(&p) {
                        Some(data) => {
                            let total = data.len() as u64;
                            let mut out = HeaderMap::new();
                            out.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
                            out.insert(
                                header::CONTENT_TYPE,
                                HeaderValue::from_static("application/octet-stream"),
                            );
                            // 解析 Range: bytes=a-b / bytes=a-
                            let range = headers
                                .get(header::RANGE)
                                .and_then(|v| v.to_str().ok())
                                .and_then(|v| v.strip_prefix("bytes="))
                                .and_then(|v| v.split_once('-'))
                                .and_then(|(s, e)| {
                                    let start = s.parse::<u64>().ok()?;
                                    let end = if e.is_empty() {
                                        total
                                    } else {
                                        e.parse::<u64>().ok()?.saturating_add(1).min(total)
                                    };
                                    (start < end && start < total).then_some((start, end))
                                });
                            match range {
                                Some((start, end)) => {
                                    out.insert(
                                        header::CONTENT_LENGTH,
                                        HeaderValue::from_str(&(end - start).to_string()).unwrap(),
                                    );
                                    out.insert(
                                        header::CONTENT_RANGE,
                                        HeaderValue::from_str(&format!(
                                            "bytes {start}-{}/{total}",
                                            end - 1
                                        ))
                                        .unwrap(),
                                    );
                                    (
                                        axum::http::StatusCode::PARTIAL_CONTENT,
                                        out,
                                        Body::from(data[start as usize..end as usize].to_vec()),
                                    )
                                        .into_response()
                                }
                                None => {
                                    out.insert(
                                        header::CONTENT_LENGTH,
                                        HeaderValue::from_str(&total.to_string()).unwrap(),
                                    );
                                    (axum::http::StatusCode::OK, out, Body::from(data.clone()))
                                        .into_response()
                                }
                            }
                        }
                        None => (axum::http::StatusCode::NOT_FOUND, "nf").into_response(),
                    }
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    })
}

#[tokio::test]
async fn index_and_bad_input() {
    let data = tmp_dir("basic");
    let s = TestServer::spawn(18081, &data).await;

    let html = s.client.get(format!("{}/", s.base)).send().await.unwrap();
    assert_eq!(html.status(), 200);
    assert!(html.text().await.unwrap().contains("SeedStream"));

    // 空链接 -> 400
    let r = s
        .client
        .post(format!("{}/api/torrents", s.base))
        .json(&serde_json::json!({"url": ""}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);

    // 非法直链 -> 4xx
    let r = s
        .client
        .post(format!("{}/api/downloads", s.base))
        .json(&serde_json::json!({"url": "ftp://x/y"}))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_client_error());

    // 空的下载列表
    let list: serde_json::Value = s
        .client
        .get(format!("{}/api/downloads", s.base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list.as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn http_download_proxy_and_files() {
    let data = tmp_dir("http");
    // 本地测试源是 127.0.0.1, 需显式放行内网 (生产环境默认拦截防 SSRF)
    let s =
        TestServer::spawn_with_env(18083, &data, &[("SEEDSTREAM_ALLOW_PRIVATE_IPS", "true")]).await;

    let payload = pseudo_random(2 * 1024 * 1024, 0x1234);
    spawn_file_server(18084, vec![("file.bin".into(), payload.clone())]).await;
    let url = "http://127.0.0.1:18084/file.bin".to_string();

    // 离线下载
    let task: serde_json::Value = s
        .client
        .post(format!("{}/api/downloads", s.base))
        .json(&serde_json::json!({"url": url, "filename": "t.bin"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = task["id"].as_str().unwrap().to_string();
    assert_eq!(task["filename"], "t.bin");

    // 等待完成
    let mut done = false;
    for _ in 0..200 {
        let list: serde_json::Value = s
            .client
            .get(format!("{}/api/downloads", s.base))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let t = &list.as_array().unwrap()[0];
        if t["state"] == "done" {
            done = true;
            assert_eq!(t["downloaded"], payload.len() as u64);
            break;
        }
        assert_ne!(t["state"], "error", "下载出错: {}", t["error"]);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(done, "离线下载未在时限内完成");

    // /files 全量
    let got = s
        .client
        .get(format!("{}/files/{id}", s.base))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(got.as_ref(), payload.as_slice());

    // /files Range
    let r = s
        .client
        .get(format!("{}/files/{id}", s.base))
        .header("Range", "bytes=100-199")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 206);
    assert_eq!(
        r.headers()["Content-Range"],
        format!("bytes 100-199/{}", payload.len())
    );
    assert_eq!(r.bytes().await.unwrap().as_ref(), &payload[100..200]);

    // /proxy 透传 (本地 URL 无特殊字符, 直接拼接)
    let got = s
        .client
        .get(format!("{}/proxy?url={url}", s.base))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(got.as_ref(), payload.as_slice());

    // 删除任务 (连文件一起删)
    let r = s
        .client
        .delete(format!("{}/api/downloads/{id}?delete_files=true", s.base))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    assert!(
        !data.join("downloads").join("t.bin").exists(),
        "文件应被删除"
    );
}

#[tokio::test]
async fn http_multithread_download_and_play_while_downloading() {
    let data = tmp_dir("mt");
    let s =
        TestServer::spawn_with_env(18087, &data, &[("SEEDSTREAM_ALLOW_PRIVATE_IPS", "true")]).await;

    // 24MB -> 3 线程分段下载
    let payload = pseudo_random(24 * 1024 * 1024, 0x5eed);
    spawn_file_server(18088, vec![("big.bin".into(), payload.clone())]).await;
    let url = "http://127.0.0.1:18088/big.bin".to_string();

    let task: serde_json::Value = s
        .client
        .post(format!("{}/api/downloads", s.base))
        .json(&serde_json::json!({"url": url, "filename": "big.bin"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = task["id"].as_str().unwrap().to_string();

    // 边下边播: 下载刚开始就请求尾部区间, 应等待数据而不是立刻 416
    let tail_start = payload.len() as u64 - 100;
    let mut played_while_downloading = false;
    for _ in 0..150 {
        let r = s
            .client
            .get(format!("{}/files/{id}", s.base))
            .header("Range", format!("bytes={tail_start}-"))
            .send()
            .await
            .unwrap();
        if r.status() == 206 {
            assert_eq!(
                r.bytes().await.unwrap().as_ref(),
                &payload[tail_start as usize..]
            );
            played_while_downloading = true;
            break;
        }
        // 416 说明分段还没注册/尾部还没下到, 继续等 (本地 24MB 秒级完成)
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        played_while_downloading,
        "边下边播等待失败: 尾部区间始终未返回 206"
    );

    // 等待完成, 校验线程数与字节一致
    let mut done = false;
    let mut threads = 0;
    for _ in 0..300 {
        let list: serde_json::Value = s
            .client
            .get(format!("{}/api/downloads", s.base))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let t = &list.as_array().unwrap()[0];
        threads = t["threads"].as_u64().unwrap_or(0);
        if t["state"] == "done" {
            done = true;
            assert_eq!(t["downloaded"], payload.len() as u64);
            break;
        }
        assert_ne!(t["state"], "error", "下载出错: {}", t["error"]);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(done, "多线程下载未在时限内完成");
    assert_eq!(threads, 3, "24MB 应触发 3 线程分段");

    let got = s
        .client
        .get(format!("{}/files/{id}", s.base))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(got.len(), payload.len(), "长度不一致");
    if let Some(off) = got.iter().zip(payload.iter()).position(|(a, b)| a != b) {
        panic!(
            "多线程下载字节不一致: 首个分叉偏移 {off} (段大小 {}, 段边界 {}/{})",
            8 * 1024 * 1024,
            8 * 1024 * 1024,
            16 * 1024 * 1024,
        );
    }

    // sidecar 应已清理
    assert!(
        !data
            .join("downloads")
            .join(format!("{id}.seg.json"))
            .exists(),
        "sidecar 应在完成后删除"
    );
}

#[tokio::test]
async fn torrent_end_to_end_local() {
    use librqbit::{
        AddTorrent, AddTorrentOptions, CreateTorrentOptions, Session, SessionOptions,
        create_torrent, spawn_utils::BlockingSpawner,
    };

    // 1. 准备种子源文件 (3MB)
    let seed_box = tmp_dir("seeder");
    let src_file = seed_box.join("movie.mp4");
    let payload = pseudo_random(3 * 1024 * 1024, 0xabcd);
    std::fs::write(&src_file, &payload).unwrap();

    // 2. 建种子
    let spawner = BlockingSpawner::new(4);
    let created = create_torrent(&src_file, CreateTorrentOptions::default(), &spawner)
        .await
        .expect("建种子失败");
    let torrent_bytes = created.as_bytes().expect("序列化种子失败");
    // 把文件放到 seeder 会话期望的位置
    let want = created.output_folder.join("movie.mp4");
    if want != src_file {
        std::fs::create_dir_all(&created.output_folder).unwrap();
        std::fs::copy(&src_file, &want).unwrap();
    }

    // 3. 起 seeder 会话 (无 DHT, 只监听本地 TCP)
    let seeder = Session::new_with_opts(
        created.output_folder.clone(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            listen: Some(librqbit::ListenerOptions {
                listen_addr: "127.0.0.1:0".parse().unwrap(),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .expect("seeder 会话失败");
    seeder
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .expect("seeder 添加种子失败");
    let seeder_addr: SocketAddr = seeder.listen_addr().expect("seeder 无监听地址");
    assert!(seeder_addr.port() != 0);

    // 4. 用本地 HTTP 提供 .torrent (AddTorrent::from_url 走 http)
    spawn_file_server(18086, vec![("t.torrent".into(), torrent_bytes.to_vec())]).await;

    // 5. 起被测服务, 通过 url + initial_peers 添加
    let data = tmp_dir("leecher");
    let s = TestServer::spawn(18085, &data).await;
    let resp: serde_json::Value = s
        .client
        .post(format!("{}/api/torrents", s.base))
        .json(&serde_json::json!({
            "url": "http://127.0.0.1:18086/t.torrent",
            "peers": [seeder_addr.to_string()],
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let info_hash = resp["details"]["info_hash"].as_str().unwrap().to_string();

    // 6. 等待下载完成
    let mut finished = false;
    for _ in 0..600 {
        let list: serde_json::Value = s
            .client
            .get(format!("{}/api/torrents", s.base))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let torrents = list["torrents"].as_array().unwrap();
        assert_eq!(torrents.len(), 1);
        let st = &torrents[0]["stats"];
        if st["finished"] == true {
            finished = true;
            break;
        }
        assert_ne!(st["state"], "error", "种子出错: {:?}", st["error"]);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(finished, "种子未在时限内下载完成");

    // 7. /stream 全量 + Range 播放, 字节比对
    let got = s
        .client
        .get(format!("{}/stream/{info_hash}/0", s.base))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(got.as_ref(), payload.as_slice(), "全量播放字节不一致");

    let r = s
        .client
        .get(format!("{}/stream/{info_hash}/0", s.base))
        .header("Range", "bytes=0-1023")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 206);
    assert_eq!(r.bytes().await.unwrap().as_ref(), &payload[0..1024]);

    // 8. 暂停 / 继续 / 删除
    let r = s
        .client
        .post(format!("{}/api/torrents/{info_hash}/pause", s.base))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    let r = s
        .client
        .post(format!("{}/api/torrents/{info_hash}/resume", s.base))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    let r = s
        .client
        .delete(format!(
            "{}/api/torrents/{info_hash}?delete_files=true",
            s.base
        ))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
}

/// 鉴权: 未登录 401, 错误令牌 401, 正确登录后放行; /health 免鉴权
#[tokio::test]
async fn auth_token_flow() {
    let dir = tmp_dir("auth");
    let srv = TestServer::spawn_with_env(18331, &dir, &[("SEEDSTREAM_TOKEN", "s3cr3t")]).await;

    // 健康检查免鉴权
    let r = srv
        .client
        .get(format!("{}/health", srv.base))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    assert_eq!(r.json::<serde_json::Value>().await.unwrap()["status"], "ok");

    // 未登录: API 401
    let r = srv
        .client
        .get(format!("{}/api/torrents", srv.base))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    // 错误令牌登录 401
    let r = srv
        .client
        .post(format!("{}/api/login", srv.base))
        .json(&serde_json::json!({"token": "wrong"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    // 正确登录: 200 + Set-Cookie, 之后携带 cookie 可访问
    let r = srv
        .client
        .post(format!("{}/api/login", srv.base))
        .json(&serde_json::json!({"token": "s3cr3t"}))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    let cookie = r
        .headers()
        .get("set-cookie")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(cookie.starts_with("sstoken=s3cr3t"));

    let r = srv
        .client
        .get(format!("{}/api/torrents", srv.base))
        .header("cookie", cookie.split(';').next().unwrap())
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());

    // Bearer 头同样放行
    let r = srv
        .client
        .get(format!("{}/api/torrents", srv.base))
        .bearer_auth("s3cr3t")
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
}

/// SSRF 防护: 直链指向内网地址默认被拒绝
#[tokio::test]
async fn ssrf_blocked_by_default() {
    let dir = tmp_dir("ssrf");
    let srv = TestServer::spawn(18332, &dir).await;

    for url in [
        "http://127.0.0.1:9999/x.mp4",
        "http://169.254.169.254/latest/meta-data/",
        "http://10.0.0.5/x.mp4",
    ] {
        let r = srv
            .client
            .post(format!("{}/api/downloads", srv.base))
            .json(&serde_json::json!({"url": url}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 400, "应拒绝 {url}");
    }
}
