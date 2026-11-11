//! seedstream — 自建种子云播服务器 (B/S 架构)
//!
//! - 后端: Rust + axum, BT 引擎使用 `librqbit` (rqbit 同款核心)
//! - 前端: 单文件 HTML(编译时内嵌), 深色影院风 UI
//! - 流程: 浏览器粘贴磁链/上传种子 -> 服务器下载 -> 手机/电脑浏览器直接点播

use std::{
    collections::{HashMap, HashSet},
    io::SeekFrom,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::Context;
use axum::{
    Json, Router,
    body::Body,
    extract::{Multipart, Path, Query, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{delete, get, post},
};
use bytes::Bytes;
use clap::Parser;
use librqbit::{
    AddTorrent, AddTorrentOptions, Api, DhtSessionConfig, ListenerMode, ListenerOptions, Session,
    SessionOptions, SessionPersistenceConfig,
    api::{
        ApiAddTorrentResponse, ApiTorrentListOpts, TorrentDetailsResponseFile, TorrentIdOrHash,
        TorrentListResponse,
    },
    limits::LimitsConfig,
};
use librqbit_core::torrent_metainfo::FileDetailsAttrs;
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncSeekExt, AsyncWriteExt},
    sync::{Notify, RwLock},
};
use tokio_util::{io::ReaderStream, sync::CancellationToken};
use tracing::{info, warn};

const FRONTEND_HTML: &str = include_str!("../frontend/index.html");

/// IP 国家归属离线库: DB-IP 免费版 country lite (2026-10, CC BY 4.0, https://db-ip.com)
/// 内嵌进二进制, 查 peer 国籍不走外网; 库缺失/查不到时前端显示 🌐 未知
static GEOIP_DB: &[u8] = include_bytes!("../assets/dbip-country-lite.mmdb");

/// 种子文件列表缓存项 (librqbit 的 TorrentDetailsResponseFile 没实现 Clone, 存自己需要的字段)
#[derive(Clone)]
struct CachedTorrentFile {
    name: String,
    length: u64,
}

#[derive(Parser, Debug)]
#[command(
    name = "seedstream",
    version,
    about = "种子云播服务器: 粘贴磁链, 在浏览器里直接看"
)]
struct Args {
    /// 网页服务监听地址
    #[arg(long, env = "SEEDSTREAM_BIND", default_value = "0.0.0.0:8080")]
    bind: SocketAddr,
    /// 种子数据存放目录 (下载文件 + 会话持久化)
    #[arg(long, env = "SEEDSTREAM_DATA_DIR", default_value = "./data")]
    data_dir: PathBuf,
    /// 访问令牌 (设置后访问网页/API 需要先登录; 留空则不鉴权, 仅建议本机/内网使用)
    #[arg(long, env = "SEEDSTREAM_TOKEN")]
    token: Option<String>,
    /// 允许直链指向内网 IP (默认禁止以防 SSRF; 需要从内网 NAS 拉直链时开启)
    #[arg(long, env = "SEEDSTREAM_ALLOW_PRIVATE_IPS", default_value_t = false)]
    allow_private_ips: bool,
    /// BT 入站监听端口 (TCP+uTP+DHT 同用此端口): 设了别人才连得进来, 公网/常驻部署强烈建议设固定值并在防火墙放行 TCP+UDP; 0 = 不监听 (只出站连人, 多数 peer 位于 NAT 后连不上, 速度会明显受限)
    #[arg(long, env = "SEEDSTREAM_BT_PORT", default_value_t = 0)]
    bt_port: u16,
    /// BT 做种上传总限速 (KiB/s, 全局所有种子合计): 默认 128 KiB/s 防止做种占满上行带宽; 0 = 不限速
    #[arg(long, env = "SEEDSTREAM_UPLOAD_LIMIT_KIB", default_value_t = 128)]
    upload_limit_kib: u32,
}

#[derive(Clone)]
struct AppState {
    api: Arc<Api>,
    http: reqwest::Client,
    data_dir: PathBuf,
    downloads: Arc<RwLock<HashMap<String, DlTask>>>,
    allow_private_ips: bool,
    /// 访问令牌 (None = 不鉴权)
    token: Option<String>,
    /// CPU 使用率 x10 (后台每 2 秒采样 /proc/stat)
    cpu_percent_x10: Arc<AtomicU32>,
    /// 任务创建锁: 检查磁盘 + 建任务必须原子化, 防并发超卖
    creation_lock: Arc<tokio::sync::Mutex<()>>,
    /// 种子文件列表缓存: 文件列表不变, 取一次缓存住, 避免每次刷新逐个调详情接口(慢且可能超时导致前端空白)
    file_cache: Arc<RwLock<HashMap<usize, Vec<CachedTorrentFile>>>>,
    /// IP 国家库 (离线 MMDB); 加载失败为 None, peer 国籍显示未知
    geoip: Option<Arc<maxminddb::Reader<&'static [u8]>>>,
    /// peer IP → 国家代码缓存 (None = 查过但未知), 避免同一 IP 反复查库
    geo_cache: Arc<RwLock<HashMap<IpAddr, Option<String>>>>,
    /// IP 城市库 (DB-IP 免费版 city lite): 运行时文件 <data_dir>/geo/dbip-city-lite.mmdb,
    /// 不内嵌避免二进制暴涨; 文件缺失/损坏时为 None, peer 省市留空、国家库照常工作
    geoip_city: Option<Arc<maxminddb::Reader<Vec<u8>>>>,
    /// peer IP → 省市缓存 (空串 = 查过但未知), 避免同一 IP 反复查库
    region_cache: Arc<RwLock<HashMap<IpAddr, String>>>,
    /// peer 实时速度采样: (种子 id, peer 地址) → (上次采样时刻, 上次 down/up 累计字节);
    /// peers 接口每次调用与上次采样做差算 B/s, 顺手清掉已消失的 peer 防无限增长
    peer_speed: Arc<std::sync::Mutex<HashMap<(String, SocketAddr), (Instant, u64, u64)>>>,
    /// HLS 转封装作业表: key = "{id}-{file_id}"; 同一时刻只保留最近一个标题的作业
    hls_jobs: Arc<std::sync::Mutex<HashMap<String, HlsJob>>>,
    /// HLS 作业启动串行锁: 防同一标题被并发请求重复拉起 ffmpeg
    hls_start_lock: Arc<tokio::sync::Mutex<()>>,
}

/// HLS 转封装作业: 一个 ffmpeg 进程 + 它的分片输出目录
struct HlsJob {
    /// 分片目录 (data_dir/.hls/<key>/)
    dir: PathBuf,
    /// ffmpeg 子进程; None = 已退出 (转完或失败)
    child: Option<tokio::process::Child>,
    /// 最近一次分片/列表请求时刻 (闲置回收与"新观众重拉"判定)
    last_access: Instant,
    /// ffmpeg 异常退出过: 残缺分片不复用, 下次请求重拉
    failed: bool,
}

const TOKEN_COOKIE: &str = "sstoken";

fn authed(token: Option<&str>, req: &Request) -> bool {
    let Some(token) = token else {
        return true;
    };
    if let Some(h) = req.headers().get(header::AUTHORIZATION)
        && let Ok(v) = h.to_str()
        && v == format!("Bearer {token}")
    {
        return true;
    }
    if let Some(c) = req.headers().get(header::COOKIE)
        && let Ok(c) = c.to_str()
        && c.split(';')
            .any(|kv| kv.trim() == format!("{TOKEN_COOKIE}={token}"))
    {
        return true;
    }
    // 直链播放/文件允许 ?token= 方便分享给播放器
    if let Some(q) = req.uri().query()
        && q.split('&').any(|kv| kv == format!("token={token}"))
    {
        return true;
    }
    false
}

async fn auth_middleware(State(state): State<AppState>, req: Request, next: Next) -> Response {
    if state.token.is_none() {
        return next.run(req).await;
    }
    let path = req.uri().path().to_string();
    // 登录接口 / 健康检查 / PWA 资源免鉴权
    if matches!(
        path.as_str(),
        "/api/login" | "/health" | "/manifest.json" | "/icon.svg"
    ) {
        return next.run(req).await;
    }
    if authed(state.token.as_deref(), &req) {
        return next.run(req).await;
    }
    if path.starts_with("/api/")
        || path.starts_with("/stream/")
        || path.starts_with("/hls/")
        || path.starts_with("/files/")
        || path.starts_with("/proxy")
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({"error": "unauthorized"})),
        )
            .into_response();
    }
    // 网页: 前端检测到 401 会弹出登录框
    (
        [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
        Html(FRONTEND_HTML),
    )
        .into_response()
}

#[derive(Deserialize)]
struct LoginReq {
    token: String,
}

async fn api_login(
    State(state): State<AppState>,
    Json(req): Json<LoginReq>,
) -> Result<Response, AppErr> {
    match state.token.as_deref() {
        None => Ok(Json(serde_json::json!({"ok": true})).into_response()),
        Some(t) if t == req.token.trim() => {
            let cookie =
                format!("{TOKEN_COOKIE}={t}; Path=/; Max-Age=31536000; SameSite=Lax; HttpOnly");
            let mut resp = Json(serde_json::json!({"ok": true})).into_response();
            resp.headers_mut()
                .insert(header::SET_COOKIE, HeaderValue::from_str(&cookie).unwrap());
            Ok(resp)
        }
        _ => Err(AppErr::status(StatusCode::UNAUTHORIZED, "令牌错误")),
    }
}

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok"}))
}

const MANIFEST_JSON: &str = r##"{
  "name": "SeedStream 云播",
  "short_name": "SeedStream",
  "start_url": "/",
  "display": "standalone",
  "background_color": "#0a0a14",
  "theme_color": "#6c7bff",
  "icons": [{ "src": "/icon.svg", "sizes": "any", "type": "image/svg+xml" }]
}"##;

const ICON_SVG: &str = r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512"><defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#6c7bff"/><stop offset="1" stop-color="#9d6bff"/></linearGradient></defs><rect width="512" height="512" rx="112" fill="url(#g)"/><path d="M205 145v222l190-111z" fill="#fff"/></svg>"##;

async fn manifest() -> ([(header::HeaderName, &'static str); 1], &'static str) {
    (
        [(header::CONTENT_TYPE, "application/manifest+json")],
        MANIFEST_JSON,
    )
}

async fn icon() -> ([(header::HeaderName, &'static str); 1], &'static str) {
    ([(header::CONTENT_TYPE, "image/svg+xml")], ICON_SVG)
}

/// 直链离线下载任务
#[derive(Clone)]
struct DlTask {
    info: Arc<RwLock<DlTaskInfo>>,
    cancel: CancellationToken,
    /// 多线程分段下载进度 (单线程模式为 None); 播放等待用
    seg: Option<Arc<SegProgress>>,
}

/// 多线程分段下载的共享进度: 每段从段首顺序下载, done[i] 为第 i 段已落盘字节数
struct SegProgress {
    total: u64,
    seg_size: u64,
    n: usize,
    done: Vec<AtomicU64>,
    notify: Notify,
    /// 下载结束 (成功或彻底失败), 唤醒播放等待者直接返回
    finished: AtomicBool,
}

impl SegProgress {
    fn new(total: u64, n: usize) -> Arc<Self> {
        let seg_size = total.div_ceil(n as u64);
        Arc::new(Self {
            total,
            seg_size,
            n,
            done: (0..n).map(|_| AtomicU64::new(0)).collect(),
            notify: Notify::new(),
            finished: AtomicBool::new(false),
        })
    }

    fn from_done(total: u64, n: usize, done: Vec<u64>) -> Option<Arc<Self>> {
        if done.len() != n || n == 0 {
            return None;
        }
        let s = Self::new(total, n);
        for (i, d) in done.iter().enumerate() {
            let (_, se) = s.seg_range(i);
            let ss = i as u64 * s.seg_size;
            s.done[i].store((*d).min(se.saturating_sub(ss)), Ordering::Relaxed);
        }
        Some(s)
    }

    /// 第 i 段的字节区间 [start, end)
    fn seg_range(&self, i: usize) -> (u64, u64) {
        let s = i as u64 * self.seg_size;
        (s, (s + self.seg_size).min(self.total))
    }

    fn downloaded(&self) -> u64 {
        self.done.iter().map(|d| d.load(Ordering::Relaxed)).sum()
    }

    /// 请求区间 [start, end) 是否已全部落盘
    fn range_ready(&self, start: u64, end: u64) -> bool {
        if start >= end || end > self.total {
            return false;
        }
        let mut cur = start;
        while cur < end {
            let i = (cur / self.seg_size) as usize;
            if i >= self.n {
                return false;
            }
            let (ss, se) = self.seg_range(i);
            let avail_end = (ss + self.done[i].load(Ordering::Relaxed)).min(se);
            if cur >= avail_end {
                return false;
            }
            cur = avail_end;
        }
        true
    }

    /// 从文件头开始连续可用的字节数 (第 0 段从 0 顺序下载)
    fn contiguous_prefix(&self) -> u64 {
        self.done[0]
            .load(Ordering::Relaxed)
            .min(self.seg_size)
            .min(self.total)
    }
}

/// 分段 sidecar: 持久化多线程下载进度, 供重启后断点续传
#[derive(Serialize, Deserialize)]
struct SegSidecar {
    url: String,
    filename: String,
    total: u64,
    n: usize,
    done: Vec<u64>,
}

#[derive(Clone, Serialize)]
struct DlTaskInfo {
    id: String,
    url: String,
    filename: String,
    total: Option<u64>,
    downloaded: u64,
    /// downloading | done | error
    state: String,
    error: Option<String>,
    /// 边下边播的播放地址 (相对路径)
    play_url: String,
    /// 下载线程数 (多线程分段时显示)
    threads: Option<usize>,
    /// 成品在磁盘上的实际路径 (完成后才有, 用于删除)
    #[serde(skip, default)]
    disk_file: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "seedstream=info,librqbit=warn".into()),
        )
        .init();

    let args = Args::parse();
    std::fs::create_dir_all(&args.data_dir)
        .with_context(|| format!("创建数据目录失败: {}", args.data_dir.display()))?;
    // HLS 分片缓存是易失的: 启动先清上次残留, 播放时按需重拉作业
    let _ = std::fs::remove_dir_all(args.data_dir.join(".hls"));

    info!("数据目录: {}", args.data_dir.display());

    // 上传总限速: KiB/s → B/s (×1024); 0 表示不限速 (NonZeroU32 为 None)。
    // 默认 128 KiB/s, 防做种把上行带宽占满影响网页/HLS 播放。
    let upload_limit_bps = std::num::NonZeroU32::new(args.upload_limit_kib.saturating_mul(1024));
    match upload_limit_bps {
        Some(bps) => info!(
            "BT 上传总限速: {} KiB/s ({} B/s)",
            args.upload_limit_kib,
            bps.get()
        ),
        None => info!("BT 上传总限速: 不限速"),
    }

    // 会话持久化: 重启后自动恢复未完成的种子
    // bt-port > 0 时开启入站监听 (TCP+uTP) 并让 DHT 用同一端口: 只有能被连进来,
    // 才能从 NAT 后的 peer 手里拿到数据; 不开监听时全网可连的 peer 极少, 速度会被压死
    let session = Session::new_with_opts(
        args.data_dir.clone(),
        SessionOptions {
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(args.data_dir.clone()),
            }),
            fastresume: true,
            listen: (args.bt_port > 0).then(|| ListenerOptions {
                mode: ListenerMode::TcpAndUtp,
                listen_addr: (std::net::Ipv6Addr::UNSPECIFIED, args.bt_port).into(),
                announce_port: Some(args.bt_port),
                ..Default::default()
            }),
            dht: Some(DhtSessionConfig {
                port: (args.bt_port > 0).then_some(args.bt_port),
                ..Default::default()
            }),
            // 无 tracker 的磁链 (只有 infohash) 也能从公共 tracker 找人, 不只靠 DHT
            trackers: [
                "udp://tracker.opentrackr.org:1337/announce",
                "udp://open.stealth.si:80/announce",
                "udp://tracker.torrent.eu.org:451/announce",
                "udp://exodus.desync.com:6969/announce",
                "udp://open.demonii.com:1337/announce",
            ]
            .iter()
            .filter_map(|s| url::Url::parse(s).ok())
            .collect(),
            // 上传总限速 (全局, 所有种子合计); 下载不限速
            ratelimits: LimitsConfig {
                upload_bps: upload_limit_bps,
                download_bps: None,
            },
            ..Default::default()
        },
    )
    .await
    .context("创建 BT 会话失败")?;
    let api = Arc::new(Api::new(session, None));
    let http = reqwest::Client::builder()
        .user_agent("seedstream/0.1")
        // 注意: 不能用总超时 (大文件下载必然超过), 只限制建连; 传输停滞由各下载循环检测
        .connect_timeout(Duration::from_secs(15))
        .build()
        .context("创建 HTTP 客户端失败")?;
    let geoip = match maxminddb::Reader::from_source(GEOIP_DB) {
        Ok(r) => {
            info!("IP 国家库已加载 (DB-IP 免费版), peer 列表可显示国旗");
            Some(Arc::new(r))
        }
        Err(e) => {
            warn!("IP 国家库加载失败, peer 国籍将显示未知: {e}");
            None
        }
    };
    // 城市库走运行时文件 (120MB 级, 不内嵌): 放 <data_dir>/geo/, 缺了就降级只显国旗, 不拦启动
    let geo_city_path = args.data_dir.join("geo/dbip-city-lite.mmdb");
    let geoip_city = match maxminddb::Reader::open_readfile(&geo_city_path) {
        Ok(r) => {
            info!("IP 城市库已加载 (DB-IP 免费版 city lite), peer 列表可显示省市");
            Some(Arc::new(r))
        }
        Err(e) => {
            info!(
                "IP 城市库未加载 ({}), peer 省市将留空: {e}",
                geo_city_path.display()
            );
            None
        }
    };
    let state = AppState {
        api,
        http,
        data_dir: args.data_dir.clone(),
        downloads: Arc::new(RwLock::new(HashMap::new())),
        allow_private_ips: args.allow_private_ips,
        cpu_percent_x10: Arc::new(AtomicU32::new(0)),
        creation_lock: Arc::new(tokio::sync::Mutex::new(())),
        file_cache: Arc::new(RwLock::new(HashMap::new())),
        geoip,
        geo_cache: Arc::new(RwLock::new(HashMap::new())),
        geoip_city,
        region_cache: Arc::new(RwLock::new(HashMap::new())),
        peer_speed: Arc::new(std::sync::Mutex::new(HashMap::new())),
        hls_jobs: Arc::new(std::sync::Mutex::new(HashMap::new())),
        hls_start_lock: Arc::new(tokio::sync::Mutex::new(())),
        token: args.token.filter(|t| !t.trim().is_empty()),
    };
    // CPU 使用率后台采样: 每 2 秒读一次 /proc/stat 算差值
    {
        let cpu = state.cpu_percent_x10.clone();
        tokio::spawn(async move {
            let mut prev = read_cpu_sample();
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                let cur = read_cpu_sample();
                if let (Some(p), Some(c)) = (&prev, &cur) {
                    let dt = c.total.saturating_sub(p.total);
                    let di = c.idle.saturating_sub(p.idle);
                    if dt > 0 {
                        let pct = (1.0 - di as f64 / dt as f64) * 100.0;
                        cpu.store(
                            (pct.clamp(0.0, 100.0) * 10.0).round() as u32,
                            Ordering::Relaxed,
                        );
                    }
                }
                prev = cur;
            }
        });
    }
    if state.token.is_some() {
        info!("已启用访问令牌鉴权");
    } else {
        warn!("未设置访问令牌, 任何人可访问! 公网部署请设置 --token");
    }

    // HLS 作业闲置回收: 60 秒一巡, 超 30 分钟无人取分片 → 杀 ffmpeg 并清缓存目录
    {
        let jobs = state.hls_jobs.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(60)).await;
                let stale: Vec<HlsJob> = {
                    let mut map = jobs.lock().unwrap();
                    let keys: Vec<String> = map
                        .iter()
                        .filter(|(_, j)| j.last_access.elapsed() > Duration::from_secs(1800))
                        .map(|(k, _)| k.clone())
                        .collect();
                    keys.into_iter().filter_map(|k| map.remove(&k)).collect()
                };
                for job in stale {
                    info!("HLS 作业闲置超时, 回收缓存: {}", job.dir.display());
                    retire_hls_job(job);
                }
            }
        });
    }

    // 恢复上次未完成的直链下载 (根据 .part 文件)
    recover_part_files(&state).await;

    let app = Router::new()
        .route("/", get(index))
        .route("/health", get(health))
        .route("/manifest.json", get(manifest))
        .route("/icon.svg", get(icon))
        .route("/api/login", post(api_login))
        .route(
            "/api/torrents",
            post(api_add_torrent).get(api_list_torrents),
        )
        .route("/api/torrents/upload", post(api_upload_torrent))
        .route("/api/torrents/{id}/pause", post(api_pause))
        .route("/api/torrents/{id}/resume", post(api_resume))
        .route("/api/torrents/{id}/only-files", post(api_only_files))
        .route("/api/torrents/{id}/peers", get(api_torrent_peers))
        .route("/api/torrents/{id}", delete(api_delete))
        .route("/stream/{id}/{file_id}", get(stream_file))
        .route("/stream/{id}/{file_id}/{filename}", get(stream_file_named))
        // 播放决策: 浏览器能播的跳回 /stream 直链; 不能播的跳 HLS 分片播放 (Safari 原生)
        .route("/play/{id}/{file_id}", get(play_file))
        .route("/play/{id}/{file_id}/{filename}", get(play_file_named))
        // HLS 转封装: ffmpeg 持续产分片, 生成中可播; 分片/init 带 Range 静态返回
        .route("/hls/{id}/{file_id}/index.m3u8", get(hls_index))
        .route("/hls/{id}/{file_id}/{segment}", get(hls_segment))
        // 直链: 代理播放 / 离线下载 / 下载文件点播
        .route("/proxy", get(proxy_play))
        .route(
            "/api/downloads",
            post(api_add_download).get(api_list_downloads),
        )
        .route("/api/downloads/{id}", delete(api_delete_download))
        .route("/files/{id}", get(serve_downloaded_file))
        .route("/api/sysinfo", get(api_sysinfo))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(args.bind)
        .await
        .with_context(|| format!("绑定 {} 失败", args.bind))?;
    info!("SeedStream 已启动: http://{}", args.bind);
    info!("在浏览器打开上面的地址, 粘贴磁链即可云播");
    axum::serve(listener, app)
        .await
        .context("HTTP 服务异常退出")?;
    Ok(())
}

async fn index() -> impl IntoResponse {
    (
        [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
        Html(FRONTEND_HTML),
    )
}

// ---------- 种子管理 API ----------

#[derive(Deserialize)]
struct AddTorrentReq {
    /// 磁链 / http(s) 种子直链 / 40 位 infohash
    url: String,
    /// 可选: 初始 peer 地址 (如 "127.0.0.1:5001"), 用于无 tracker/DHT 时直连
    peers: Option<Vec<String>>,
}

async fn api_add_torrent(
    State(state): State<AppState>,
    Json(req): Json<AddTorrentReq>,
) -> Result<Json<ApiAddTorrentResponse>, AppErr> {
    let _guard = state.creation_lock.lock().await;
    let url = req.url.trim();
    if url.is_empty() {
        return Err(AppErr::bad_request("链接不能为空"));
    }
    let initial_peers = req
        .peers
        .unwrap_or_default()
        .into_iter()
        .map(|p| {
            p.parse::<std::net::SocketAddr>()
                .map_err(|_| AppErr::bad_request(format!("peer 地址格式错误: {p}")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    // 磁链拿不到总大小 (要等元数据), 这里只保证磁盘还有最低可用空间 (含系统预留)
    {
        let (_, free) = disk_usage(&state.data_dir);
        let committed = committed_bytes(&state).await;
        let avail = free.saturating_sub(committed);
        if avail < SYSTEM_RESERVE {
            return Err(AppErr::bad_request(format!(
                "磁盘可用空间不足: 可用 {}，其中 {} 已被进行中任务预留，系统保留 {}，实际可分配 {}。请删除部分任务或等待下载完成后再添加",
                fmt_size(free),
                fmt_size(committed.min(free)),
                fmt_size(SYSTEM_RESERVE),
                fmt_size(avail),
            )));
        }
    }
    let resp = state
        .api
        .api_add_torrent(
            AddTorrent::from_url(url),
            Some(AddTorrentOptions {
                overwrite: true,
                initial_peers: if initial_peers.is_empty() {
                    None
                } else {
                    Some(initial_peers)
                },
                ..Default::default()
            }),
        )
        .await
        .map_err(AppErr::from_anyhow)?;
    info!(id = ?resp.id, "已添加种子");
    Ok(Json(resp))
}

async fn api_upload_torrent(
    State(state): State<AppState>,
    mut multipart: Multipart,
) -> Result<Json<ApiAddTorrentResponse>, AppErr> {
    let _guard = state.creation_lock.lock().await;
    let mut torrent_bytes: Option<Bytes> = None;
    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| AppErr::bad_request(format!("读取上传文件失败: {e}")))?
    {
        let data = field
            .bytes()
            .await
            .map_err(|e| AppErr::bad_request(format!("读取上传文件失败: {e}")))?;
        if !data.is_empty() {
            torrent_bytes = Some(data);
        }
    }
    let bytes = torrent_bytes.ok_or_else(|| AppErr::bad_request("没有收到 .torrent 文件"))?;
    // 建任务前先算总大小, 检查磁盘空间 (防多任务超卖)
    if let Some(total) = torrent_total_size(&bytes) {
        check_disk_for_new_task(&state, total, "种子文件").await?;
    }
    let resp = state
        .api
        .api_add_torrent(
            AddTorrent::TorrentFileBytes(bytes),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .map_err(AppErr::from_anyhow)?;
    info!(id = ?resp.id, "已通过上传添加种子");
    Ok(Json(resp))
}

async fn api_list_torrents(State(state): State<AppState>) -> Json<TorrentListResponse> {
    let mut resp = state
        .api
        .api_torrent_list_ext(ApiTorrentListOpts { with_stats: true });
    // 列表接口 files 恒为 None(注释写明由 /details 填充), 这里补上。
    // 文件列表对同一 id 不变, 用缓存避免每次刷新逐个串行调详情(慢且超时会导致前端文件空白)。
    // 缓存未命中的并发去取, 5 秒超时; 取不到的保持 None, 前端显示"加载中", 下次刷新重试。
    let ids: Vec<Option<usize>> = resp.torrents.iter().map(|t| t.id).collect();
    {
        let cache = state.file_cache.read().await;
        let need_fetch: Vec<usize> = ids
            .iter()
            .filter_map(|id| match id {
                Some(i) if !cache.contains_key(i) => Some(*i),
                _ => None,
            })
            .collect();
        drop(cache);
        if !need_fetch.is_empty() {
            let fetches = need_fetch.iter().map(|id| {
                let api = state.api.clone();
                let id = *id;
                async move {
                    tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        tokio::task::spawn_blocking(move || {
                            api.api_torrent_details(TorrentIdOrHash::Id(id))
                        }),
                    )
                    .await
                    .ok()
                    .and_then(|r| r.ok())
                    .and_then(|r| r.ok())
                    .and_then(|d| d.files)
                    .map(|files| {
                        (
                            id,
                            files
                                .iter()
                                .map(|f| CachedTorrentFile {
                                    name: f.name.clone(),
                                    length: f.length,
                                })
                                .collect::<Vec<_>>(),
                        )
                    })
                }
            });
            let results = futures_util::future::join_all(fetches).await;
            let mut cache = state.file_cache.write().await;
            for r in results.into_iter().flatten() {
                cache.insert(r.0, r.1);
            }
        }
    }
    let cache = state.file_cache.read().await;
    for t in resp.torrents.iter_mut() {
        if let Some(files) = t.id.and_then(|id| cache.get(&id)) {
            t.files = Some(
                files
                    .iter()
                    .map(|c| TorrentDetailsResponseFile {
                        name: c.name.clone(),
                        components: Vec::new(),
                        length: c.length,
                        included: true,
                        attributes: FileDetailsAttrs::default(),
                    })
                    .collect(),
            );
        }
    }
    Json(resp)
}

fn parse_id(id: &str) -> Result<TorrentIdOrHash, AppErr> {
    if id.len() == 40 {
        let hash = id
            .parse()
            .map_err(|_| AppErr::bad_request("infohash 格式错误"))?;
        Ok(TorrentIdOrHash::Hash(hash))
    } else {
        let num: usize = id
            .parse()
            .map_err(|_| AppErr::bad_request("种子 id 格式错误"))?;
        Ok(TorrentIdOrHash::Id(num))
    }
}

async fn api_pause(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, AppErr> {
    state
        .api
        .api_torrent_action_pause(parse_id(&id)?)
        .await
        .map_err(AppErr::from_anyhow)?;
    Ok(Json(serde_json::json!({"ok": true})))
}

/// MMDB 国家记录 (只取 iso_code, 与 DB-IP/MaxMind 的 country 结构对齐)
#[derive(Deserialize)]
struct GeoCountry {
    country: Option<GeoCountryCode>,
}

#[derive(Deserialize)]
struct GeoCountryCode {
    iso_code: Option<String>,
}

/// MMDB 城市记录 (DB-IP city lite 实际是 MaxMind 风格结构: city.names.en + subdivisions[0].names.en;
/// 2026-10-04 本机对 8 个真实 IP 解码实测确认, 不是扁平 stateprov/city 字段)
#[derive(Deserialize)]
struct GeoCity {
    subdivisions: Option<Vec<GeoNamed>>,
    city: Option<GeoNamed>,
}

#[derive(Deserialize)]
struct GeoNamed {
    names: Option<GeoNames>,
}

#[derive(Deserialize)]
struct GeoNames {
    en: Option<String>,
}

/// 取多语言名里的英文名 (省市展示用)
fn geo_en_name(n: &GeoNamed) -> Option<&str> {
    n.names.as_ref().and_then(|ns| ns.en.as_deref())
}

/// 省/市拼成一行展示: 都有拼 "省 · 市", 只有一个显一个, 都没有给空串
fn format_region<'a>(stateprov: Option<&'a str>, city: Option<&'a str>) -> String {
    let clean = |s: Option<&'a str>| s.map(str::trim).filter(|s| !s.is_empty());
    match (clean(stateprov), clean(city)) {
        (Some(p), Some(c)) if p != c => format!("{p} · {c}"),
        (Some(p), _) => p.to_string(),
        (None, Some(c)) => c.to_string(),
        (None, None) => String::new(),
    }
}

/// ISO alpha-2 → 国旗 emoji (区域指示符号拼接); 代码非法时退回 🌐
fn flag_emoji(cc: &str) -> String {
    let mut it = cc.chars();
    let (Some(a), Some(b)) = (it.next(), it.next()) else {
        return "🌐".to_string();
    };
    if !a.is_ascii_alphabetic() || !b.is_ascii_alphabetic() {
        return "🌐".to_string();
    }
    [a, b]
        .iter()
        .filter_map(|c| char::from_u32(0x1F1E6 + (c.to_ascii_uppercase() as u32 - 'A' as u32)))
        .collect()
}

/// 是否内网/环回/链路本地地址 (这类 peer 显示 🏠 内网, 不查国家库)
fn is_local_ip(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_private() || v4.is_loopback() || v4.is_link_local() || v4.is_unspecified()
        }
        IpAddr::V6(v6) => {
            if v6.is_loopback() || v6.is_unspecified() {
                return true;
            }
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_local_ip(&IpAddr::V4(v4));
            }
            let seg = v6.segments();
            // ULA fc00::/7 与链路本地 fe80::/10
            (seg[0] & 0xfe00) == 0xfc00 || (seg[0] & 0xffc0) == 0xfe80
        }
    }
}

impl AppState {
    /// 查 peer IP 的国家代码 (带缓存, 同一 IP 只查一次库); 未知返回 None
    async fn country_code(&self, ip: IpAddr) -> Option<String> {
        let ip = match ip {
            IpAddr::V6(v6) => v6
                .to_ipv4_mapped()
                .map(IpAddr::V4)
                .unwrap_or(IpAddr::V6(v6)),
            v4 => v4,
        };
        if let Some(hit) = self.geo_cache.read().await.get(&ip) {
            return hit.clone();
        }
        let cc = self.geoip.as_ref().and_then(|reader| {
            reader
                .lookup(ip)
                .ok()
                .and_then(|res| res.decode::<GeoCountry>().ok().flatten())
                .and_then(|rec| rec.country)
                .and_then(|c| c.iso_code)
                .filter(|s| s.len() == 2)
        });
        self.geo_cache.write().await.insert(ip, cc.clone());
        cc
    }

    /// 查 peer IP 的省市 (带缓存); 无城市库/查不到返回空串
    async fn region(&self, ip: IpAddr) -> String {
        let ip = match ip {
            IpAddr::V6(v6) => v6
                .to_ipv4_mapped()
                .map(IpAddr::V4)
                .unwrap_or(IpAddr::V6(v6)),
            v4 => v4,
        };
        if let Some(hit) = self.region_cache.read().await.get(&ip) {
            return hit.clone();
        }
        let region = self
            .geoip_city
            .as_ref()
            .and_then(|reader| {
                reader
                    .lookup(ip)
                    .ok()
                    .and_then(|res| res.decode::<GeoCity>().ok().flatten())
            })
            .map(|rec| {
                let prov = rec
                    .subdivisions
                    .as_ref()
                    .and_then(|v| v.first())
                    .and_then(geo_en_name);
                let city = rec.city.as_ref().and_then(geo_en_name);
                format_region(prov, city)
            })
            .unwrap_or_default();
        self.region_cache.write().await.insert(ip, region.clone());
        region
    }
}

/// 某种子当前连接中的 peer 列表: IP/端口/方向/客户端 + 国家国旗, 给前端「节点详情」用。
/// 方向按 librqbit 的连接计数判: 该地址曾接收入站连接 (incoming_connections>0) 记为连入, 否则连出。
async fn api_torrent_peers(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, AppErr> {
    // PeerStatsFilter/PeerStatsSnapshot 未从 librqbit 公开导出: 用类型推断拿过滤器,
    // 结果先序列化成 Value 再按字段取, 不依赖其类型名
    let snapshot = match state.api.api_peer_stats(parse_id(&id)?, Default::default()) {
        Ok(s) => s,
        // 种子未在下载 (暂停/校验中) 时没有 live peer, 返回空表不报错
        Err(_) => return Ok(Json(serde_json::json!({ "peers": [] }))),
    };
    let raw = serde_json::to_value(&snapshot).unwrap_or_default();
    let now = Instant::now();
    let mut peers = Vec::new();
    let mut current_addrs: HashSet<SocketAddr> = HashSet::new();
    if let Some(map) = raw.get("peers").and_then(|p| p.as_object()) {
        for (addr_s, st) in map {
            let Ok(addr) = addr_s.parse::<SocketAddr>() else {
                continue;
            };
            current_addrs.insert(addr);
            let counters = st.get("counters");
            let getu = |k: &str| {
                counters
                    .and_then(|c| c.get(k))
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0)
            };
            let down_bytes = getu("fetched_bytes");
            let up_bytes = getu("uploaded_bytes");
            // 实时速度: 与上次 peers 调用的采样做差; 新 peer/窗口过短报 0, 窗口够长才刷新采样
            let (mut down_speed_bps, mut up_speed_bps) = (0u64, 0u64);
            {
                let mut cache = state.peer_speed.lock().unwrap();
                let key = (id.clone(), addr);
                match cache.get(&key) {
                    Some((t0, d0, u0)) => {
                        let dt = now.duration_since(*t0).as_secs_f64();
                        if dt >= 0.5 {
                            down_speed_bps = (down_bytes.saturating_sub(*d0) as f64 / dt) as u64;
                            up_speed_bps = (up_bytes.saturating_sub(*u0) as f64 / dt) as u64;
                            cache.insert(key, (now, down_bytes, up_bytes));
                        }
                    }
                    None => {
                        cache.insert(key, (now, down_bytes, up_bytes));
                    }
                }
            }
            let ip = addr.ip();
            let (country_code, flag) = if is_local_ip(&ip) {
                (None, "🏠".to_string())
            } else {
                match state.country_code(ip).await {
                    Some(cc) => {
                        let f = flag_emoji(&cc);
                        (Some(cc), f)
                    }
                    None => (None, "🌐".to_string()),
                }
            };
            // 省市: 局域网不查 (上面同样的判定), 公网查不到/无城市库给空串
            let region = if is_local_ip(&ip) {
                String::new()
            } else {
                state.region(ip).await
            };
            peers.push(serde_json::json!({
                "ip": ip.to_string(),
                "port": addr.port(),
                "direction": if getu("incoming_connections") > 0 { "in" } else { "out" },
                "country_code": country_code,
                "flag": flag,
                "region": region,
                "client": st.get("client_name").and_then(|v| v.as_str()),
                "conn": st.get("conn_kind").and_then(|v| v.as_str()),
                "down_bytes": down_bytes,
                "up_bytes": up_bytes,
                "down_speed_bps": down_speed_bps,
                "up_speed_bps": up_speed_bps,
            }));
        }
    }
    // 清理速度采样缓存: 本种子的 peer 只留当前在连的, 其他种子的丢掉 10 分钟没更新的, 防无限增长
    {
        let mut cache = state.peer_speed.lock().unwrap();
        cache.retain(|(tid, addr), (t0, _, _)| {
            now.duration_since(*t0) < Duration::from_secs(600)
                && (tid != &id || current_addrs.contains(addr))
        });
    }
    // 下载贡献大的排前面
    peers.sort_by_key(|p| std::cmp::Reverse(p["down_bytes"].as_u64().unwrap_or(0)));
    Ok(Json(serde_json::json!({ "peers": peers })))
}

async fn api_resume(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, AppErr> {
    state
        .api
        .api_torrent_action_start(parse_id(&id)?)
        .await
        .map_err(AppErr::from_anyhow)?;
    Ok(Json(serde_json::json!({"ok": true})))
}

#[derive(Deserialize)]
struct DeleteQuery {
    #[serde(default)]
    delete_files: bool,
}

#[derive(Deserialize)]
struct StreamQuery {
    #[serde(default)]
    download: Option<u8>,
}

async fn api_delete(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<DeleteQuery>,
) -> Result<Json<serde_json::Value>, AppErr> {
    let idx = parse_id(&id)?;
    if q.delete_files {
        state
            .api
            .api_torrent_action_delete(idx)
            .await
            .map_err(AppErr::from_anyhow)?;
    } else {
        state
            .api
            .api_torrent_action_forget(idx)
            .await
            .map_err(AppErr::from_anyhow)?;
    }
    // 清掉文件列表缓存
    if let Ok(idx_num) = idx_str_to_usize(&id) {
        state.file_cache.write().await.remove(&idx_num);
    }
    Ok(Json(serde_json::json!({"ok": true})))
}

/// 把种子 id 字符串转成 usize (缓存清理用, 解析失败就跳过)
fn idx_str_to_usize(id: &str) -> Result<usize, ()> {
    if id.len() == 40 {
        return Err(());
    }
    id.parse::<usize>().map_err(|_| ())
}

#[derive(Deserialize)]
struct OnlyFilesReq {
    files: Vec<usize>,
}

/// 只下载种子中的指定文件 (传全部文件 id 即恢复全下)
async fn api_only_files(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<OnlyFilesReq>,
) -> Result<Json<serde_json::Value>, AppErr> {
    let idx = parse_id(&id)?;
    let set: HashSet<usize> = req.files.into_iter().collect();
    state
        .api
        .api_torrent_action_update_only_files(idx, &set)
        .await
        .map_err(AppErr::from_anyhow)?;
    Ok(Json(serde_json::json!({"ok": true})))
}

// ---------- HTTP 边下边播 ----------

async fn stream_file(
    State(state): State<AppState>,
    Path((id, file_id)): Path<(String, usize)>,
    headers: HeaderMap,
    Query(q): Query<StreamQuery>,
) -> Result<impl IntoResponse, AppErr> {
    stream_file_inner(state, id, file_id, headers, q).await
}

async fn stream_file_named(
    State(state): State<AppState>,
    Path((id, file_id, _filename)): Path<(String, usize, String)>,
    headers: HeaderMap,
    Query(q): Query<StreamQuery>,
) -> Result<impl IntoResponse, AppErr> {
    stream_file_inner(state, id, file_id, headers, q).await
}

async fn stream_file_inner(
    state: AppState,
    id: String,
    file_id: usize,
    headers: HeaderMap,
    q: StreamQuery,
) -> Result<impl IntoResponse, AppErr> {
    let idx = parse_id(&id)?;
    let mut stream = state
        .api
        .api_stream(idx, file_id)
        .await
        .map_err(AppErr::from_anyhow)?;
    let total = stream.len();

    // 文件名 (用于 Content-Type 和下载时的 Content-Disposition)
    let fname = state.api.mgr_handle(idx).ok().and_then(|h| {
        h.with_metadata(|md| {
            md.file_infos
                .get(file_id)
                .map(|fi| fi.relative_filename.clone())
        })
        .ok()
        .flatten()
    });
    // 按扩展名给 Content-Type, 浏览器才能正确播放
    let mime = fname
        .as_ref()
        .map(|name| {
            mime_guess::from_path(name)
                .first_or_octet_stream()
                .to_string()
        })
        .unwrap_or_else(|| "video/mp4".to_string());

    let mut status = StatusCode::OK;
    let mut out = HeaderMap::new();
    out.insert("Accept-Ranges", HeaderValue::from_static("bytes"));
    out.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(&mime).unwrap_or(HeaderValue::from_static("video/mp4")),
    );

    // ?download=1: 强制下载到本地 (Content-Disposition: attachment)
    if q.download.unwrap_or(0) == 1 {
        if let Some(name) = fname
            .as_ref()
            .and_then(|p| p.file_name())
            .and_then(|s| s.to_str())
        {
            // RFC 5987: filename*=UTF-8''<percent-encoded>
            use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
            let encoded: String = utf8_percent_encode(name, NON_ALPHANUMERIC).to_string();
            // ASCII fallback (非 ASCII 替换为 _)
            let fallback: String = name
                .chars()
                .map(|c| {
                    if c.is_ascii() && !c.is_control() && c != '"' && c != '\\' {
                        c
                    } else {
                        '_'
                    }
                })
                .collect();
            let cd = format!("attachment; filename=\"{fallback}\"; filename*=UTF-8''{encoded}");
            if let Ok(v) = HeaderValue::from_str(&cd) {
                out.insert(header::CONTENT_DISPOSITION, v);
            }
        } else {
            out.insert(
                header::CONTENT_DISPOSITION,
                HeaderValue::from_static("attachment"),
            );
        }
    }

    // 解析 Range: bytes=start-end
    let range = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("bytes="))
        .and_then(|v| v.split_once('-'))
        .and_then(|(s, e)| {
            let start = s.parse::<u64>().ok()?;
            let end = if e.is_empty() {
                None
            } else {
                Some(e.parse::<u64>().ok()?.saturating_add(1))
            };
            Some((start, end))
        });

    let body_stream: Box<dyn tokio::io::AsyncRead + Send + Unpin> =
        if let Some((start, end)) = range {
            status = StatusCode::PARTIAL_CONTENT;
            if start >= total || end.is_some_and(|e| e <= start || e > total) {
                return Err(AppErr::status(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    "range 超出文件范围",
                ));
            }
            let end = end.unwrap_or(total);
            stream
                .seek(SeekFrom::Start(start))
                .await
                .map_err(AppErr::from_anyhow)?;
            let take = end - start;
            out.insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_str(&take.to_string()).unwrap(),
            );
            out.insert(
                header::CONTENT_RANGE,
                HeaderValue::from_str(&format!("bytes {}-{}/{}", start, end - 1, total)).unwrap(),
            );
            Box::new(tokio::io::AsyncReadExt::take(stream, take))
        } else {
            out.insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_str(&total.to_string()).unwrap(),
            );
            Box::new(stream)
        };

    let s = ReaderStream::with_capacity(body_stream, 65536);
    Ok((status, (out, Body::from_stream(s))))
}

// ---------- 播放决策: 浏览器能播就直链, 不能播就 HLS 分片转封装 ----------

#[derive(Deserialize)]
struct ProbeStream {
    index: usize,
    codec_type: String,
    codec_name: String,
}

#[derive(Deserialize)]
struct ProbeFormat {
    format_name: String,
}

#[derive(Deserialize)]
struct ProbeOutput {
    #[serde(default)]
    streams: Vec<ProbeStream>,
    format: Option<ProbeFormat>,
}

/// ffprobe 探测媒体文件的容器/编码 (转封装决策依据)
async fn probe_media(path: &PathBuf) -> Result<ProbeOutput, AppErr> {
    let out = tokio::time::timeout(
        Duration::from_secs(15),
        tokio::process::Command::new("ffprobe")
            .args([
                "-v",
                "quiet",
                "-print_format",
                "json",
                "-show_streams",
                "-show_format",
            ])
            .arg(path)
            .output(),
    )
    .await
    .map_err(|_| AppErr::status(StatusCode::INTERNAL_SERVER_ERROR, "ffprobe 探测超时"))?
    .map_err(|e| {
        AppErr::status(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("无法运行 ffprobe (服务器需安装 ffmpeg): {e}"),
        )
    })?;
    if !out.status.success() {
        return Err(AppErr::status(
            StatusCode::BAD_GATEWAY,
            "ffprobe 读不懂这个文件 (可能已损坏)",
        ));
    }
    serde_json::from_slice(&out.stdout).map_err(|e| {
        AppErr::status(
            StatusCode::BAD_GATEWAY,
            format!("ffprobe 结果解析失败: {e}"),
        )
    })
}

async fn play_file(
    State(state): State<AppState>,
    Path((id, file_id)): Path<(String, usize)>,
) -> Result<Response, AppErr> {
    play_file_inner(state, &id, file_id).await
}

async fn play_file_named(
    State(state): State<AppState>,
    Path((id, file_id, _filename)): Path<(String, usize, String)>,
) -> Result<Response, AppErr> {
    play_file_inner(state, &id, file_id).await
}

/// 解析种子文件: 返回 (磁盘路径, 文件长度)
async fn resolve_torrent_file(
    state: &AppState,
    id: &str,
    file_id: usize,
) -> Result<(PathBuf, u64), AppErr> {
    let idx = parse_id(id)?;
    let api = state.api.clone();
    let details = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::task::spawn_blocking(move || api.api_torrent_details(idx)),
    )
    .await
    .map_err(|_| AppErr::status(StatusCode::GATEWAY_TIMEOUT, "读取种子信息超时"))?
    .map_err(AppErr::from_anyhow)?
    .map_err(AppErr::from_anyhow)?;
    let file = details
        .files
        .as_ref()
        .and_then(|files| files.get(file_id))
        .ok_or_else(|| AppErr::bad_request("文件序号越界"))?;
    Ok((
        PathBuf::from(&details.output_folder).join(&file.name),
        file.length,
    ))
}

/// 转码要读完整文件: 稀疏未下完的文件里全是洞, ffmpeg 读到会直接出错,
/// 这里明确拒绝并告知进度, 不做"半截硬播"
fn check_fully_downloaded(
    state: &AppState,
    id: &str,
    file_id: usize,
    length: u64,
) -> Result<(), AppErr> {
    let idx = parse_id(id)?;
    let downloaded = state
        .api
        .mgr_handle(idx)
        .map(|h| h.stats())
        .ok()
        .and_then(|s| s.file_progress.get(file_id).copied());
    if let Some(d) = downloaded
        && d < length
    {
        let pct = if length > 0 { d * 100 / length } else { 100 };
        return Err(AppErr::status(
            StatusCode::CONFLICT,
            format!("该格式需下载完成后再转换播放 (已下载 {pct}%), 请等下载完成"),
        ));
    }
    Ok(())
}

/// /play/{id}/{file_id}: 播放决策端点——
/// 浏览器友好的 MP4 (H.264/HEVC + AAC 系音频) → 302 跳回 /stream 直链, 保留 Range 拖动;
/// MKV/DTS 等浏览器不认的 → 302 跳 HLS 分片播放 (Safari 原生 HLS, 生成中即可播)。
async fn play_file_inner(state: AppState, id: &str, file_id: usize) -> Result<Response, AppErr> {
    let (disk_path, _length) = resolve_torrent_file(&state, id, file_id).await?;
    if tokio::fs::metadata(&disk_path).await.is_err() {
        return Err(AppErr::status(
            StatusCode::CONFLICT,
            "文件还没开始下载到磁盘, 等下载有进度后再播放",
        ));
    }

    let probe = probe_media(&disk_path).await?;
    let video = probe.streams.iter().find(|s| s.codec_type == "video");
    let audio = probe.streams.iter().find(|s| s.codec_type == "audio");
    let Some(video) = video else {
        return Err(AppErr::bad_request("这个文件里没有视频流"));
    };
    let fmt_name = probe
        .format
        .as_ref()
        .map(|f| f.format_name.as_str())
        .unwrap_or("");
    let mp4_family = fmt_name
        .split(',')
        .any(|f| matches!(f.trim(), "mp4" | "mov" | "m4v" | "3gp" | "3g2" | "mj2"));
    let video_ok = matches!(video.codec_name.as_str(), "h264" | "hevc");
    let audio_ok = audio
        .map(|a| matches!(a.codec_name.as_str(), "aac" | "mp3" | "alac"))
        .unwrap_or(true);

    if mp4_family && video_ok && audio_ok {
        // 浏览器能直接播: 跳回直链, Range/拖动行为与原来完全一致
        return Ok(Response::builder()
            .status(StatusCode::FOUND)
            .header(header::LOCATION, format!("/stream/{id}/{file_id}"))
            .body(Body::empty())
            .expect("构造重定向响应"));
    }

    // 需要转封装: 交给 HLS 分片链路 (索引端点负责拉作业与完整性校验)
    Ok(Response::builder()
        .status(StatusCode::FOUND)
        .header(header::LOCATION, format!("/hls/{id}/{file_id}/index.m3u8"))
        .body(Body::empty())
        .expect("构造重定向响应"))
}

// ---------- HLS 转封装: ffmpeg 持续产 fMP4 分片, Safari 原生播放 ----------

/// HLS 音频轨策略: 优先已有 AAC 轨直接 copy (零 CPU 无损), 没有才把第一条音频转 AAC
enum AudioPlan {
    None,
    /// ffprobe 流序号, 直接 copy
    Copy(usize),
    /// ffprobe 流序号, 转 AAC 192k
    Encode(usize),
}

fn plan_audio(probe: &ProbeOutput) -> AudioPlan {
    let aac = probe
        .streams
        .iter()
        .find(|s| s.codec_type == "audio" && s.codec_name == "aac");
    let first = probe.streams.iter().find(|s| s.codec_type == "audio");
    match (aac, first) {
        (Some(a), _) => AudioPlan::Copy(a.index),
        (None, Some(a)) => AudioPlan::Encode(a.index),
        (None, None) => AudioPlan::None,
    }
}

/// 作业 key / 分片目录名: id 只保留字母数字防路径问题
fn hls_key(id: &str, file_id: usize) -> String {
    let safe: String = id
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    format!("{safe}-{file_id}")
}

fn hls_dir_of(state: &AppState, key: &str) -> PathBuf {
    state.data_dir.join(".hls").join(key)
}

fn kill_hls_child(job: &mut HlsJob) {
    if let Some(mut child) = job.child.take() {
        let _ = child.start_kill();
        tokio::spawn(async move {
            let _ = child.wait().await;
        });
    }
}

/// 退役作业: 杀进程并异步删缓存目录 (目录只属于这个作业, 不与新作业冲突)
fn retire_hls_job(mut job: HlsJob) {
    kill_hls_child(&mut job);
    let dir = job.dir.clone();
    tokio::spawn(async move {
        let _ = tokio::fs::remove_dir_all(&dir).await;
    });
}

fn touch_hls_job(state: &AppState, key: &str) {
    if let Ok(mut jobs) = state.hls_jobs.lock()
        && let Some(job) = jobs.get_mut(key)
    {
        job.last_access = Instant::now();
    }
}

fn hls_job_failed(state: &AppState, key: &str) -> bool {
    state
        .hls_jobs
        .lock()
        .map(|jobs| jobs.get(key).map(|j| j.failed).unwrap_or(false))
        .unwrap_or(false)
}

/// 确保 (id,file) 的 HLS 转码作业在跑, 返回分片目录。
/// 复用: 在跑 → 直接用; 刚转完且近期还在用 → 用现成分片; 已转完但闲置 >2 分钟 →
/// 滑动窗口多半已滑走开头, 重拉一遍让新观众从头播; 异常退出 → 重拉。
/// 拉新作业前先退役其他标题的作业 (磁盘同一时刻只留最近一个标题)。
async fn ensure_hls_job(
    state: &AppState,
    id: &str,
    file_id: usize,
    disk_path: &PathBuf,
    is_hevc: bool,
    audio: &AudioPlan,
) -> Result<PathBuf, AppErr> {
    let key = hls_key(id, file_id);
    let dir = hls_dir_of(state, &key);
    let _start_guard = state.hls_start_lock.lock().await;

    // 阶段一: 现有作业能复用就直接返回; 需要重拉的先移出作业表
    let mut wipe_dir = false;
    {
        let mut jobs = state.hls_jobs.lock().unwrap();
        if let Some(job) = jobs.get_mut(&key) {
            let prev_access = job.last_access;
            job.last_access = Instant::now();
            if let Some(child) = job.child.as_mut() {
                match child.try_wait() {
                    Ok(Some(status)) => {
                        job.child = None;
                        if !status.success() {
                            job.failed = true;
                        }
                    }
                    // Ok(None) 还在转 / Err 读不到状态: 都按在跑处理, 直接复用
                    _ => return Ok(dir),
                }
            }
            if !job.failed && prev_access.elapsed() <= Duration::from_secs(120) {
                // 刚转完且近期还在用: 分片就是现成的
                return Ok(dir);
            }
            // 失败过, 或闲置太久 (窗口已滑走开头): 移出作业表重拉
            jobs.remove(&key);
            wipe_dir = true;
        }
    }

    // 阶段二: 退役其他标题的作业 (同一时刻只保留最近一个标题)
    let others: Vec<HlsJob> = {
        let mut jobs = state.hls_jobs.lock().unwrap();
        jobs.drain().map(|(_, j)| j).collect()
    };
    for mut other in others {
        kill_hls_child(&mut other);
        let _ = tokio::fs::remove_dir_all(&other.dir).await;
    }

    // 阶段三: 清目录并拉起 ffmpeg
    if wipe_dir || tokio::fs::metadata(&dir).await.is_ok() {
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(AppErr::from_anyhow)?;

    let mut cmd = tokio::process::Command::new("ffmpeg");
    // -re 按播放速度产出分片: 生成与消费同速, 滑动窗口删旧片即可把缓存钉在
    // 最近约 30 分钟 (整片动辄十几 G, 全量缓存磁盘放不下); 视频 copy 不转码, CPU 占用低
    cmd.args([
        "-nostdin",
        "-hide_banner",
        "-loglevel",
        "error",
        "-re",
        "-i",
    ])
    .arg(disk_path)
    .args(["-map", "0:v:0", "-c:v", "copy"]);
    if is_hevc {
        // HEVC 在 MP4 里必须打 hvc1 标签, 否则 Safari 认不出
        cmd.args(["-tag:v", "hvc1"]);
    }
    match audio {
        AudioPlan::Copy(idx) => {
            cmd.args(["-map", &format!("0:{idx}"), "-c:a", "copy"]);
        }
        AudioPlan::Encode(idx) => {
            cmd.args(["-map", &format!("0:{idx}"), "-c:a", "aac", "-b:a", "192k"]);
        }
        AudioPlan::None => {}
    }
    cmd.args([
        "-f",
        "hls",
        "-hls_time",
        "4",
        "-hls_segment_type",
        "fmp4",
        "-hls_fmp4_init_filename",
        "init.mp4",
        "-hls_segment_filename",
        "seg-%05d.m4s",
        // 滑动窗口: 只保留最近约 30 分钟分片 (450×4s), 旧片自动删除, 缓存有界
        "-hls_list_size",
        "450",
        "-hls_flags",
        "delete_segments+temp_file",
    ])
    .arg(dir.join("index.m3u8"))
    // 分片用相对文件名, 靠工作目录落进作业目录 (写到进程 CWD 会散落到容器根目录)
    .current_dir(&dir)
    .stdout(std::process::Stdio::null())
    .stderr(std::process::Stdio::inherit())
    .kill_on_drop(true);
    let child = cmd.spawn().map_err(|e| {
        AppErr::status(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("无法启动 ffmpeg (服务器需安装 ffmpeg): {e}"),
        )
    })?;
    info!(
        "HLS 转码作业启动: {} → {}",
        disk_path.display(),
        dir.display()
    );
    state.hls_jobs.lock().unwrap().insert(
        key,
        HlsJob {
            dir: dir.clone(),
            child: Some(child),
            last_access: Instant::now(),
            failed: false,
        },
    );
    Ok(dir)
}

/// GET /hls/{id}/{file_id}/index.m3u8: 播放决策 + 拉起转码作业 + 返回播放列表。
/// 浏览器友好的文件直接 302 跳 /stream 直链; 需要转封装的等首片就绪再回列表。
async fn hls_index(
    State(state): State<AppState>,
    Path((id, file_id)): Path<(String, usize)>,
) -> Result<Response, AppErr> {
    let (disk_path, length) = resolve_torrent_file(&state, &id, file_id).await?;
    if tokio::fs::metadata(&disk_path).await.is_err() {
        return Err(AppErr::status(
            StatusCode::CONFLICT,
            "文件还没开始下载到磁盘, 等下载有进度后再播放",
        ));
    }

    let probe = probe_media(&disk_path).await?;
    let Some(video) = probe.streams.iter().find(|s| s.codec_type == "video") else {
        return Err(AppErr::bad_request("这个文件里没有视频流"));
    };
    let audio = probe.streams.iter().find(|s| s.codec_type == "audio");
    let fmt_name = probe
        .format
        .as_ref()
        .map(|f| f.format_name.as_str())
        .unwrap_or("");
    let mp4_family = fmt_name
        .split(',')
        .any(|f| matches!(f.trim(), "mp4" | "mov" | "m4v" | "3gp" | "3g2" | "mj2"));
    let video_ok = matches!(video.codec_name.as_str(), "h264" | "hevc");
    let audio_ok = audio
        .map(|a| matches!(a.codec_name.as_str(), "aac" | "mp3" | "alac"))
        .unwrap_or(true);
    if mp4_family && video_ok && audio_ok {
        // 浏览器能直接播: 跳回直链, Range/拖动行为与 /stream 完全一致
        return Ok(Response::builder()
            .status(StatusCode::FOUND)
            .header(header::LOCATION, format!("/stream/{id}/{file_id}"))
            .body(Body::empty())
            .expect("构造重定向响应"));
    }

    check_fully_downloaded(&state, &id, file_id, length)?;
    let is_hevc = matches!(video.codec_name.as_str(), "hevc" | "h265");
    let audio_plan = plan_audio(&probe);
    let key = hls_key(&id, file_id);
    let dir = ensure_hls_job(&state, &id, file_id, &disk_path, is_hevc, &audio_plan).await?;

    // 等分片就绪: playlist 与 init 出现即可开播 (首片随后就到); 作业异常退出则快速失败
    let playlist = dir.join("index.m3u8");
    let init = dir.join("init.mp4");
    let mut ready = false;
    for _ in 0..100 {
        if tokio::fs::metadata(&playlist).await.is_ok() && tokio::fs::metadata(&init).await.is_ok()
        {
            ready = true;
            break;
        }
        if hls_job_failed(&state, &key) {
            return Err(AppErr::status(
                StatusCode::INTERNAL_SERVER_ERROR,
                "ffmpeg 转码失败, 无法播放这个文件",
            ));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    if !ready {
        return Err(AppErr::status(
            StatusCode::SERVICE_UNAVAILABLE,
            "转码启动中, 请稍后刷新重试",
        ));
    }
    touch_hls_job(&state, &key);
    let bytes = tokio::fs::read(&playlist)
        .await
        .map_err(AppErr::from_anyhow)?;
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.apple.mpegurl")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(Body::from(bytes))
        .expect("构造 HLS 列表响应"))
}

/// GET /hls/{id}/{file_id}/{segment}: init.mp4 与 seg-*.m4s 带 Range 静态返回
async fn hls_segment(
    State(state): State<AppState>,
    Path((id, file_id, segment)): Path<(String, usize, String)>,
    headers: HeaderMap,
) -> Result<Response, AppErr> {
    // 分片名白名单: 只认 init.mp4 与 seg-*.m4s, 杜绝路径穿越
    let name_ok = segment == "init.mp4"
        || (segment.starts_with("seg-")
            && segment.ends_with(".m4s")
            && segment
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '.'));
    if !name_ok {
        return Err(AppErr::status(StatusCode::NOT_FOUND, "分片不存在"));
    }
    let key = hls_key(&id, file_id);
    touch_hls_job(&state, &key);
    let path = hls_dir_of(&state, &key).join(&segment);
    if tokio::fs::metadata(&path).await.is_err() {
        return Err(AppErr::status(StatusCode::NOT_FOUND, "分片不存在"));
    }
    let content_type = if segment == "init.mp4" {
        "video/mp4"
    } else {
        "video/iso.segment"
    };
    let mut resp = serve_file_range(path, headers).await?.into_response();
    resp.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    Ok(resp)
}

// ---------- 错误 ----------

struct AppErr {
    status: StatusCode,
    msg: String,
}

impl AppErr {
    fn bad_request(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            msg: msg.into(),
        }
    }
    fn status(status: StatusCode, msg: impl Into<String>) -> Self {
        Self {
            status,
            msg: msg.into(),
        }
    }
    fn from_anyhow<E>(e: E) -> Self
    where
        E: Into<anyhow::Error>,
    {
        Self {
            status: StatusCode::BAD_GATEWAY,
            msg: format!("{:#}", e.into()),
        }
    }
}

impl IntoResponse for AppErr {
    fn into_response(self) -> axum::response::Response {
        let body = serde_json::json!({ "error": self.msg });
        (self.status, Json(body)).into_response()
    }
}

fn is_blocked_ip(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_multicast()
                // 100.64.0.0/10 (CGNAT, 含 Tailscale)
                || (o[0] == 100 && o[1] & 0xc0 == 64)
                // 云元数据服务
                || *ip == IpAddr::from([169, 254, 169, 254])
        }
        IpAddr::V6(v6) => {
            v6.is_loopback() || v6.is_unspecified() || v6.is_multicast()
                // fe80::/10, fc00::/7, ::ffff:0:0/96 等
                || {
                    let s = v6.segments();
                    (s[0] & 0xffc0) == 0xfe80 || (s[0] & 0xfe00) == 0xfc00 || s[0..5] == [0, 0, 0, 0, 0]
                }
        }
    }
}

/// 校验直链 URL: 只允许 http(s), 默认禁止解析到内网/特殊 IP (防 SSRF)
async fn check_url_allowed(url: &str, allow_private: bool) -> Result<String, AppErr> {
    let url = url.trim();
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err(AppErr::bad_request("只支持 http:// 或 https:// 直链"));
    }
    if !allow_private {
        // 取 host 做 DNS 解析检查 (端口取 URL 指定的)
        let host_port = url
            .split("://")
            .nth(1)
            .and_then(|r| r.split('/').next())
            .unwrap_or("");
        let (host, port) = match host_port.rsplit_once(':') {
            Some((h, p)) if p.chars().all(|c| c.is_ascii_digit()) => {
                (h, p.parse::<u16>().unwrap_or(80))
            }
            _ => (
                host_port,
                if url.starts_with("https://") { 443 } else { 80 },
            ),
        };
        if host.is_empty() {
            return Err(AppErr::bad_request("URL 缺少主机名"));
        }
        // 纯 IP 直接判断
        if let Ok(ip) = host
            .trim_matches(|c| c == '[' || c == ']')
            .parse::<IpAddr>()
        {
            if is_blocked_ip(&ip) {
                return Err(AppErr::bad_request(
                    "为安全起见, 禁止访问内网/特殊地址 (可用 --allow-private-ips 放行)",
                ));
            }
        } else {
            let addrs = tokio::net::lookup_host((host, port))
                .await
                .map_err(|_| AppErr::bad_request("域名解析失败"))?;
            for a in addrs {
                if is_blocked_ip(&a.ip()) {
                    return Err(AppErr::bad_request(
                        "为安全起见, 禁止访问内网/特殊地址 (可用 --allow-private-ips 放行)",
                    ));
                }
            }
        }
    }
    Ok(url.to_string())
}

// ---------- 直链离线下载 ----------

fn downloads_dir(state: &AppState) -> PathBuf {
    state.data_dir.join("downloads")
}

fn sanitize_filename(name: &str) -> String {
    let n = name.rsplit('/').next().unwrap_or(name);
    let n = n.split('?').next().unwrap_or(n);
    let clean: String = n
        .chars()
        .filter(|c| !matches!(c, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|'))
        .collect();
    let clean = clean.trim();
    if clean.is_empty() {
        format!("video_{}.mp4", uuid_simple())
    } else {
        clean.to_string()
    }
}

fn uuid_simple() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{:x}", t ^ (std::process::id() as u128))
}

/// 启动时扫描 downloads/ 下的 .part 文件, 恢复为可继续的任务记录
fn sidecar_path(state: &AppState, id: &str) -> PathBuf {
    downloads_dir(state).join(format!("{id}.seg.json"))
}

async fn write_sidecar(
    state: &AppState,
    id: &str,
    url: &str,
    filename: &str,
    seg: &Arc<SegProgress>,
) {
    let sc = SegSidecar {
        url: url.to_string(),
        filename: filename.to_string(),
        total: seg.total,
        n: seg.n,
        done: seg.done.iter().map(|d| d.load(Ordering::Relaxed)).collect(),
    };
    if let Ok(json) = serde_json::to_vec(&sc) {
        tokio::fs::write(sidecar_path(state, id), json).await.ok();
    }
}

async fn recover_part_files(state: &AppState) {
    let dir = downloads_dir(state);
    let Ok(mut rd) = tokio::fs::read_dir(&dir).await else {
        return;
    };
    while let Ok(Some(ent)) = rd.next_entry().await {
        let p = ent.path();
        if p.extension().and_then(|e| e.to_str()) != Some("part") {
            continue;
        }
        let id = p
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("unknown")
            .to_string();

        // 有分段 sidecar -> 自动断点续传; 否则标记中断 (旧行为)
        let resumed = match tokio::fs::read(sidecar_path(state, &id)).await {
            Ok(json) => match serde_json::from_slice::<SegSidecar>(&json) {
                Ok(sc) if !sc.url.is_empty() => {
                    match SegProgress::from_done(sc.total, sc.n, sc.done) {
                        Some(seg) => {
                            let downloaded = seg.downloaded();
                            let info = Arc::new(RwLock::new(DlTaskInfo {
                                id: id.clone(),
                                url: sc.url.clone(),
                                filename: sc.filename.clone(),
                                total: Some(sc.total),
                                downloaded,
                                state: "downloading".into(),
                                error: None,
                                play_url: format!("/files/{id}"),
                                threads: Some(sc.n),
                                disk_file: None,
                            }));
                            let cancel = CancellationToken::new();
                            {
                                let mut map = state.downloads.write().await;
                                map.insert(
                                    id.clone(),
                                    DlTask {
                                        info: info.clone(),
                                        cancel: cancel.clone(),
                                        seg: Some(seg.clone()),
                                    },
                                );
                            }
                            let st = state.clone();
                            let info_bg = info.clone();
                            let id_bg = id.clone();
                            tokio::spawn(async move {
                                download_worker(
                                    st,
                                    id_bg,
                                    sc.url,
                                    sc.filename,
                                    info_bg,
                                    cancel,
                                    Some(seg),
                                )
                                .await;
                            });
                            info!(%id, "直链下载已自动恢复 (多线程断点续传)");
                            true
                        }
                        None => false,
                    }
                }
                _ => false,
            },
            Err(_) => false,
        };
        if resumed {
            continue;
        }

        let downloaded = tokio::fs::metadata(&p).await.map(|m| m.len()).unwrap_or(0);
        let info = DlTaskInfo {
            id: id.clone(),
            url: String::new(),
            filename: format!("{id}.part"),
            total: None,
            downloaded,
            state: "error".into(),
            error: Some("服务重启, 任务已中断 (重新添加可断点续传)".into()),
            play_url: format!("/files/{id}"),
            threads: None,
            disk_file: None,
        };
        state.downloads.write().await.insert(
            id,
            DlTask {
                info: Arc::new(RwLock::new(info)),
                cancel: CancellationToken::new(),
                seg: None,
            },
        );
    }
}

#[derive(Deserialize)]
struct AddDownloadReq {
    url: String,
    filename: Option<String>,
}

async fn api_add_download(
    State(state): State<AppState>,
    Json(req): Json<AddDownloadReq>,
) -> Result<Json<DlTaskInfo>, AppErr> {
    let _guard = state.creation_lock.lock().await;
    let url = check_url_allowed(&req.url, state.allow_private_ips).await?;
    let filename = sanitize_filename(
        req.filename
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| url.rsplit('/').next().unwrap_or("download.bin")),
    );

    let id = uuid_simple();
    let dir = downloads_dir(&state);
    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(AppErr::from_anyhow)?;
    let part_path = dir.join(format!("{id}.part"));

    // 断点续传: 同名 .part 已存在则继续
    let downloaded = tokio::fs::metadata(&part_path)
        .await
        .map(|m| m.len())
        .unwrap_or(0);

    // 建任务时先探测文件总大小, 检查磁盘空间是否够 (防多任务超卖)
    // 顺带把文件预分配到满大小, 让磁盘不足在建任务时就暴露
    let probed_total = probe_total(&state.http, &url).await;
    if let Some(total) = probed_total {
        let need = total.saturating_sub(downloaded);
        check_disk_for_new_task(&state, need, &filename).await?;
        // 预分配: 文件扩到满大小 (稀疏/实际分配由文件系统决定, set_len 失败则磁盘已满)
        if total != downloaded {
            let f = tokio::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(&part_path)
                .await
                .map_err(AppErr::from_anyhow)?;
            f.set_len(total)
                .await
                .map_err(|_| AppErr::bad_request("磁盘空间不足, 无法预分配文件"))?;
        }
    }

    let info = Arc::new(RwLock::new(DlTaskInfo {
        id: id.clone(),
        url: url.clone(),
        filename: filename.clone(),
        total: None,
        downloaded,
        state: "downloading".into(),
        error: None,
        play_url: format!("/files/{id}"),
        threads: None,
        disk_file: None,
    }));
    let cancel = CancellationToken::new();
    state.downloads.write().await.insert(
        id.clone(),
        DlTask {
            info: info.clone(),
            cancel: cancel.clone(),
            seg: None,
        },
    );

    // 后台 worker: 探测多线程分段 -> 下载 -> 失败重试
    let st = state.clone();
    let (id_bg, url_bg, filename_bg, info_bg) =
        (id.clone(), url.clone(), filename.clone(), info.clone());
    tokio::spawn(async move {
        download_worker(st, id_bg, url_bg, filename_bg, info_bg, cancel, None).await;
    });

    Ok(Json(info.read().await.clone()))
}

/// 直链下载后台 worker: 探测是否支持多线程分段, 下载, 失败自动重试
async fn download_worker(
    state: AppState,
    id: String,
    url: String,
    filename: String,
    info: Arc<RwLock<DlTaskInfo>>,
    cancel: CancellationToken,
    seg0: Option<Arc<SegProgress>>,
) {
    let dir = downloads_dir(&state);
    let part_path = dir.join(format!("{id}.part"));
    let final_path = dir.join(&filename);

    // 无预置分段 -> 探测源站是否支持 Range, 大文件自动多线程
    let seg: Option<Arc<SegProgress>> = match seg0 {
        Some(s) => Some(s),
        None => match probe_range(&state.http, &url).await {
            Some(total) => {
                let n = seg_count(total);
                if n > 1 {
                    Some(SegProgress::new(total, n))
                } else {
                    None
                }
            }
            None => None,
        },
    };
    if let Some(s) = &seg {
        let mut inf = info.write().await;
        inf.total = Some(s.total);
        inf.threads = Some(s.n);
        inf.downloaded = s.downloaded();
        inf.state = "downloading".into();
        inf.error = None;
    }
    // 注册分段进度, 供边下边播等待
    if seg.is_some() {
        let mut map = state.downloads.write().await;
        if let Some(t) = map.get_mut(&id) {
            t.seg = seg.clone();
        }
    }

    // 失败自动重试 (最多 4 次, 指数退避); 分段模式每次从各段断点续传
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        let res = match &seg {
            Some(s) => {
                download_segmented(SegmentedDl {
                    state: &state,
                    id: &id,
                    url: &url,
                    part_path: &part_path,
                    final_path: &final_path,
                    seg: s,
                    info: &info,
                    cancel: &cancel,
                })
                .await
            }
            None => {
                let resume_from = tokio::fs::metadata(&part_path)
                    .await
                    .map(|m| m.len())
                    .unwrap_or(0);
                download_once(
                    &state,
                    &id,
                    &url,
                    &part_path,
                    &final_path,
                    resume_from,
                    &cancel,
                )
                .await
            }
        };
        match res {
            Ok(()) => break,
            Err(e) => {
                if cancel.is_cancelled() || attempt >= 4 {
                    warn!(%id, "直链下载失败 (尝试 {attempt} 次): {e:#}");
                    let mut inf = info.write().await;
                    inf.state = "error".into();
                    inf.error = Some(if cancel.is_cancelled() {
                        "已取消".into()
                    } else {
                        format!("{e:#}")
                    });
                    break;
                }
                let wait = 2u64.pow(attempt.min(4));
                warn!(%id, "直链下载出错, {wait}s 后重试 ({attempt}/4): {e:#}");
                tokio::time::sleep(Duration::from_secs(wait)).await;
            }
        }
    }
    // 唤醒播放等待者 (成功/彻底失败都不再等)
    if let Some(s) = seg {
        s.finished.store(true, Ordering::Relaxed);
        s.notify.notify_waiters();
    }
}

/// 探测源站是否支持 Range 分段: 返回文件总大小
/// 探测文件总大小: 先试 Range (还能确认是否支持分段), 不行再试 HEAD 的 Content-Length
async fn probe_total(http: &reqwest::Client, url: &str) -> Option<u64> {
    if let Some(t) = probe_range(http, url).await {
        return Some(t);
    }
    // 兜底: HEAD 取 Content-Length (只能知道大小, 不代表支持 Range)
    let resp = http.head(url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    resp.headers()
        .get(header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse::<u64>()
        .ok()
}

async fn probe_range(http: &reqwest::Client, url: &str) -> Option<u64> {
    let resp = http
        .get(url)
        .header(header::RANGE, "bytes=0-0")
        .send()
        .await
        .ok()?;
    if resp.status() != StatusCode::PARTIAL_CONTENT {
        return None;
    }
    // Content-Range: bytes 0-0/12345
    if let Some(cr) = resp.headers().get(header::CONTENT_RANGE)
        && let Ok(cr) = cr.to_str()
        && let Some(total) = cr.rsplit('/').next().and_then(|s| s.parse::<u64>().ok())
    {
        return Some(total);
    }
    None
}

/// 按文件大小决定分段数: <4MB 单线程, 否则 2~8 线程
fn seg_count(total: u64) -> usize {
    if total < 4 * 1024 * 1024 {
        1
    } else {
        ((total / (8 * 1024 * 1024)).clamp(2, 8)) as usize
    }
}

/// 分段下载的共享上下文 (参数打包, 避免 clippy too_many_arguments)
struct SegmentedDl<'a> {
    state: &'a AppState,
    id: &'a str,
    url: &'a str,
    part_path: &'a PathBuf,
    final_path: &'a PathBuf,
    seg: &'a Arc<SegProgress>,
    info: &'a Arc<RwLock<DlTaskInfo>>,
    cancel: &'a CancellationToken,
}

/// 单个分段的下载任务参数
#[derive(Clone)]
struct SegmentJob {
    http: reqwest::Client,
    url: String,
    part_path: PathBuf,
    from: u64,
    to_exclusive: u64,
    seg: Arc<SegProgress>,
    idx: usize,
    cancel: CancellationToken,
}

/// 多线程分段下载: 每段独立连接顺序下载, 落盘到预分配文件的对应偏移
async fn download_segmented(ctx: SegmentedDl<'_>) -> anyhow::Result<()> {
    let SegmentedDl {
        state,
        id,
        seg,
        info,
        cancel,
        ..
    } = &ctx;
    // 预分配满大小 (磁盘不足这里直接报错, 顺带做空间检查)
    let prev_len = tokio::fs::metadata(ctx.part_path)
        .await
        .map(|m| m.len())
        .unwrap_or(0);
    {
        let f = tokio::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(ctx.part_path)
            .await
            .context("创建下载文件失败")?;
        f.set_len(seg.total).await.context("预分配磁盘空间失败")?;
    }
    if prev_len != seg.total {
        // .part 不是上次预分配的完整文件 (被删/被动过): sidecar 进度不可信, 从头下
        for d in &seg.done {
            d.store(0, Ordering::Relaxed);
        }
        info!(%id, "分段文件长度异常 ({prev_len}), 已重置进度重新下载");
    }

    let mut set = tokio::task::JoinSet::new();
    for i in 0..seg.n {
        let (ss, se) = seg.seg_range(i);
        let from = (ss + seg.done[i].load(Ordering::Relaxed)).min(se);
        if from >= se {
            continue; // 该段已下完 (断点恢复)
        }
        set.spawn(download_one_segment(SegmentJob {
            http: ctx.state.http.clone(),
            url: ctx.url.to_string(),
            part_path: ctx.part_path.clone(),
            from,
            to_exclusive: se,
            seg: (*seg).clone(),
            idx: i,
            cancel: (*cancel).clone(),
        }));
    }

    // 全部段都已下完 (纯断点恢复且已满)
    if set.is_empty() {
        info.write().await.downloaded = seg.total;
        finish_download(state, id, ctx.part_path, ctx.final_path).await?;
        tokio::fs::remove_file(sidecar_path(state, id)).await.ok();
        return Ok(());
    }

    let mut last_report = Instant::now();
    let mut last_sidecar = Instant::now();
    let mut ticker = tokio::time::interval(Duration::from_millis(200));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            r = set.join_next() => {
                match r {
                    Some(Ok(Ok(()))) => {}
                    Some(Ok(Err(e))) => {
                        set.abort_all();
                        while set.join_next().await.is_some() {}
                        return Err(e);
                    }
                    Some(Err(join_err)) => {
                        set.abort_all();
                        while set.join_next().await.is_some() {}
                        anyhow::bail!("分段任务异常退出: {join_err}");
                    }
                    None => break,
                }
            }
            _ = ticker.tick() => {}
        }
        if cancel.is_cancelled() {
            set.abort_all();
            while set.join_next().await.is_some() {}
            anyhow::bail!("cancelled");
        }
        if last_report.elapsed() > Duration::from_millis(500) {
            last_report = Instant::now();
            info.write().await.downloaded = seg.downloaded();
        }
        if last_sidecar.elapsed() > Duration::from_secs(2) {
            last_sidecar = Instant::now();
            let inf = info.read().await;
            write_sidecar(state, id, &inf.url, &inf.filename, seg).await;
        }
    }

    let got = seg.downloaded();
    if got != seg.total {
        anyhow::bail!("分段下载不完整: {got}/{}", seg.total);
    }
    info.write().await.downloaded = seg.total;
    finish_download(state, id, ctx.part_path, ctx.final_path).await?;
    tokio::fs::remove_file(sidecar_path(state, id)).await.ok();
    Ok(())
}

/// 单个分段的下载循环: Range 请求 + 定点写入 + 60s 数据停滞检测
async fn download_one_segment(job: SegmentJob) -> anyhow::Result<()> {
    let SegmentJob {
        http,
        url,
        part_path,
        from,
        to_exclusive,
        seg,
        idx,
        cancel,
    } = job;
    let (ss, _) = seg.seg_range(idx);
    let resp = http
        .get(&url)
        .header(header::RANGE, format!("bytes={from}-{}", to_exclusive - 1))
        .send()
        .await
        .with_context(|| format!("分段 {idx} 请求失败"))?;
    if resp.status() != StatusCode::PARTIAL_CONTENT {
        anyhow::bail!("分段 {idx}: 源站不支持 Range (status {})", resp.status());
    }
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .open(&part_path)
        .await
        .context("打开分段文件失败")?;
    let mut pos = from;
    let mut stream = resp.bytes_stream();
    use futures_util::StreamExt;
    loop {
        if cancel.is_cancelled() {
            anyhow::bail!("cancelled");
        }
        // 60 秒无数据视为停滞, 抛错触发重试
        let chunk = match tokio::time::timeout(Duration::from_secs(60), stream.next()).await {
            Ok(Some(Ok(c))) => c,
            Ok(Some(Err(e))) => anyhow::bail!("分段 {idx} 下载中断: {e}"),
            Ok(None) => break,
            Err(_) => anyhow::bail!("分段 {idx} 数据流停滞超过 60 秒"),
        };
        file.seek(SeekFrom::Start(pos))
            .await
            .context("分段定位失败")?;
        file.write_all(&chunk).await.context("写入分段失败")?;
        pos += chunk.len() as u64;
        seg.done[idx].fetch_add(chunk.len() as u64, Ordering::Relaxed);
        seg.notify.notify_waiters();
    }
    file.flush().await?;
    // 完整性校验: 该段必须下满, 否则整体重试
    let want = to_exclusive - ss;
    let have = seg.done[idx].load(Ordering::Relaxed);
    if have != want {
        anyhow::bail!("分段 {idx} 不完整: {have}/{want}");
    }
    Ok(())
}

async fn download_once(
    state: &AppState,
    id: &str,
    url: &str,
    part_path: &PathBuf,
    final_path: &PathBuf,
    resume_from: u64,
    cancel: &CancellationToken,
) -> anyhow::Result<()> {
    let mut req = state.http.get(url);
    if resume_from > 0 {
        req = req.header(header::RANGE, format!("bytes={resume_from}-"));
    }
    let resp = req.send().await.context("请求直链失败")?;
    let status = resp.status();
    if resume_from > 0 && status == StatusCode::RANGE_NOT_SATISFIABLE {
        // 已经下完 (或服务器不支持续传), 尝试收尾
        finish_download(state, id, part_path, final_path).await?;
        return Ok(());
    }
    if !status.is_success() && status != StatusCode::PARTIAL_CONTENT {
        anyhow::bail!("服务器返回 {status}");
    }
    // 服务器忽略了 Range (返回 200), 则从头开始
    let resume_from = if status == StatusCode::PARTIAL_CONTENT {
        resume_from
    } else {
        0
    };

    let total = resp.content_length().map(|l| l + resume_from);
    {
        let task = state.downloads.read().await;
        if let Some(t) = task.get(id) {
            let mut inf = t.info.write().await;
            inf.total = total;
            inf.downloaded = resume_from;
            inf.state = "downloading".into();
            inf.error = None;
        }
    }

    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(resume_from == 0)
        .open(part_path)
        .await
        .context("创建下载文件失败")?;
    if resume_from > 0 {
        file.seek(SeekFrom::Start(resume_from)).await?;
    }

    let mut downloaded = resume_from;
    let mut stream = resp.bytes_stream();
    let mut last_report = Instant::now();
    use futures_util::StreamExt;
    loop {
        if cancel.is_cancelled() {
            anyhow::bail!("cancelled");
        }
        // 60 秒无数据视为停滞, 抛错触发重试
        let chunk = match tokio::time::timeout(Duration::from_secs(60), stream.next()).await {
            Ok(Some(Ok(c))) => c,
            Ok(Some(Err(e))) => anyhow::bail!("下载中断: {e}"),
            Ok(None) => break,
            Err(_) => anyhow::bail!("数据流停滞超过 60 秒"),
        };
        file.write_all(&chunk).await.context("写入文件失败")?;
        downloaded += chunk.len() as u64;
        if last_report.elapsed() > Duration::from_millis(500) {
            last_report = Instant::now();
            let task = state.downloads.read().await;
            if let Some(t) = task.get(id) {
                t.info.write().await.downloaded = downloaded;
            }
        }
    }
    file.flush().await?;
    drop(file);

    let task = state.downloads.read().await;
    if let Some(t) = task.get(id) {
        t.info.write().await.downloaded = downloaded;
    }
    finish_download(state, id, part_path, final_path).await
}

async fn finish_download(
    state: &AppState,
    id: &str,
    part_path: &PathBuf,
    final_path: &PathBuf,
) -> anyhow::Result<()> {
    if final_path.exists() {
        tokio::fs::remove_file(final_path).await.ok();
    }
    tokio::fs::rename(part_path, final_path)
        .await
        .context("重命名完成文件失败")?;
    let task = state.downloads.read().await;
    if let Some(t) = task.get(id) {
        let mut inf = t.info.write().await;
        inf.state = "done".into();
        inf.error = None;
        inf.downloaded = inf.total.unwrap_or(inf.downloaded);
        inf.disk_file = Some(final_path.clone());
    }
    info!(%id, "直链下载完成: {}", final_path.display());
    Ok(())
}

async fn api_list_downloads(State(state): State<AppState>) -> Json<Vec<DlTaskInfo>> {
    let map = state.downloads.read().await;
    let mut v: Vec<DlTaskInfo> = Vec::with_capacity(map.len());
    for t in map.values() {
        v.push(t.info.read().await.clone());
    }
    v.sort_by(|a, b| b.id.cmp(&a.id));
    Json(v)
}

/// GET /api/sysinfo — CPU 使用率 + 内存使用率 + 数据目录所在磁盘空间
async fn api_sysinfo(State(state): State<AppState>) -> Json<serde_json::Value> {
    let (total, free) = disk_usage(&state.data_dir);
    let (mem_total, mem_avail) = read_meminfo();
    let mem_used = mem_total.saturating_sub(mem_avail);
    Json(serde_json::json!({
        "cpu_percent": state.cpu_percent_x10.load(Ordering::Relaxed) as f64 / 10.0,
        "mem": {
            "total": mem_total,
            "used": mem_used,
            "percent": if mem_total > 0 { mem_used as f64 / mem_total as f64 * 100.0 } else { 0.0 },
        },
        "disk": {
            "total": total,
            "free": free,
            "used": total.saturating_sub(free),
        }
    }))
}

/// 读 /proc/meminfo, 返回 (MemTotal, MemAvailable) 字节数
fn read_meminfo() -> (u64, u64) {
    let mut total = 0u64;
    let mut avail = 0u64;
    if let Ok(content) = std::fs::read_to_string("/proc/meminfo") {
        for line in content.lines() {
            let mut p = line.split_whitespace();
            match p.next() {
                Some("MemTotal:") => {
                    total = p.next().and_then(|v| v.parse::<u64>().ok()).unwrap_or(0) * 1024
                }
                Some("MemAvailable:") => {
                    avail = p.next().and_then(|v| v.parse::<u64>().ok()).unwrap_or(0) * 1024
                }
                _ => {}
            }
            if total > 0 && avail > 0 {
                break;
            }
        }
    }
    (total, avail)
}

/// 读 /proc/stat 第一行, 返回 (总 jiffies, 空闲 jiffies)
fn read_cpu_sample() -> Option<CpuSample> {
    let content = std::fs::read_to_string("/proc/stat").ok()?;
    let line = content.lines().next()?;
    let mut parts = line.split_whitespace();
    if parts.next()? != "cpu" {
        return None;
    }
    let nums: Vec<u64> = parts.filter_map(|s| s.parse().ok()).collect();
    if nums.len() < 4 {
        return None;
    }
    let idle = nums[3] + nums.get(4).copied().unwrap_or(0); // idle + iowait
    let total: u64 = nums.iter().sum();
    Some(CpuSample { total, idle })
}

struct CpuSample {
    total: u64,
    idle: u64,
}

/// 系统保命预留: 磁盘永远留 200MB 给系统, 防止系统因磁盘写满宕机
const SYSTEM_RESERVE: u64 = 200 * 1024 * 1024;

/// 新任务磁盘检查: 已提交未写完的字节 + 新任务大小 不能超过可用空间
/// committed = 各任务 (total - 已下载), 防止多任务超卖磁盘
async fn check_disk_for_new_task(state: &AppState, need: u64, label: &str) -> Result<(), AppErr> {
    let (_, free) = disk_usage(&state.data_dir);
    let committed = committed_bytes(state).await;
    let avail = free
        .saturating_sub(committed)
        .saturating_sub(SYSTEM_RESERVE);
    if need > avail {
        return Err(AppErr::bad_request(format!(
            "磁盘空间不足: {label} 需要 {need}，可用 {avail}（已为其他任务预留 {committed}，系统保留 {reserve}）",
            need = fmt_size(need),
            avail = fmt_size(avail),
            committed = fmt_size(committed),
            reserve = fmt_size(SYSTEM_RESERVE),
        )));
    }
    Ok(())
}

/// 所有进行中任务已提交但还没落盘的字节数
async fn committed_bytes(state: &AppState) -> u64 {
    let mut sum: u64 = 0;
    // 直链下载: total - downloaded
    {
        let map = state.downloads.read().await;
        for t in map.values() {
            let inf = t.info.read().await;
            if inf.state == "downloading"
                && let Some(total) = inf.total
            {
                sum = sum.saturating_add(total.saturating_sub(inf.downloaded));
            }
        }
    }
    // 种子: total_bytes - progress_bytes (未完成的)
    {
        let api = state.api.clone();
        let list = tokio::task::spawn_blocking(move || {
            api.api_torrent_list_ext(ApiTorrentListOpts { with_stats: true })
        })
        .await
        .map(|r| r.torrents)
        .unwrap_or_default();
        for t in list {
            if let Some(st) = t.stats
                && !st.finished
            {
                sum = sum.saturating_add(st.total_bytes.saturating_sub(st.progress_bytes));
            }
        }
    }
    sum
}

/// 从 .torrent 文件字节解析总大小
fn torrent_total_size(bytes: &[u8]) -> Option<u64> {
    let meta = librqbit_core::torrent_metainfo::torrent_from_bytes(bytes).ok()?;
    let info = &meta.info.data;
    if let Some(len) = info.length {
        return Some(len);
    }
    let files = info.files.as_ref()?;
    Some(files.iter().map(|f| f.length).sum())
}

/// 字节数格式化 (给错误信息用)
fn fmt_size(n: u64) -> String {
    const U: &[&str] = &["B", "KB", "MB", "GB", "TB"];
    let mut v = n as f64;
    let mut i = 0;
    while v >= 1024.0 && i < U.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{}{}", n, U[i])
    } else {
        format!("{:.1}{}", v, U[i])
    }
}

#[cfg(unix)]
fn disk_usage(path: &std::path::Path) -> (u64, u64) {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let cpath = match CString::new(path.as_os_str().as_bytes()) {
        Ok(c) => c,
        Err(_) => return (0, 0),
    };
    let mut buf: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(cpath.as_ptr(), &mut buf) } != 0 {
        return (0, 0);
    }
    let bsize = buf.f_bsize as u64;
    (buf.f_blocks as u64 * bsize, buf.f_bavail as u64 * bsize)
}

#[cfg(windows)]
fn disk_usage(path: &std::path::Path) -> (u64, u64) {
    use std::os::windows::ffi::OsStrExt;
    let wide: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let mut free_avail: u64 = 0;
    let mut total: u64 = 0;
    let ok = unsafe {
        GetDiskFreeSpaceExW(
            wide.as_ptr(),
            &mut free_avail as *mut u64 as *mut std::ffi::c_void,
            &mut total as *mut u64 as *mut std::ffi::c_void,
            std::ptr::null_mut(),
        )
    };
    if ok == 0 {
        return (0, 0);
    }
    (total, free_avail)
}

#[cfg(windows)]
#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetDiskFreeSpaceExW(
        lpDirectoryName: *const u16,
        lpFreeBytesAvailableToCaller: *mut std::ffi::c_void,
        lpTotalNumberOfBytes: *mut std::ffi::c_void,
        lpTotalNumberOfFreeBytes: *mut std::ffi::c_void,
    ) -> i32;
}

#[cfg(not(any(unix, windows)))]
fn disk_usage(_path: &std::path::Path) -> (u64, u64) {
    (0, 0)
}

async fn api_delete_download(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<DeleteQuery>,
) -> Result<Json<serde_json::Value>, AppErr> {
    let task = state.downloads.write().await.remove(&id);
    let Some(t) = task else {
        return Err(AppErr::bad_request("下载任务不存在"));
    };
    t.cancel.cancel();
    if q.delete_files {
        // 删成品 (记录的实际路径) + 残留的 .part + 分段 sidecar
        if let Some(p) = t.info.read().await.disk_file.clone() {
            tokio::fs::remove_file(&p).await.ok();
        }
        let part = downloads_dir(&state).join(format!("{id}.part"));
        tokio::fs::remove_file(&part).await.ok();
        tokio::fs::remove_file(sidecar_path(&state, &id)).await.ok();
    }
    Ok(Json(serde_json::json!({"ok": true})))
}

/// 下载中的文件路径: 优先成品, 否则 .part (边下边播)
async fn download_play_path(state: &AppState, id: &str) -> Option<PathBuf> {
    let task = state.downloads.read().await;
    let t = task.get(id)?;
    let inf = t.info.read().await;
    let dir = downloads_dir(state);
    let final_path = dir.join(&inf.filename);
    if final_path.exists() {
        return Some(final_path);
    }
    let part = dir.join(format!("{id}.part"));
    if part.exists() {
        return Some(part);
    }
    None
}

/// 点播已下载/下载中的文件 (支持 Range, 边下边播)
async fn serve_downloaded_file(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<StreamQuery>,
    headers: HeaderMap,
) -> Result<Response, AppErr> {
    // 分段下载中: 缺数据的区间等待而不断 416 (边下边播)
    // 注意: worker 探测完成前 seg 为 None, 此时不能走旧路径
    // (预分配文件是满大小的 0 字节, 旧路径会按文件长度提供数据)
    // downloading: 等分段注册后走等待路径; error: 分段失败也走等待路径
    //   (finished=true, 未就绪区间直接 416, 不把空洞 0 字节当数据播);
    // done/单线程/任务没了: 走旧路径
    let mut seg: Option<Arc<SegProgress>> = None;
    for _ in 0..50 {
        let (s, st) = {
            let map = state.downloads.read().await;
            match map.get(&id) {
                Some(t) => (t.seg.clone(), t.info.read().await.state.clone()),
                None => (None, String::new()),
            }
        };
        match st.as_str() {
            "downloading" => {
                if let Some(s) = s {
                    seg = Some(s);
                    break;
                }
                // worker 还在探测, 继续等
            }
            "error" => {
                seg = s;
                break;
            }
            _ => {
                seg = None;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let path = download_play_path(&state, &id)
        .await
        .ok_or_else(|| AppErr::bad_request("文件不存在或任务已删除"))?;
    if let Some(seg) = seg {
        let mut resp = serve_segmented_range(path, seg, headers)
            .await?
            .into_response();
        // ?download=1: 强制下载到本地
        if q.download.unwrap_or(0) == 1 {
            resp.headers_mut().insert(
                header::CONTENT_DISPOSITION,
                HeaderValue::from_static("attachment"),
            );
        }
        return Ok(resp);
    }
    let mut resp = serve_file_range(path, headers).await?.into_response();
    if q.download.unwrap_or(0) == 1 {
        resp.headers_mut().insert(
            header::CONTENT_DISPOSITION,
            HeaderValue::from_static("attachment"),
        );
    }
    Ok(resp)
}

/// 解析 Range 头 -> (start, end_exclusive|None)
fn parse_range(headers: &HeaderMap) -> Option<(u64, Option<u64>)> {
    headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("bytes="))
        .and_then(|v| v.split_once('-'))
        .and_then(|(s, e)| {
            let start = s.parse::<u64>().ok()?;
            let end = if e.is_empty() {
                None
            } else {
                Some(e.parse::<u64>().ok()?.saturating_add(1))
            };
            Some((start, end))
        })
}

/// 等待区间 [start, end) 落盘, 最多 timeout; 下载彻底结束仍无数据返回 false
async fn wait_for_range(seg: &Arc<SegProgress>, start: u64, end: u64, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if seg.range_ready(start, end) {
            return true;
        }
        if seg.finished.load(Ordering::Relaxed) {
            return seg.range_ready(start, end);
        }
        let now = Instant::now();
        if now >= deadline {
            return false;
        }
        tokio::select! {
            _ = seg.notify.notified() => {}
            _ = tokio::time::sleep(deadline - now) => {}
        }
    }
}

fn content_type_of(path: &PathBuf) -> HeaderValue {
    let mime = mime_guess::from_path(path)
        .first_or_octet_stream()
        .to_string();
    HeaderValue::from_str(&mime).unwrap_or(HeaderValue::from_static("video/mp4"))
}

/// 分段下载中的 Range 播放: 数据未到则等待 (60s), 而不是直接 416
async fn serve_segmented_range(
    path: PathBuf,
    seg: Arc<SegProgress>,
    headers: HeaderMap,
) -> Result<Response, AppErr> {
    let total = seg.total;
    let mut out = HeaderMap::new();
    out.insert("Accept-Ranges", HeaderValue::from_static("bytes"));
    out.insert(header::CONTENT_TYPE, content_type_of(&path));

    let body_stream: Box<dyn tokio::io::AsyncRead + Send + Unpin> = match parse_range(&headers) {
        Some((start, end_opt)) => {
            let end = end_opt.unwrap_or(total);
            if start >= total || end <= start || end > total {
                return Err(AppErr::status(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    "range 超出文件范围",
                ));
            }
            if !wait_for_range(&seg, start, end, Duration::from_secs(60)).await {
                return Err(AppErr::status(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    "请求的数据尚未下载 (等待超时)",
                ));
            }
            let file = tokio::fs::File::open(&path)
                .await
                .map_err(AppErr::from_anyhow)?;
            let mut file = file;
            file.seek(SeekFrom::Start(start))
                .await
                .map_err(AppErr::from_anyhow)?;
            out.insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_str(&(end - start).to_string()).unwrap(),
            );
            out.insert(
                header::CONTENT_RANGE,
                HeaderValue::from_str(&format!("bytes {}-{}/{}", start, end - 1, total)).unwrap(),
            );
            Box::new(tokio::io::AsyncReadExt::take(file, end - start))
        }
        None => {
            // 整文件请求: 只给从头连续可用的前缀 (伪流式, 避免把空洞 0 字节发出去)
            let prefix = seg.contiguous_prefix();
            if prefix == 0 && !wait_for_range(&seg, 0, 1.min(total), Duration::from_secs(60)).await
            {
                return Err(AppErr::status(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    "数据尚未开始下载",
                ));
            }
            let prefix = seg.contiguous_prefix();
            let file = tokio::fs::File::open(&path)
                .await
                .map_err(AppErr::from_anyhow)?;
            out.insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_str(&prefix.to_string()).unwrap(),
            );
            Box::new(tokio::io::AsyncReadExt::take(file, prefix))
        }
    };

    let s = ReaderStream::with_capacity(body_stream, 65536);
    let status = if parse_range(&headers).is_some() {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    Ok((status, (out, Body::from_stream(s))).into_response())
}

/// 通用本地文件 Range 播放
async fn serve_file_range(path: PathBuf, headers: HeaderMap) -> Result<impl IntoResponse, AppErr> {
    let mut file = tokio::fs::File::open(&path)
        .await
        .map_err(AppErr::from_anyhow)?;
    // 每次请求重新 stat, 支持边下边播 (文件在增长)
    let total = tokio::fs::metadata(&path)
        .await
        .map(|m| m.len())
        .unwrap_or(0);

    let mime = mime_guess::from_path(&path)
        .first_or_octet_stream()
        .to_string();
    let mut status = StatusCode::OK;
    let mut out = HeaderMap::new();
    out.insert("Accept-Ranges", HeaderValue::from_static("bytes"));
    out.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(&mime).unwrap_or(HeaderValue::from_static("video/mp4")),
    );

    let range = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("bytes="))
        .and_then(|v| v.split_once('-'))
        .and_then(|(s, e)| {
            let start = s.parse::<u64>().ok()?;
            let end = if e.is_empty() {
                None
            } else {
                Some(e.parse::<u64>().ok()?.saturating_add(1))
            };
            Some((start, end))
        });

    let body_stream: Box<dyn tokio::io::AsyncRead + Send + Unpin> =
        if let Some((start, end)) = range {
            status = StatusCode::PARTIAL_CONTENT;
            if start >= total || end.is_some_and(|e| e <= start || e > total) {
                return Err(AppErr::status(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    "range 超出文件范围",
                ));
            }
            let end = end.unwrap_or(total);
            file.seek(SeekFrom::Start(start))
                .await
                .map_err(AppErr::from_anyhow)?;
            let take = end - start;
            out.insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_str(&take.to_string()).unwrap(),
            );
            out.insert(
                header::CONTENT_RANGE,
                HeaderValue::from_str(&format!("bytes {}-{}/{}", start, end - 1, total)).unwrap(),
            );
            Box::new(tokio::io::AsyncReadExt::take(file, take))
        } else {
            out.insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_str(&total.to_string()).unwrap(),
            );
            Box::new(file)
        };

    let s = ReaderStream::with_capacity(body_stream, 65536);
    Ok((status, (out, Body::from_stream(s))))
}

// ---------- 直链代理播放 ----------

#[derive(Deserialize)]
struct ProxyQuery {
    url: String,
}

/// 直链代理播放: 服务器中转, 解决防盗链 / 跨域, 手机直接播
async fn proxy_play(
    State(state): State<AppState>,
    Query(q): Query<ProxyQuery>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, AppErr> {
    let url = check_url_allowed(&q.url, state.allow_private_ips).await?;
    let mut req = state.http.get(url.clone());
    // 透传 Range / User-Agent / Referer, 尽量骗过防盗链
    if let Some(r) = headers.get(header::RANGE) {
        req = req.header(header::RANGE, r.clone());
    }
    if let Some(ua) = headers.get(header::USER_AGENT) {
        req = req.header(header::USER_AGENT, ua.clone());
    }
    let resp = req.send().await.map_err(|e| {
        // 超时单独提示
        AppErr::from_anyhow(e)
    })?;
    let status = resp.status();
    if !status.is_success() && status != StatusCode::PARTIAL_CONTENT {
        return Err(AppErr::status(
            StatusCode::BAD_GATEWAY,
            format!("源站返回 {status}"),
        ));
    }

    let mut out = HeaderMap::new();
    out.insert("Accept-Ranges", HeaderValue::from_static("bytes"));
    // 透传关键头
    for h in [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
    ] {
        if let Some(v) = resp.headers().get(&h) {
            out.insert(h, v.clone());
        }
    }
    if !out.contains_key(header::CONTENT_TYPE) {
        let mime = mime_guess::from_path(url.split('?').next().unwrap_or(""))
            .first_or_octet_stream()
            .to_string();
        out.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_str(&mime).unwrap_or(HeaderValue::from_static("video/mp4")),
        );
    }

    let stream = resp.bytes_stream();
    Ok((status, (out, Body::from_stream(stream))))
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn fmt_size_units() {
        assert_eq!(fmt_size(0), "0B");
        assert_eq!(fmt_size(512), "512B");
        assert_eq!(fmt_size(1024), "1.0KB");
        assert_eq!(fmt_size(1536 * 1024), "1.5MB");
        assert_eq!(fmt_size(2 * 1024 * 1024 * 1024), "2.0GB");
    }

    #[test]
    fn torrent_total_size_single_file() {
        // 最小单文件 torrent: d4:infod6:lengthi12345e4:name4:test12:piece lengthi16384e6:pieces20:aaaaaaaaaaaaaaaaaaaaee
        let b = b"d4:infod6:lengthi12345e4:name4:test12:piece lengthi16384e6:pieces20:aaaaaaaaaaaaaaaaaaaaee";
        assert_eq!(torrent_total_size(b), Some(12345));
    }

    #[test]
    fn torrent_total_size_multi_file() {
        // 多文件: files=[{length=100},{length=200}] (key 按字典序: files < name)
        let b = b"d4:infod5:filesld6:lengthi100e4:pathl1:aeed6:lengthi200e4:pathl1:beee4:name4:test12:piece lengthi16384e6:pieces20:aaaaaaaaaaaaaaaaaaaaee";
        assert_eq!(torrent_total_size(b), Some(300));
    }

    #[test]
    fn torrent_total_size_invalid() {
        assert_eq!(torrent_total_size(b"not a torrent"), None);
        assert_eq!(torrent_total_size(b""), None);
    }

    #[test]
    fn format_region_combos() {
        assert_eq!(
            format_region(Some("Guangdong"), Some("Shenzhen")),
            "Guangdong · Shenzhen"
        );
        assert_eq!(
            format_region(Some("California"), Some("Los Angeles")),
            "California · Los Angeles"
        );
        assert_eq!(format_region(Some("Guangdong"), None), "Guangdong");
        assert_eq!(format_region(None, Some("Shenzhen")), "Shenzhen");
        assert_eq!(
            format_region(Some("Singapore"), Some("Singapore")),
            "Singapore"
        );
        assert_eq!(format_region(Some("  "), Some("")), "");
        assert_eq!(format_region(None, None), "");
    }

    #[test]
    fn seg_count_thresholds() {
        assert_eq!(seg_count(0), 1);
        assert_eq!(seg_count(4 * 1024 * 1024 - 1), 1);
        assert_eq!(seg_count(4 * 1024 * 1024), 2);
        assert_eq!(seg_count(24 * 1024 * 1024), 3);
        assert_eq!(seg_count(1024 * 1024 * 1024), 8); // 上限 8
    }

    #[test]
    fn range_ready_logic() {
        let seg = SegProgress::new(100, 4); // seg_size = 25
        assert!(!seg.range_ready(0, 10));
        seg.done[0].store(10, Ordering::Relaxed);
        assert!(seg.range_ready(0, 10));
        assert!(!seg.range_ready(0, 11));
        assert!(!seg.range_ready(20, 30)); // 跨段空洞
        seg.done[0].store(25, Ordering::Relaxed);
        seg.done[1].store(5, Ordering::Relaxed);
        assert!(seg.range_ready(20, 30));
        assert!(!seg.range_ready(0, 101)); // 越界
        assert!(!seg.range_ready(50, 50)); // 空区间
        assert_eq!(seg.contiguous_prefix(), 25);
        assert_eq!(seg.downloaded(), 30);
    }

    #[test]
    fn seg_range_covers_total() {
        let seg = SegProgress::new(100, 3); // seg_size = 34, 末段 32
        assert_eq!(seg.seg_range(0), (0, 34));
        assert_eq!(seg.seg_range(1), (34, 68));
        assert_eq!(seg.seg_range(2), (68, 100));
    }
}
