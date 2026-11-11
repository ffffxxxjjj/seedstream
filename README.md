# SeedStream · 种子云播

[![version](https://img.shields.io/badge/version-0.5.1-blue)](https://github.com/ffffxxxjjj/seedstream/releases)

自建 B/S 架构云播服务器：把种子/磁链/视频直链丢给服务器，
手机、电脑浏览器打开网页直接看。不用在任何客户端装 App。

BT 引擎用 [librqbit](https://github.com/ikatson/rqbit)（rqbit 同款 Rust 核心），
边播边下、分片优先级、DHT/Tracker 均为其原生能力。

## 功能

| 功能 | 说明 |
|---|---|
| 🧲 种子/磁链 | 粘贴磁力链接、.torrent 直链、40 位 infohash，或上传 .torrent 文件 |
| ▶️ 边下边播 | 种子按播放顺序优先下载分片，边下边播；BT 入站监听让别人也能连进来（需放行端口，见部署） |
| 🎞 MKV/HEVC 在线播 | 点「播放」自动走播放决策：浏览器能直放的 MP4 直接播；MKV/DTS 等走服务端 **HLS 分片**实时转封装（视频 copy、音频转 AAC，几乎不耗 CPU），iPhone Safari 原生支持；其余浏览器走 hls.js 兜底 |
| 🔗 视频直链播放 | 粘贴 http(s) 视频直链，服务器中转播放（过防盗链/跨域） |
| ⬇️ 直链离线下载 | 服务器后台下载直链文件，**多线程分段**（≥4MB 自动 2~8 线程），断点续传，边下边播 |
| 🌍 节点详情 | 每个种子可看连接节点：方向（入站/出站）、国家国旗、客户端类型、实时上下行速度 |
| 🔐 访问令牌 | `--token` 开启登录鉴权（cookie/Bearer/?token=），公网部署必备 |
| 🛡 SSRF 防护 | 直链默认拒绝内网/回环/云元数据地址；内网 NAS 拉链可用 `--allow-private-ips` 放行 |
| 🔁 失败重试 | 直链下载失败自动重试 4 次（指数退避），每次从断点续传；60 秒数据停滞视为失败触发重试 |
| 📂 文件点选 | 种子文件列表可「只下载这个文件」，随时「全部下载」恢复 |
| ⏯ 断点续播 | 播放进度存浏览器，下次打开自动从上次位置继续 |
| 📱 手机友好 + PWA | 深色影院风、手机优先 UI；可「添加到主屏幕」全屏使用 |
## 快速开始

### 本机运行

```bash
cargo build --release
./target/release/seedstream
# 打开 http://localhost:8080
```

### 参数

```
--bind 0.0.0.0:8080        # 网页监听地址 (默认 0.0.0.0:8080)
--data-dir ./data          # 数据目录：下载文件、BT 会话、HLS 缓存都在这里面
--token <TOKEN>            # 访问令牌；设置后网页/API 需登录 (公网部署必设)
--bt-port 45678            # BT 入站监听端口 (TCP+uTP+DHT 同端口)；0=不监听
                           # 想让别人连进来提速，云厂商安全组必须同时放行 TCP+UDP
--upload-limit-kib 128     # BT 做种上传总限速 (KiB/s，全局合计，默认 128；0=不限速)
--allow-private-ips        # 允许直链指向内网 IP (默认禁止，防 SSRF)
```

也可用环境变量：`SEEDSTREAM_BIND`、`SEEDSTREAM_DATA_DIR`、`SEEDSTREAM_TOKEN`、
`SEEDSTREAM_BT_PORT`、`SEEDSTREAM_UPLOAD_LIMIT_KIB`、`SEEDSTREAM_ALLOW_PRIVATE_IPS`（true/false）。

## 部署到 VPS（Docker Compose，推荐）

镜像基于预编译二进制（`COPY seedstream.bin` 型 Dockerfile），不要求服务器能编译 Rust。

```yaml
services:
  seedstream:
    build: .
    image: seedstream:0.3.0
    container_name: seedstream
    restart: unless-stopped
    mem_limit: 1200m
    ports:
      - "127.0.0.1:8080:8080"      # 只绑本机，由反向代理对外给 HTTPS
      - "45678:45678/tcp"          # BT 入站 (TCP)
      - "45678:45678/udp"          # BT 入站 (UDP：uTP + DHT)
    volumes:
      - /path/to/downloads:/data   # 下载数据目录，放宿主机大盘，不要进每日备份
    environment:
      - RUST_LOG=info
      - SEEDSTREAM_DATA_DIR=/data
      - SEEDSTREAM_BT_PORT=45678
      - SEEDSTREAM_TOKEN=<换成你自己的随机字符串>
```

⚠️ **两个最容易踩的坑（都是实测教训）**：

1. **云安全组要单独放行 45678 的 TCP 和 UDP**。不开入站监听/不放行时只能主动连别人，
   热门种子也会慢到 0.03MB/s 量级；放行后实测 11MB/s+（提速 300 多倍）。
2. **`/data` 数据目录别进每日备份**：电影动不动十几 GB。
   部署配置（compose/.env/源码）只有几百 KB，进备份；数据目录单独放，
   需要时用 `docker-compose` 挂绝对路径即可，迁移=拷配置目录+改挂载。

前面套一层反向代理（OpenResty/Caddy/Nginx 均可）加 HTTPS，再加访问令牌——这是你的私人影院。

## 使用

1. 浏览器打开站点，输入令牌登录
2. **种子页签**：粘贴磁链/种子直链/infohash，或上传 .torrent → 添加下载 → 卡片上点「播放」
3. 播放自动选路：MP4 友好格式直链播；MKV/HEVC/DTS 实时转 HLS 分片播
   （HLS 是滑动窗口：可回看最近约 30 分钟，向前拖动；未下载完的非常规格式会提示等下完再播）
4. 点节点数可展开连接详情（国旗/方向/实时速度）
5. **直链页签**：粘贴视频直链 → 「直接播放」立即看，或「离线下载」存服务器慢慢看
6. 实在播不了的冷门编码，页面给了原始流直链，可复制到 VLC/nPlayer 打开

## API

鉴权：除 `/`、`/health` 外均需登录（cookie 或 `Authorization: Bearer`）。`{id}` 为种子/任务序号。

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/` | 网页 UI |
| POST | `/api/torrents` | `{"url": "磁链/种子直链/infohash"}` 添加种子 |
| POST | `/api/torrents/upload` | multipart 上传 .torrent |
| GET | `/api/torrents` | 种子列表（含进度/速度/文件） |
| GET | `/api/torrents/{id}/peers` | 连接节点：方向、国旗、客户端、实时上下行速度 |
| POST | `/api/torrents/{id}/pause` / `/resume` | 暂停 / 继续 |
| POST | `/api/torrents/{id}/only-files` | `{"files": [0,2]}` 只下载指定文件（传全部 id 恢复全下） |
| DELETE | `/api/torrents/{id}?delete_files=true` | 删除（可选删文件） |
| GET | `/play/{id}/{file_id}` | **播放决策**：能直放 → 302 到 `/stream`；需转封装 → 302 到 HLS 播放列表 |
| GET | `/hls/{id}/{file_id}/index.m3u8` | HLS 播放列表（分片在同目录 `seg-*.m4s`，带 Range） |
| GET | `/stream/{id}/{file_id}` | 种子文件 HTTP 播放（Range） |
| POST | `/api/downloads` | `{"url": "直链", "filename": "可选"}` 离线下载 |
| GET | `/api/downloads` | 离线下载列表 |
| DELETE | `/api/downloads/{id}?delete_files=true` | 删除离线任务 |
| GET | `/files/{id}` | 点播已下载/下载中的文件（Range） |
| GET | `/proxy?url=` | 直链中转播放（Range 透传） |
| GET | `/api/sysinfo` | 服务器 CPU/内存/磁盘占用 |
| GET | `/health` | 健康检查（免鉴权） |
| POST | `/api/login` | `{"token": "..."}` 登录，成功后写 cookie |

## 存储与缓存

```
<data-dir>/
├─ downloads/     直链离线下载文件
├─ torrents...    BT 下载文件与会话状态（librqbit 持久化，重启自动恢复做种）
└─ .hls/          HLS 转封装分片缓存：滑动窗口约 30 分钟、同一时刻只保留最近在播的一个，
                  空闲 30 分钟自动清，服务启动时清残留。一般占 4~5 GB，别手动往里放东西
```

删任务时勾「同时删除文件」即可回收空间；平时留意磁盘（服务器根分区吃紧时先清 `.hls`）。

## 架构（一句话版）

Rust 单二进制（axum）= Web UI + REST API + BT 会话 + 直链下载器；
播放靠 ffmpeg 子进程实时转封装成 HLS（镜像内已带 ffmpeg），转封装只做 copy 不耗 CPU。
详细架构见 [docs/开发文档.md](docs/开发文档.md)，部署细则见 [docs/部署.md](docs/部署.md)。

## 开发

```bash
cargo build --release     # 构建
cargo test                # 单元 + 集成测试
```

Node.js 不是依赖（前端是单文件 `frontend/index.html`，原生 JS）。

## 数据来源与许可

- IP 国家识别使用 [DB-IP](https://db-ip.com) 免费版 Country Lite 数据库（2026-10，CC BY 4.0，内嵌于二进制；署名见播放页节点列表）
- BT 引擎 [librqbit](https://github.com/ikatson/rqbit)
- 仅供学习与个人使用，请遵守当地法律法规
