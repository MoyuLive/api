# MoyuLive API

Rust 服务负责账号、直播间、推流鉴权、观看凭证、实时弹幕和开播订阅。PostgreSQL 存储账号和直播状态，SRS 负责媒体传输。

```mermaid
flowchart LR
    Host[主播] -->|推流| SRS
    SRS -->|开播、停播和播放回调| API
    Viewer[观众] -->|申请观看凭证| API
    Viewer -->|携带凭证播放| SRS
    Viewer <-->|弹幕与观看人数| API
    API --> PostgreSQL
```

## 启动

准备 Rust stable、PostgreSQL 和 SRS 6。在 Linux 上构建需要 pkg-config 和 OpenSSL 开发包。使用 [config.toml](config.toml) 在本地启动，容器镜像使用 [config.docker.toml](config.docker.toml)。

```sh
cargo run --locked -- --config config.toml
```

服务默认监听 9081 端口，启动时自动执行数据库迁移。空库首次初始化时，在受控环境中开启注册，创建首个账号后按需关闭注册。首个账号为超级管理员，拥有默认直播间。随后公开注册的账号由管理员分配直播间。

| 环境变量 | 用途 |
| --- | --- |
| `STREAM_API_DB__DSN` | PostgreSQL 连接 URL |
| `STREAM_API_USER__ALLOW_REGISTER` | 公开注册开关 |
| `STREAM_API_USER__AUTH_SECRET` | 账号和观看凭证的签名密钥 |
| `STREAM_API_SRS__API_URL`、`STREAM_API_SRS__API_USER`、`STREAM_API_SRS__API_PASSWORD` | SRS 管理接口及认证 |
| `STREAM_API_SRS__CALLBACK_SECRET` | SRS 回调密钥 |
| `STREAM_API_PLAYBACK__PROTOCOLS`、`STREAM_API_PUBLISH__PROTOCOLS` | 逗号分隔的播放和推流协议 |
| `STREAM_API_STORAGE__UPLOAD_DIR` | 封面存储目录，默认 `uploads` |

部署时为签名和回调设置独立密钥，并持久化封面目录。观看人数按播放会话对应的账号或访客身份去重。在线计数和弹幕广播由单个 API 进程维护。

## 检查

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

完整测试使用独立的 PostgreSQL 测试库。将 `YANTUBE_TEST_DATABASE_URL` 指向该库，测试账号需能连接 `postgres` 并创建和删除临时数据库。

```sh
cargo test --locked -- --include-ignored --test-threads=1
```
