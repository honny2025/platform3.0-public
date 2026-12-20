# Platform 3.0 · 让分散的边缘设备主动连回云端

一台 Linux 主机，集中查看 Android 手机与边缘盒子的在线状态、资源曲线和服务日志。设备主动发起连接，文件与控制消息分开传输。

*Self-hosted edge fleet management with a Rust server, a React dashboard and outbound Python agents.*

```mermaid
flowchart LR
    A["Python Agent"] -->|WSS 心跳与指令回执| N["Nginx"]
    A -->|HTTPS 文件| N
    N --> R["Rust 服务端"]
    B["React 控制台"] -->|受控入口| R
    R --> S[("SQLite 持久卷")]
```

## 用 Docker Compose 启动

在 Linux 上准备 Git、Docker Engine、Compose v2、OpenSSL 和 curl。首次运行从源码构建，需要联网。以下命令适用于新目录。

```bash
git clone https://github.com/honny2025/platform3.0-public.git
cd platform3.0-public
umask 077
if [ ! -e .env ]; then
  cp .env.example .env
  sed -i "s/^EDGE_SERVER__TOKEN=$/EDGE_SERVER__TOKEN=$(openssl rand -hex 32)/" .env
fi
docker compose config -q
docker compose up -d --build --wait platform
curl -fsS http://127.0.0.1:8000/api/v1/system/ready
```

打开 [本机控制台](http://127.0.0.1:8000)，用本机生成的令牌登录。停止服务用 `docker compose stop platform`。首次启动没有节点数据。

## 接入第一台设备

1. 在可信入口配置 TLS，设置 `EDGE_SERVER__PUBLIC_BASE_URL` 为你的 HTTPS origin。保持管理接口仅供授权人员访问。
2. 参考 [Nginx 中继配置](deploy/relay-v1.nginx.conf)，为文件 API 另行配置 HTTPS 转发。
3. 在[设备 Agent](source/mobile/node-agent/)的配置中设置 `relay_url` 为 `wss://platform.example/relay/v1/agent`，将示例域名换成自己的域名。使用独立设备凭据。
4. 检查节点注册、心跳、指令回执和小文件摘要，再做断线重连测试。公网和真机表现需要在自己的环境中验证。

[服务端源码](source/platform/server-rust/) · [控制台源码](source/platform/web/) · [容器构建](Dockerfile)

## 系列项目

[1.0 局域网集群](https://github.com/honny2025/platform1.0-public) · [2.0 模型评测](https://github.com/honny2025/platform-2.0-public) · [3.0 云端管理](https://github.com/honny2025/platform3.0-public)

本仓库为独立源码版。请勿提交本地配置、密钥、设备记录或未脱敏日志。欢迎通过 Issues 分享可复现的测试步骤。

[MIT License](source/LICENSE)
