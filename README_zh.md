# openwebui-antigravity-bridge

[English README](./README.md)

将 **Antigravity CLI（`agy`）** 接入 **Open WebUI** 的异步流式桥接方案：支持**逐字流式输出**、**可折叠原生工作流/工具卡片**、**顶部实时中文状态提示**、**按对话自动多轮续聊**，并彻底解决 **Open WebUI 页面假死无响应** 问题。

---

## 为什么做这个项目？

把 `agy -p` 这类命令行 Agent 直接用普通 Pipe 接进 Open WebUI，通常会遇到三个非常影响体验的坑：

1. **发一条消息，整个 Open WebUI 页面卡死无响应**
   Open WebUI 源码（`open_webui/functions.py`）里的 `execute_pipe()` 在遇到同步 `def pipe()` 时，会**直接在 FastAPI/uvicorn 的主 `asyncio` 事件循环里同步执行**。如果管道里用同步 `requests.post()` 阻塞等待几分钟，整个 Open WebUI 后端会被完全锁死。
2. **干等结果、没有流式输出**
   长任务动辄运行几分钟，既看不到任何进度，也容易触发反向代理（Nginx / Cloudflare / Tailscale）空闲超时断连。
3. **看不到 Agent 的工作流**
   命令跑了什么、读改了哪些文件、调了哪些 MCP 工具或子代理，在最终回复出来前全是黑盒。

### 本项目的解决方案

- **纯异步 Open WebUI 管道（`openwebui/antigravity_pipe.py`）**：使用 `async def pipe()` + `httpx.AsyncClient` + `starlette.responses.StreamingResponse`，彻底告别事件循环阻塞；同时自动忽略 Open WebUI 的标题/标签/追问后台任务。
- **实时 SSE 桥接服务（`bridge/agy_webui_bridge.py`）**：直接调用官方未修改的 `agy -p --output-format stream-json`，将 `init`、`step_update`、`text_delta`、`tool_info`、`subagent_info`、`result` 事件按行实时转成 SSE，并每 5 秒发送心跳保活。
- **复用 Open WebUI 原生工作流 UI**：将事件映射为 Open WebUI 内置的 Responses API 流事件（`response.output_text.delta` + 成对的 `function_call`/`function_call_output` 可折叠卡片 + `__event_emitter__` 实时状态栏），无需修改 Open WebUI 前端源码。
- **三种开箱即用的执行后端**：
  - `local`（默认，纯标准库零依赖）：直接在本机/同容器内执行 `agy`；
  - `docker`（纯标准库零依赖）：通过本机 `docker exec` 调用独立 `agy` 容器；
  - `ssh-docker`（需安装 `paramiko`）：通过 SSH 跳板在宿主机执行 `docker exec`（适合 NAS 或无 Docker socket 的隔离容器环境）。

---

## 架构概览

```text
Open WebUI 浏览器界面
   │  (SSE 流式正文 + 可折叠工具卡片 + 实时状态栏，页面全程流畅不卡顿)
   ▼
Open WebUI Pipe (openwebui/antigravity_pipe.py)
   │  async httpx.AsyncClient -> POST /chat/stream (Bearer 鉴权)
   ▼
桥接服务 (bridge/agy_webui_bridge.py)
   │  并发信号量（默认 1=单飞串行排队）+ chat_id <-> conversation_id 持久化映射
   │  执行后端: local | docker | ssh-docker
   ▼
官方 Antigravity CLI (`agy -p --output-format stream-json`)
```

---

## 快速开始

### 1. 启动桥接服务

#### 方式 A：本机直跑 `agy`（`AGY_EXECUTOR=local`，零第三方依赖）

```bash
export AGY_BRIDGE_TOKEN="换成你自己的随机密钥"
export AGY_EXECUTOR="local"
export AGY_WORKDIR="/path/to/workspace"

python3 bridge/agy_webui_bridge.py --host 127.0.0.1 --port 8771
```

#### 方式 B：调用本机 Docker 容器内的 `agy`（`AGY_EXECUTOR=docker`，零第三方依赖）

```bash
export AGY_BRIDGE_TOKEN="换成你自己的随机密钥"
export AGY_EXECUTOR="docker"
export AGY_DOCKER_CONTAINER="agy-agent"
export AGY_WORKDIR="/workspace"
export AGY_HOME="/home/nonroot"

python3 bridge/agy_webui_bridge.py --host 0.0.0.0 --port 8771
```

#### 方式 C：通过 SSH 调用远端/宿主机 Docker 容器（`AGY_EXECUTOR=ssh-docker`）

```bash
pip install -r requirements.txt  # 仅此模式需要安装 paramiko
cp .env.example .env
# 编辑 .env，设置 AGY_EXECUTOR=ssh-docker 与 AGY_SSH_* 参数
set -a && source .env && set +a

python3 bridge/agy_webui_bridge.py --host 0.0.0.0 --port 8771
```

检查健康状态：

```bash
curl -s http://127.0.0.1:8771/health
```

### 2. 在 Open WebUI 安装管道（Pipe）

1. 打开 Open WebUI → **管理员面板 → 函数（Functions）→ `+` 新建函数**。
2. 将 [`openwebui/antigravity_pipe.py`](./openwebui/antigravity_pipe.py) 的内容完整粘贴并保存。
3. 启用该函数，点击右侧 **Valves（齿轮图标）** 填写配置：
   - `base_url`：Open WebUI 容器可访问的桥接地址（例如 `http://host.docker.internal:8771` 或同网络容器名 `http://agy-bridge:8771`）。
   - `api_key`：与桥接的 `AGY_BRIDGE_TOKEN` 保持一致。
   - `models`：逗号分隔的模型 ID 列表（默认 `gemini-4-hydrogen,gemini-4-neon`）。
   - `show_workflow`：`true` 显示可折叠工具调用工作流卡片。
   - `ui_language`：状态栏语言，支持 `zh`（中文）或 `en`（英文）。
4. 新建对话，选择对应 Antigravity 模型即可体验实时流式输出与工作流展示。

### 斜杠指令与额度查询

- `/usage` 或 `/额度`：随时查询 5 小时及周剩余额度（不占用对话单飞队列）。
- **通用 `agy` 指令透传（`//<指令>` 或 `/agy <指令>`）**：Open WebUI 浏览器前端会拦截少数自带斜杠指令（如 `/compact`、`/status`、`/fork`）。在任意 `agy` 指令前多加一个 `/`（例如 `//compact`、`//status`、`//fork`），或写成 `/agy <指令>`（如 `/agy compact`），即可绕过前端拦截把 `/<指令>` 原样透传给 `agy`；其余未被 Open WebUI 拦截的指令（如 `/plan`、`/grill-me`、自定义技能等）可直接单斜杠输入。

---

## 常见问题：为什么两个对话同时发消息，第二个会“正在排队”？

这不是 Open WebUI 的限制，而是桥接服务默认开启了**单飞锁（`AGY_MAX_CONCURRENCY=1`）**：
- 默认同一时间只允许 1 个 `agy` 任务执行，第二个请求会自动排队等待（最多 `AGY_LOCK_WAIT` 秒，默认 120s），且排队期间 Open WebUI 页面完全不会卡死。
- 这么做主要是为了避免同一账号并发触发风控，以及避免多个 Agent 同时修改同一个 `/workspace` 目录或撑爆容器内存。
- 如果你清楚风险并需要并发，可通过环境变量调高 `AGY_MAX_CONCURRENCY`（例如 `2`）。

---

## 安全与合规声明

- 本项目定位为**个人自托管的本地 CLI 桥接工具**：直接调用官方原版 `agy` CLI，使用你自己的本机登录态，**不提取、不复制、不转发 OAuth Token**，也不用于多租户反代或公网分发。
- 切勿将 8771 端口直接暴露到公网；请始终监听在 `127.0.0.1` 或 Docker 内部网络，并配置高强度 `AGY_BRIDGE_TOKEN`。

---

## 运行测试

```bash
python3 -m unittest discover -s tests -v
```

---

## 开源协议

[MIT License](./LICENSE)
