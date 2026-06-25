# 表情包生成系统

Golang + Kafka + Redis + MySQL + Docker + OpenRouter 的异步表情包生成服务。

当前已落地阶段 0 和阶段 1：

- 阶段 0：工程骨架、Docker Compose、MySQL/Redis/Kafka 基础设施、健康检查、迁移表结构。
- 阶段 1：用户注册/登录、创建生成任务、Transactional Outbox、Kafka 异步投递、Worker 消费、OpenRouter/mock 生成、任务状态查询。
- 阶段 2：WebSocket 实时推送、Redis 离线暂存、上线补投、ACK 清理。
- 阶段 3：Kafka Lag / 待处理任务监控、L0-L3 动态降级、系统状态接口、metrics。

后续会继续做压测、Dashboard、故障演练和 Skill 封装。

## 快速启动

复制环境变量：

```bash
cp .env.example .env
```

默认 `OPENROUTER_MOCK=true`，不需要 API Key，也会生成一个 mock SVG 结果，便于验证端到端链路。

启动：

```bash
docker compose up -d --build
```

查看服务：

```bash
docker compose ps
docker compose logs -f api worker
```

健康检查：

```bash
curl http://127.0.0.1:18081/health/live
curl http://127.0.0.1:18081/health/ready
```

## 调用示例

注册：

```bash
curl -sS -X POST http://127.0.0.1:18081/api/v1/auth/register \
  -H 'Content-Type: application/json' \
  -d '{"email":"demo@example.com","password":"DemoPass123"}'
```

登录：

```bash
TOKEN=$(curl -sS -X POST http://127.0.0.1:18081/api/v1/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"email":"demo@example.com","password":"DemoPass123"}' | jq -r .token)
```

创建生成任务：

```bash
TASK_ID=$(curl -sS -X POST http://127.0.0.1:18081/api/v1/memes \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"当 Kafka 积压终于清零，后端同学露出了微笑","style":"互联网梗图"}' | jq -r .task_id)
```

查询任务：

```bash
curl -sS -H "Authorization: Bearer $TOKEN" \
  "http://127.0.0.1:18081/api/v1/memes/$TASK_ID" | jq
```

如果任务成功，响应中的 `result_url` 可直接打开。


### 任务创建幂等

`POST /api/v1/memes` 支持请求幂等，避免前端重复点击、网络重试或 WebSocket/轮询重复刷新造成重复任务：

- 前端会为每次生成请求创建 `request_id`，并同时通过 `Idempotency-Key` 请求头发送。
- 后端在 `meme_tasks.client_request_id` 上按 `user_id + request_id` 建唯一索引。
- 同一用户用同一个 `request_id` 重复提交时，API 返回第一次创建的同一个 `task_id`，响应中 `idempotent=true`。
- 前端历史列表按 `task_id` 合并更新，避免同一任务被轮询和 WebSocket 推送重复显示。

## 使用真实 OpenRouter

默认 `OPENROUTER_MOCK=true`，Worker 会生成本地 SVG，便于离线开发。要启用真实 OpenRouter 图片生成，需要配置 API Key 和图片生成模型：

```dotenv
OPENROUTER_MOCK=false
OPENROUTER_API_KEY=<your-openrouter-api-key>
OPENROUTER_MODEL=google/gemini-3.1-flash-image
```

OpenRouter 当前图片生成接口为 `POST /api/v1/images`，可通过 `GET /api/v1/images/models` 查询账号可用的图片模型。配置完成后重启 API/Worker，再从前端创建任务即可生成真实图片。适配器兼容返回 `url` 或 `b64_json`。

## API

- `POST /api/v1/auth/register`
- `POST /api/v1/auth/login`
- `POST /api/v1/memes`
- `GET /api/v1/memes`
- `GET /api/v1/memes/{task_id}`
- `GET /api/v1/ws?token={jwt}`
- `POST /api/v1/deliveries/{event_id}/ack`
- `GET /api/v1/admin/system-status`
- `GET /health/live`
- `GET /health/ready`
- `GET /metrics`

## WebSocket 推送与离线补投

建立连接：

```text
ws://127.0.0.1:18081/api/v1/ws?token=<JWT>
```

生成完成后，服务端会推送：

```json
{
  "type": "meme.generate.result",
  "event_id": "uuid",
  "task_id": "uuid",
  "user_id": "uuid",
  "status": "SUCCEEDED",
  "result_url": "http://127.0.0.1:18081/assets/example.svg",
  "created_at": "2026-06-24T09:55:57Z"
}
```

客户端收到后调用 ACK：

```bash
curl -sS -X POST "http://127.0.0.1:18081/api/v1/deliveries/$EVENT_ID/ack" \
  -H "Authorization: Bearer $TOKEN"
```

投递规则：

- 用户在线：Dispatcher 直接通过 WebSocket 推送，`delivery_records.status=DELIVERED_ONLINE`。
- 用户离线：Dispatcher 将消息写入 Redis `offline:user:{user_id}`，`delivery_records.status=STORED_OFFLINE`。
- 用户上线：WebSocket 建连后立即读取 Redis 离线队列并补投。
- 客户端 ACK：更新 `delivery_records.status=ACKED`，并从 Redis 离线队列移除对应 `event_id`。

## 核心 Topic

- `meme.generate.request.v1`
- `meme.generate.result.v1`

## 动态降级

API 内置降级控制器会周期性监控：

- Kafka request topic 对 Worker consumer group 的 lag。
- MySQL 中 `QUEUED` / `PENDING` 待处理任务数。
- MySQL 中 `PROCESSING` 处理中任务数。

降级状态保存在 Redis：

```text
degrade:state
```

等级策略：

- `L0`：正常入队。
- `L1`：轻度拥塞，启用用户级在途任务限制。
- `L2`：重度拥塞，更严格的用户级在途任务限制，并简化 prompt/style。
- `L3`：保护模式，普通创建请求直接返回 `503`，避免系统被突发流量压垮。

恢复策略：

- 升级立即生效。
- 降级恢复需要连续两次检测满足更低等级，避免状态抖动。

常用环境变量：

```dotenv
DEGRADE_CHECK_INTERVAL=2s
DEGRADE_L1_LAG=100
DEGRADE_L2_LAG=500
DEGRADE_L3_LAG=1000
DEGRADE_L1_PENDING=20
DEGRADE_L2_PENDING=100
DEGRADE_L3_PENDING=500
DEGRADE_L1_USER_INFLIGHT_LIMIT=3
DEGRADE_L2_USER_INFLIGHT_LIMIT=1
```

查看状态：

```bash
curl -sS -H "Authorization: Bearer $TOKEN" \
  http://127.0.0.1:18081/api/v1/admin/system-status | jq
```

## 可观测性与压测

API 指标：

```bash
curl http://127.0.0.1:18081/metrics
```

Worker 指标：

```bash
curl http://127.0.0.1:18082/metrics
```

启动 Prometheus + Grafana：

```bash
docker compose --profile observability up -d prometheus grafana
```

访问：

- Prometheus: `http://127.0.0.1:9090`
- Grafana: `http://127.0.0.1:3000`
  - 用户名：`admin`
  - 密码：`admin`

压测脚本：

```bash
BASE_URL=http://127.0.0.1:18081 TOTAL=100 CONCURRENCY=10 bash scripts/load_test.sh
```

故障演练脚本：

```bash
BASE_URL=http://127.0.0.1:18081 bash scripts/fault_drill.sh
```


## 前端页面

项目内置一个无需构建的原生 HTML/CSS/JS 前端页面，由 API 服务直接提供：

```text
http://127.0.0.1:18081/
```

页面支持：

- 注册 / 登录
- 创建表情包生成任务
- 轮询任务状态并展示生成结果
- WebSocket 实时接收生成完成事件
- 查看当前降级等级与 Kafka Lag

源码位置：

```text
web/index.html
```

## Skill 封装

项目内置了可复制到其他项目或 Codex skills 目录的 Skill：

```text
skills/meme-generator/
```

核心文件：

- `skills/meme-generator/SKILL.md`
- `skills/meme-generator/references/api-contract.md`
- `skills/meme-generator/scripts/generate_meme.py`

直接调用脚本：

```bash
python3 skills/meme-generator/scripts/generate_meme.py \
  --base-url http://127.0.0.1:18081 \
  --email skill-demo@example.com \
  --password DemoPass123 \
  --prompt "当 Kafka 积压终于清零，后端同学露出了微笑" \
  --style "互联网梗图" \
  --timeout 60 \
  --output work/result.svg
```

如需让 Codex 自动发现，可将目录复制到：

```bash
cp -R skills/meme-generator "${CODEX_HOME:-$HOME/.codex}/skills/"
```

## 当前边界

- 当前 metrics 是轻量文本输出，后续可接入 Prometheus/Grafana。
- Docker Compose 是本地开发/演示环境，不是 Kafka/MySQL/Redis 的生产高可用部署。
- 真实图片生成效果取决于 OpenRouter 账号、模型能力和响应格式。
