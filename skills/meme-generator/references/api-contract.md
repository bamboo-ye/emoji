# Meme Generator API Contract

Base URL defaults to `http://127.0.0.1:18081`.

## Auth

### Register

`POST /api/v1/auth/register`

Request:

```json
{
  "email": "demo@example.com",
  "password": "DemoPass123"
}
```

Response `201`:

```json
{
  "token": "jwt",
  "user": {
    "id": "uuid",
    "email": "demo@example.com"
  }
}
```

### Login

`POST /api/v1/auth/login`

Request:

```json
{
  "email": "demo@example.com",
  "password": "DemoPass123"
}
```

Response `200`: same shape as register.

## Meme generation

### Create task

`POST /api/v1/memes`

Headers:

```text
Authorization: Bearer <token>
Content-Type: application/json
```

Request:

```json
{
  "prompt": "表情包内容描述",
  "style": "互联网梗图"
}
```

Response `202`:

```json
{
  "task_id": "uuid",
  "status": "QUEUED",
  "degrade_level": "L0",
  "degrade_reason": "system_normal",
  "estimated_wait_seconds": 15
}
```

Overload response `503`:

```json
{
  "error": "system overloaded, please retry later",
  "status": "DEGRADED",
  "degrade_level": "L3",
  "reason": "kafka_lag=1000"
}
```

### Get task

`GET /api/v1/memes/{task_id}`

Response `200`:

```json
{
  "id": "uuid",
  "status": "SUCCEEDED",
  "result_url": "http://127.0.0.1:18081/assets/task.svg",
  "degrade_level": "L0",
  "error_message": ""
}
```

Terminal statuses:

- `SUCCEEDED`
- `FAILED`
- `DEGRADED`
- `CANCELLED`

Non-terminal statuses:

- `PENDING`
- `QUEUED`
- `PROCESSING`

### List tasks

`GET /api/v1/memes`

Returns latest tasks for the authenticated user.

## Optional real-time delivery

### WebSocket

`GET /api/v1/ws?token=<jwt>`

Message:

```json
{
  "type": "meme.generate.result",
  "event_id": "uuid",
  "task_id": "uuid",
  "user_id": "uuid",
  "status": "SUCCEEDED",
  "result_url": "http://127.0.0.1:18081/assets/task.svg",
  "created_at": "2026-06-24T09:55:57Z"
}
```

### ACK

`POST /api/v1/deliveries/{event_id}/ack`

Response:

```json
{
  "event_id": "uuid",
  "status": "ACKED"
}
```

## Observability

- `GET /health/live`
- `GET /health/ready`
- `GET /metrics`
- `GET /api/v1/admin/system-status`
