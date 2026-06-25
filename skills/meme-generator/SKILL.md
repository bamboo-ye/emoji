---
name: meme-generator
description: Generate meme images through the meme-generator HTTP API. Use when Codex needs to create a meme/sticker/表情包 from a prompt, call an existing deployed meme-generator service, poll asynchronous generation tasks, retrieve result URLs, or integrate this system's meme generation capability into another project without directly using Kafka, Redis, MySQL, or OpenRouter internals.
---

# Meme Generator

## Core workflow

Use the public HTTP API; do not access Kafka, Redis, MySQL, or OpenRouter directly from consuming projects.

1. Confirm or infer the service base URL. Default local URL: `http://127.0.0.1:18081`.
2. Obtain a JWT by registering or logging in.
3. Create a generation task with prompt and optional style.
4. Poll the task until it reaches `SUCCEEDED` or `FAILED`.
5. Return the task status and `result_url`; optionally download the result asset.

For exact endpoints and response shapes, read `references/api-contract.md`.

## Preferred automation

Run `scripts/generate_meme.py` for repeatable calls:

```bash
python3 scripts/generate_meme.py \
  --base-url http://127.0.0.1:18081 \
  --email skill-demo@example.com \
  --password DemoPass123 \
  --prompt "当 Kafka 积压终于清零，后端同学露出了微笑" \
  --style "互联网梗图" \
  --timeout 60
```

Use `--output /path/to/result.svg` or `.png` to download the generated asset when the result URL is reachable.

## Behavior guidance

- Treat `202 Accepted` from task creation as success; generation is asynchronous.
- Respect `503` with `status=DEGRADED` as an overload signal. Report the `degrade_level` and ask the user whether to retry later.
- Prefer polling for project-to-project integrations. Use WebSocket only when the target project needs live user notification.
- Do not log JWTs or WebSocket URLs containing `token=...`.
- If `OPENROUTER_MOCK=true` on the service, generated assets may be mock SVG files; still treat them as valid results for workflow validation.

## Common integration outputs

Return concise structured results to callers:

```json
{
  "task_id": "uuid",
  "status": "SUCCEEDED",
  "result_url": "http://host/assets/task.svg",
  "degrade_level": "L0"
}
```
