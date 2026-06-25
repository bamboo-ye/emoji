#!/usr/bin/env python3
"""Create and poll a meme-generator task using only the Python standard library."""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path


TERMINAL_STATUSES = {"SUCCEEDED", "FAILED", "DEGRADED", "CANCELLED"}


def request_json(method: str, url: str, body: dict | None = None, token: str | None = None) -> tuple[int, dict]:
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"

    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            payload = resp.read().decode("utf-8")
            return resp.status, json.loads(payload or "{}")
    except urllib.error.HTTPError as exc:
        payload = exc.read().decode("utf-8")
        try:
            parsed = json.loads(payload or "{}")
        except json.JSONDecodeError:
            parsed = {"error": payload}
        return exc.code, parsed


def get_token(base_url: str, email: str, password: str) -> str:
    register_code, register = request_json(
        "POST",
        f"{base_url}/api/v1/auth/register",
        {"email": email, "password": password},
    )
    if register_code in (200, 201) and register.get("token"):
        return register["token"]

    login_code, login = request_json(
        "POST",
        f"{base_url}/api/v1/auth/login",
        {"email": email, "password": password},
    )
    if login_code == 200 and login.get("token"):
        return login["token"]
    raise RuntimeError(f"auth failed: register={register_code}:{register} login={login_code}:{login}")


def download(url: str, output: Path) -> None:
    with urllib.request.urlopen(url, timeout=30) as resp:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_bytes(resp.read())


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate a meme through the meme-generator API.")
    parser.add_argument("--base-url", default="http://127.0.0.1:18081")
    parser.add_argument("--email", required=True)
    parser.add_argument("--password", required=True)
    parser.add_argument("--prompt", required=True)
    parser.add_argument("--style", default="")
    parser.add_argument("--timeout", type=int, default=60)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()

    base_url = args.base_url.rstrip("/")
    token = get_token(base_url, args.email, args.password)

    create_code, create = request_json(
        "POST",
        f"{base_url}/api/v1/memes",
        {"prompt": args.prompt, "style": args.style},
        token,
    )
    if create_code != 202:
        print(json.dumps({"create_status": create_code, "response": create}, ensure_ascii=False), file=sys.stderr)
        return 2

    task_id = create["task_id"]
    deadline = time.time() + args.timeout
    task = create
    while time.time() < deadline:
        code, task = request_json("GET", f"{base_url}/api/v1/memes/{task_id}", token=token)
        if code != 200:
            print(json.dumps({"task_status": code, "response": task}, ensure_ascii=False), file=sys.stderr)
            return 3
        if task.get("status") in TERMINAL_STATUSES:
            break
        time.sleep(args.interval)
    else:
        print(json.dumps({"error": "timeout", "task_id": task_id, "last": task}, ensure_ascii=False), file=sys.stderr)
        return 4

    if task.get("status") == "SUCCEEDED" and args.output and task.get("result_url"):
        download(task["result_url"], args.output)
        task["downloaded_to"] = str(args.output)

    print(json.dumps(task, ensure_ascii=False, indent=2))
    return 0 if task.get("status") == "SUCCEEDED" else 5


if __name__ == "__main__":
    raise SystemExit(main())
