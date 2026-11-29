"""Two sample backends used as forwarding targets."""

from __future__ import annotations

import asyncio
import os
import socket
import threading
import uuid

from fastapi import FastAPI, Request
from pydantic import BaseModel, Field

app = FastAPI(
    title="Sample backend",
    description=(
        "样例后端：`/` 返回自身身份，供转发演练观察命中了哪一台。\n\n"
        "应答延时可用 `DRILL_BACKEND_DELAY` 设置初始值，也可在运行期通过 "
        "`POST /admin/delay` 调整；健康检查不受延时影响。"
    ),
)

BACKEND_NAME = os.environ.get("BACKEND_NAME", socket.gethostname())
BACKEND_ID = os.environ.get("BACKEND_ID", BACKEND_NAME)
BACKEND_COLOR = os.environ.get("BACKEND_COLOR", "blue")

_delay_lock = threading.Lock()


def _initial_delay() -> float:
    try:
        return max(0.0, float(os.environ.get("DRILL_BACKEND_DELAY", "0")))
    except ValueError:
        return 0.0


_response_delay = _initial_delay()


def current_delay() -> float:
    with _delay_lock:
        return _response_delay


def set_delay(value: float) -> float:
    global _response_delay
    with _delay_lock:
        _response_delay = max(0.0, value)
        return _response_delay


class DelayRequest(BaseModel):
    delay_s: float = Field(..., ge=0.0, le=60.0, description="`/` 的应答延时（秒）")


@app.get("/", summary="后端身份（可带延时）")
async def identity(request: Request) -> dict:
    delay = current_delay()
    if delay > 0:
        await asyncio.sleep(delay)
    return {
        "backend": BACKEND_NAME,
        "backend_id": BACKEND_ID,
        "color": BACKEND_COLOR,
        "served_at": uuid.uuid4().hex,
        "client": request.client.host if request.client else None,
        "delay_s": delay,
    }


@app.get("/healthz", summary="健康检查（不受延时影响）")
def healthz() -> dict:
    return {"status": "ok", "backend": BACKEND_NAME}


@app.post("/admin/delay", summary="调整应答延时（运行期生效）", tags=["admin"])
def admin_delay(payload: DelayRequest) -> dict:
    return {"backend": BACKEND_NAME, "delay_s": set_delay(payload.delay_s)}


@app.get("/admin/delay", summary="查看当前应答延时", tags=["admin"])
def get_admin_delay() -> dict:
    return {"backend": BACKEND_NAME, "delay_s": current_delay()}
