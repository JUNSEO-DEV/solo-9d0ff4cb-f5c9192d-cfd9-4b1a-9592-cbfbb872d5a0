"""FastAPI app for the EndpointSlice reshard forwarding drill."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from . import __version__
from .forwarder import UpstreamError, forward_get, make_client
from .schemas import (
    AbortResyncResponse,
    BatchRequest,
    BatchResponse,
    DisconnectResponse,
    EventsRequest,
    EventsResponse,
    ForwardResult,
    ResetRequest,
    ResetResponse,
    ResyncStartRequest,
    ResyncStartResponse,
    StartSubscriptionResponse,
    StatusResponse,
)
from .service import DrillError, RoutingService, parse_initial_slices

DEFAULT_TIMEOUT = float(os.environ.get("DRILL_FORWARD_TIMEOUT", "2.0"))
FORWARD_PATH = os.environ.get("DRILL_FORWARD_PATH", "/")
# Slot count for in-flight upstream calls.  Configurable so a drill can prove
# that a wider limit still bounds concurrency.
FORWARD_CONCURRENCY = int(os.environ.get("DRILL_FORWARD_CONCURRENCY", "4"))

service = RoutingService(forward_concurrency=FORWARD_CONCURRENCY)


def queue_timeout() -> float:
    try:
        return max(0.0, float(os.environ.get("DRILL_QUEUE_TIMEOUT", "0")))
    except ValueError:
        return 0.0


def admission_delay() -> float:
    """Optional drill delay between taking a slot and reading the table."""
    try:
        return max(0.0, float(os.environ.get("DRILL_ADMISSION_DELAY", "0")))
    except ValueError:
        return 0.0


DESCRIPTION = """
用一个 FastAPI 服务演练 Kubernetes 重新分片时的本地转发：

* EndpointSlice 订阅以增量事件（upsert / delete）更新分片表；
* 同一地址出现在多个分片里时，只要任一就绪分片还把它标为就绪，它就能接新请求，
  且轮询里每个地址只算一次；
* 没有任何就绪地址时转发返回 503；
* 订阅断线后可分批提交全量清单，全部批次到齐前照旧用旧表转发，
  到齐后一次性换表；
* 断开的订阅如果迟到提交事件，会被拒绝且不影响转发。

转发名额（`DRILL_FORWARD_CONCURRENCY`，默认 4）只约束转发 `GET /`；
分片更新、`/status`、`/docs` 都不占名额，所以慢后端占满名额时仍可提交
EndpointSlice 增量事件并立刻从 `/status` 查到新表。满额时 `GET /` 先排队，
拿到名额后才按**当时**的表选路；等待期间换表，排队请求会发往新表的目标。
`/status` 的 `forwarding` 字段给出上限、在途、排队数与峰值。
"""


def _seed_from_env() -> None:
    raw = os.environ.get("DRILL_INITIAL_SLICES", "").strip()
    if not raw:
        return
    try:
        slices = parse_initial_slices(raw)
    except ValueError as exc:  # pragma: no cover - config error path
        raise RuntimeError(str(exc)) from exc
    service.seed(slices, source="DRILL_INITIAL_SLICES")


@asynccontextmanager
async def lifespan(app: FastAPI):
    _seed_from_env()
    # A fresh client per event loop; closing it also clears waiters left over
    # from a previous loop so they cannot strand slots in the next one.
    app.state.upstream = make_client(DEFAULT_TIMEOUT)
    try:
        yield
    finally:
        await app.state.upstream.aclose()
        service.limiter.discard_waiters()


app = FastAPI(
    title="EndpointSlice 重分片转发演练",
    version=__version__,
    description=DESCRIPTION,
    lifespan=lifespan,
)


@app.exception_handler(DrillError)
async def _drill_error_handler(_: Request, exc: DrillError) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.detail, "code": exc.code},
    )


# ---------------------------------------------------------------- forwarding


def _selection_response(selection: dict, result: dict) -> dict:
    return {
        "selected": selection["address"],
        "rotation_index": selection["index"],
        "generation": selection["generation"],
        "waited_s": selection["waited_s"],
        "upstream": result["body"],
    }


def _no_ready_response(generation: int) -> JSONResponse:
    return JSONResponse(
        status_code=503,
        content={
            "detail": "no ready endpoint",
            "code": "no_ready_endpoint",
            "generation": generation,
        },
    )


@app.get(
    "/",
    summary="转发 GET 到就绪后端（满额时先排队等名额）",
    tags=["forward"],
    responses={
        200: {"model": ForwardResult, "description": "转发成功，返回后端 JSON"},
        503: {"description": "没有就绪地址（或选中的后端不可用）"},
        502: {"description": "选中的后端返回错误响应"},
        504: {"description": "等待转发名额超时（DRILL_QUEUE_TIMEOUT）"},
    },
)
async def forward(request: Request):
    limiter = service.limiter
    started = asyncio.get_running_loop().time()

    # Wait for a slot before reading the table.  A request that queued while
    # the old table was live is dispatched on whatever table is current when
    # it gets a slot, so a mid-wait switch sends it to the new target.
    timeout = queue_timeout()
    acquired = False
    try:
        if timeout > 0:
            await asyncio.wait_for(limiter.acquire(), timeout)
        else:
            await limiter.acquire()
        acquired = True
    except TimeoutError:
        # ``wait_for`` cancelled the waiter; the limiter removed it from the
        # queue and no slot was handed out, so nothing needs releasing.
        return JSONResponse(
            status_code=504,
            content={
                "detail": "timed out waiting for a forwarding slot",
                "code": "forward_queue_timeout",
                "generation": service.generation,
            },
        )

    try:
        delay = admission_delay()
        if delay > 0:
            # Drill-only: widens the "slot taken, table not yet read" window so
            # the mid-wait table switch can be observed deterministically.
            await asyncio.sleep(delay)

        selection = service.select()
        if selection is None:
            # select() already counted forward_no_ready.
            return _no_ready_response(service.generation)
        selection["waited_s"] = round(asyncio.get_running_loop().time() - started, 3)

        try:
            result = await forward_get(
                request.app.state.upstream, selection["address"], FORWARD_PATH
            )
        except UpstreamError as exc:
            service.record_forward_upstream_error()
            status = 502 if exc.status_code is not None else 503
            return JSONResponse(
                status_code=status,
                content={
                    "detail": str(exc),
                    "code": "upstream_error",
                    "selected": selection["address"],
                    "generation": selection["generation"],
                },
            )

        service.record_forward_ok()
        return _selection_response(selection, result)
    except asyncio.CancelledError:
        # Client went away while this request held a slot; still give it back.
        service.record_forward_cancelled()
        raise
    finally:
        if acquired:
            limiter.release()


# -------------------------------------------------------------- subscription


@app.post(
    "/subscription",
    response_model=StartSubscriptionResponse,
    status_code=201,
    summary="建立分片订阅",
    tags=["subscription"],
    responses={409: {"description": "已有活动订阅或存在待提交全量清单"}},
)
def start_subscription() -> dict:
    session = service.start_subscription()
    return {
        "session_id": session.id,
        "status": "active",
        "generation": service.generation,
    }


@app.post(
    "/subscription/{session_id}/events",
    response_model=EventsResponse,
    summary="提交增量分片事件",
    tags=["subscription"],
    responses={
        409: {"description": "订阅已断开（迟到事件被拒绝）或全量清单待提交"},
        404: {"description": "未知订阅"},
    },
)
def apply_events(session_id: str, payload: EventsRequest) -> dict:
    return service.apply_events(session_id, payload.events)


@app.delete(
    "/subscription/{session_id}",
    response_model=DisconnectResponse,
    summary="断开订阅",
    tags=["subscription"],
    responses={404: {"description": "未知订阅"}},
)
def disconnect(session_id: str) -> dict:
    return service.disconnect(session_id)


# ------------------------------------------------------------------- resync


@app.post(
    "/resync",
    response_model=ResyncStartResponse,
    status_code=201,
    summary="开始一次分批全量重列",
    tags=["resync"],
    responses={409: {"description": "仍有活动订阅或已有待提交的重列"}},
)
def start_resync(payload: ResyncStartRequest) -> dict:
    return service.start_resync(payload.total_batches, payload.note)


@app.post(
    "/resync/{resync_id}/batches",
    response_model=BatchResponse,
    summary="提交一个全量清单批次（可乱序）",
    tags=["resync"],
    responses={
        404: {"description": "未知重列"},
        409: {"description": "分片已在其他批次中出现"},
    },
)
def submit_batch(resync_id: str, payload: BatchRequest) -> dict:
    return service.submit_batch(resync_id, payload.batch_index, payload.slices)


@app.delete(
    "/resync/{resync_id}",
    response_model=AbortResyncResponse,
    summary="放弃未完成的重列，继续用旧表",
    tags=["resync"],
    responses={404: {"description": "未知重列"}},
)
def abort_resync(resync_id: str) -> dict:
    return service.abort_resync(resync_id)


# -------------------------------------------------------------------- admin


@app.get(
    "/status",
    response_model=StatusResponse,
    summary="查看当前分片表、轮询位置与计数",
    tags=["admin"],
)
def status() -> dict:
    return service.status()


@app.post(
    "/admin/reset",
    response_model=ResetResponse,
    summary="清空演练状态（可选直接载入分片）",
    tags=["admin"],
)
def reset(payload: ResetRequest | None = None) -> dict:
    result = service.reset()
    if payload is not None and payload.slices:
        service.seed(payload.slices, source="admin reset")
        result = {
            "generation": service.generation,
            "ready_addresses": list(service.status()["ready_addresses"]),
        }
    return result


@app.get("/healthz", summary="健康检查", tags=["admin"])
def healthz() -> dict:
    return {"status": "ok", "generation": service.generation}
