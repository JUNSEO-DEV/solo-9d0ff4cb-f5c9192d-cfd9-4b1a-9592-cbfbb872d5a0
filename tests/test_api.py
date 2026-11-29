from __future__ import annotations

import asyncio
import threading
import time

import pytest
from fastapi.testclient import TestClient

import app.main as main


@pytest.fixture()
def client(monkeypatch):
    """Fresh app state per test; outbound forwarding is stubbed (no network)."""
    monkeypatch.setenv("DRILL_QUEUE_TIMEOUT", "0")
    main.service.reset()
    calls: list[str] = []

    async def fake_forward_get(client, address: str, path: str) -> dict:
        calls.append(address)
        return {"status_code": 200, "body": {"backend": address}}

    monkeypatch.setattr(main, "forward_get", fake_forward_get)
    with TestClient(main.app) as test_client:
        test_client.calls = calls
        yield test_client
    main.service.reset()


A = "http://backend-a:9000"
B = "http://backend-b:9000"


def upsert(name: str, *endpoints: tuple[str, bool]) -> dict:
    return {
        "kind": "upsert",
        "slice_name": name,
        "endpoints": [{"address": a, "ready": r} for a, r in endpoints],
    }


def delete(name: str) -> dict:
    return {"kind": "delete", "slice_name": name, "endpoints": []}


def seed(client, *events: dict) -> dict:
    session = client.post("/subscription").json()
    response = client.post(
        f"/subscription/{session['session_id']}/events", json={"events": list(events)}
    )
    assert response.status_code == 200, response.text
    return session


def ready(client) -> list[str]:
    return client.get("/status").json()["ready_addresses"]


def test_same_address_in_two_ready_slices_counts_once(client):
    seed(client, upsert("s1", (A, True), (B, True)), upsert("s2", (A, True)))

    assert ready(client) == [A, B]
    status = client.get("/status").json()
    assert status["address_sources"][A] == ["s1", "s2"]

    hits = [client.get("/").json()["selected"] for _ in range(6)]
    assert hits == [A, B, A, B, A, B]


def test_ready_in_any_slice_keeps_address_serving(client):
    seed(client, upsert("old", (A, True), (B, True)), upsert("new", (A, False)))

    assert ready(client) == [A, B]

    # When the last ready slice drops A, it disappears from rotation.
    session = client.post("/subscription").json()  # conflict: still active
    assert session["detail"]
    status = client.get("/status").json()["active_subscription"]
    client.post(
        f"/subscription/{status['session_id']}/events",
        json={"events": [upsert("old", (A, True))]},
    )
    assert ready(client) == [A]

    client.post(
        f"/subscription/{status['session_id']}/events",
        json={"events": [delete("old")]},
    )
    assert ready(client) == []


def test_no_ready_address_returns_503(client):
    seed(client, upsert("s1", (A, False), (B, False)))

    response = client.get("/")
    assert response.status_code == 503
    assert response.json()["code"] == "no_ready_endpoint"
    assert client.get("/status").json()["counters"]["forward_no_ready"] == 1


def test_forward_returns_selected_backend(client):
    seed(client, upsert("s1", (A, True), (B, True)))

    first = client.get("/").json()
    second = client.get("/").json()

    assert first["selected"] == A
    assert first["rotation_index"] == 0
    assert first["upstream"] == {"backend": A}
    assert second["selected"] == B
    assert client.calls == [A, B]


def test_incremental_upsert_and_delete(client):
    seed(client, upsert("s1", (A, True), (B, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]

    client.post(
        f"/subscription/{session_id}/events",
        json={"events": [delete("s1"), upsert("s2", (B, True), (A, True))]},
    )
    # Ordering is deterministic by slice name then document order, so the
    # replacement slice s2 yields B before A.
    assert ready(client) == [B, A]

    client.post(
        f"/subscription/{session_id}/events",
        json={"events": [delete("s2")]},
    )
    assert ready(client) == []
    assert client.get("/").status_code == 503


def test_relist_keeps_old_table_until_all_batches_arrive(client):
    seed(client, upsert("s1", (A, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    client.delete(f"/subscription/{session_id}")

    start = client.post("/resync", json={"total_batches": 3, "note": "drill"})
    assert start.status_code == 201
    resync_id = start.json()["resync_id"]

    # Out-of-order batches: index 2 first.
    response = client.post(
        f"/resync/{resync_id}/batches",
        json={
            "batch_index": 2,
            "slices": [{"name": "new-c", "endpoints": [{"address": B, "ready": True}]}],
        },
    )
    body = response.json()
    assert body["complete"] is False
    assert body["missing_batches"] == [0, 1]
    assert ready(client) == [A]  # still forwarding on the old table

    client.post(
        f"/resync/{resync_id}/batches",
        json={
            "batch_index": 0,
            "slices": [{"name": "new-a", "endpoints": [{"address": A, "ready": True}]}],
        },
    )
    assert ready(client) == [A]

    final = client.post(
        f"/resync/{resync_id}/batches",
        json={"batch_index": 1, "slices": []},
    ).json()
    assert final["complete"] is True
    assert final["missing_batches"] == []
    assert final["ready_addresses"] == [A, B]
    assert ready(client) == [A, B]
    # All batches are one generation change, not three.
    redispatched = client.get("/status").json()
    assert redispatched["pending_resync"] is None
    assert redispatched["counters"]["resync_committed"] == 1


def test_relist_replaces_table_completely(client):
    seed(client, upsert("old", (A, True), (B, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    client.delete(f"/subscription/{session_id}")

    resync_id = client.post("/resync", json={"total_batches": 1}).json()["resync_id"]
    client.post(
        f"/resync/{resync_id}/batches",
        json={
            "batch_index": 0,
            "slices": [{"name": "only", "endpoints": [{"address": B, "ready": True}]}],
        },
    )

    assert ready(client) == [B]


def test_late_events_from_disconnected_subscription_are_rejected(client):
    session = seed(client, upsert("s1", (A, True)))
    session_id = session["session_id"]
    client.delete(f"/subscription/{session_id}")

    late = client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (B, True))]},
    )
    assert late.status_code == 409
    assert ready(client) == [A]  # unaffected
    assert client.get("/").json()["selected"] == A


def test_incremental_events_are_rejected_while_relist_pending(client):
    seed(client, upsert("s1", (A, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    client.delete(f"/subscription/{session_id}")

    resync_id = client.post("/resync", json={"total_batches": 2}).json()["resync_id"]

    # A stale subscription id from before the disconnect is still refused.
    stale = client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (B, True))]},
    )
    assert stale.status_code == 409

    # Starting a new subscription while staging is also refused.
    assert client.post("/subscription").status_code == 409

    # Aborting keeps the old table.
    abort = client.delete(f"/resync/{resync_id}")
    assert abort.json()["status"] == "aborted"
    assert ready(client) == [A]


def test_duplicate_slice_across_batches_is_rejected(client):
    resync_id = client.post("/resync", json={"total_batches": 2}).json()["resync_id"]
    client.post(
        f"/resync/{resync_id}/batches",
        json={"batch_index": 0, "slices": [{"name": "dup", "endpoints": []}]},
    )
    clash = client.post(
        f"/resync/{resync_id}/batches",
        json={"batch_index": 1, "slices": [{"name": "dup", "endpoints": []}]},
    )
    assert clash.status_code == 409


def test_batch_index_out_of_range_is_400(client):
    resync_id = client.post("/resync", json={"total_batches": 2}).json()["resync_id"]
    response = client.post(
        f"/resync/{resync_id}/batches",
        json={"batch_index": 2, "slices": []},
    )
    assert response.status_code == 400


def test_unknown_ids_are_404(client):
    assert (
        client.post("/resync/nope/batches", json={"batch_index": 0, "slices": []}).status_code
        == 404
    )
    assert client.delete("/subscription/nope").status_code == 404
    assert client.delete("/resync/nope").status_code == 404


def test_validation_rejects_bad_input(client):
    # Same address twice in one slice.
    bad_slice = client.post(
        "/subscription",
    )
    assert bad_slice.status_code == 201
    session_id = bad_slice.json()["session_id"]
    response = client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (A, True), (A, True))]},
    )
    assert response.status_code == 422

    # Unsupported scheme.
    response = client.post(
        f"/subscription/{session_id}/events",
        json={
            "events": [
                {
                    "kind": "upsert",
                    "slice_name": "s1",
                    "endpoints": [{"address": "ftp://x", "ready": True}],
                }
            ]
        },
    )
    assert response.status_code == 422

    # delete with endpoints.
    response = client.post(
        f"/subscription/{session_id}/events",
        json={"events": [{"kind": "delete", "slice_name": "s1", "endpoints": [{"address": A}]}]},
    )
    assert response.status_code == 422


def test_atomic_swap_never_serves_partial_table(client):
    """Hammer selection while a multi-batch re-list commits.

    Every observed selection must be one of the complete old or new tables --
    never a mixture -- and a 503 only when the current table is legitimately
    empty.
    """
    seed(client, upsert("old", (A, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    client.delete(f"/subscription/{session_id}")

    resync_id = client.post("/resync", json={"total_batches": 2}).json()["resync_id"]
    client.post(
        f"/resync/{resync_id}/batches",
        json={
            "batch_index": 0,
            "slices": [{"name": "n1", "endpoints": [{"address": B, "ready": True}]}],
        },
    )

    observed: list[str] = []
    stop = threading.Event()

    def reader() -> None:
        while not stop.is_set():
            status = client.get("/status").json()
            observed.append(tuple(status["ready_addresses"]))

    thread = threading.Thread(target=reader)
    thread.start()
    try:
        client.post(f"/resync/{resync_id}/batches", json={"batch_index": 1, "slices": []})
    finally:
        stop.set()
        thread.join()

    assert all(table in {(), (A,), (B,)} for table in observed)


def test_status_reports_sources_and_counters(client):
    seed(client, upsert("s1", (A, True), (B, True)), upsert("s2", (A, True)))
    client.get("/")
    client.get("/")

    status = client.get("/status").json()
    assert status["address_sources"][A] == ["s1", "s2"]
    assert status["counters"]["forward_ok"] == 2
    assert status["selections"] == {A: 1, B: 1}
    assert status["recent_events"][0]["kind"] == "table_committed"


def test_reset_clears_state(client):
    seed(client, upsert("s1", (A, True)))
    response = client.post("/admin/reset")
    assert response.status_code == 200
    assert ready(client) == []
    assert client.get("/status").json()["active_subscription"] is None


# ------------------------------------------------- forwarding slots / queueing


def test_status_exposes_forwarding_limit_and_slots(client):
    seed(client, upsert("s1", (A, True)))
    client.get("/")

    forwarding = client.get("/status").json()["forwarding"]
    assert forwarding["max_concurrency"] == main.service.limiter.capacity
    assert forwarding["in_flight"] == 0  # returned after the response
    assert forwarding["acquired_total"] == 1
    assert client.get("/status").json()["counters"]["forward_cancelled"] == 0


def test_slow_backend_blocks_forwarding_only_not_updates_or_status(client, monkeypatch):
    """The reported bug: with slots saturated by slow backends, a pending
    incremental update must still be applied and visible in /status."""
    capacity = main.service.limiter.capacity
    seed(client, upsert("demo-slice-a", (A, True), (B, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    started = threading.Event()
    release = threading.Event()
    held = 0

    async def slow_forward_get(client, address: str, path: str) -> dict:
        nonlocal held
        held += 1
        started.set()
        await asyncio.to_thread(release.wait, 10)
        return {"status_code": 200, "body": {"backend": address}}

    monkeypatch.setattr(main, "forward_get", slow_forward_get)

    responses: list = []

    def occupy() -> None:
        responses.append(client.get("/"))

    threads = [threading.Thread(target=occupy) for _ in range(capacity)]
    for thread in threads:
        thread.start()
    assert started.wait(5)
    # Wait until every slot is held by an upstream call.
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if held == capacity:
            break
        time.sleep(0.01)
    assert held == capacity

    try:
        status = client.get("/status").json()
        assert status["forwarding"]["in_flight"] == capacity
        assert status["forwarding"]["max_concurrency"] == capacity

        queued: list = []
        waiter = threading.Thread(target=lambda: queued.append(client.get("/")))
        waiter.start()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if client.get("/status").json()["forwarding"]["waiting"] >= 1:
                break
            time.sleep(0.01)
        assert client.get("/status").json()["forwarding"]["waiting"] == 1

        # Control plane is unaffected while every slot is busy: the incremental
        # update lands and /status shows the new table immediately.
        update = client.post(
            f"/subscription/{session_id}/events",
            json={"events": [upsert("demo-slice-a", (A, True))]},
        )
        assert update.status_code == 200, update.text
        assert update.json()["ready_addresses"] == [A]
        assert client.get("/status").json()["ready_addresses"] == [A]

        release.set()
        for thread in threads:
            thread.join(5)
        waiter.join(5)
        assert len(responses) == capacity
        assert all(response.status_code == 200 for response in responses)
    finally:
        release.set()

    # Queued request was served after the slow ones finished, on the new table.
    assert queued and queued[0].status_code == 200
    assert queued[0].json()["selected"] == A
    status = client.get("/status").json()
    assert status["forwarding"]["in_flight"] == 0
    assert status["forwarding"]["waiting"] == 0
    assert status["counters"]["forward_ok"] == capacity + 1


def test_failed_upstream_returns_its_slot(client, monkeypatch):
    from app.forwarder import UpstreamError

    seed(client, upsert("s1", (A, True)))

    async def failing_forward_get(client, address: str, path: str) -> dict:
        raise UpstreamError(f"timeout calling {address}", status_code=None)

    monkeypatch.setattr(main, "forward_get", failing_forward_get)
    assert client.get("/").status_code == 503
    assert client.get("/status").json()["forwarding"]["in_flight"] == 0

    # A real HTTP error path (502) must also release the slot.
    async def bad_status_forward_get(client, address: str, path: str) -> dict:
        raise UpstreamError("upstream returned HTTP 500", status_code=500)

    monkeypatch.setattr(main, "forward_get", bad_status_forward_get)
    assert client.get("/").status_code == 502
    status = client.get("/status").json()
    assert status["forwarding"]["in_flight"] == 0
    assert status["counters"]["forward_upstream_error"] == 2

    # The slot is usable again after both failures.
    async def ok_forward_get(client, address: str, path: str) -> dict:
        return {"status_code": 200, "body": {"backend": address}}

    monkeypatch.setattr(main, "forward_get", ok_forward_get)
    assert client.get("/").status_code == 200
    assert client.get("/status").json()["counters"]["forward_ok"] == 1


def test_queue_timeout_returns_504_without_leaking_a_slot(client, monkeypatch):
    monkeypatch.setenv("DRILL_QUEUE_TIMEOUT", "0.2")
    capacity = main.service.limiter.capacity
    seed(client, upsert("s1", (A, True)))
    release = threading.Event()
    held = 0
    admitted = threading.Event()

    async def slow_forward_get(client, address: str, path: str) -> dict:
        nonlocal held
        held += 1
        admitted.set()
        await asyncio.to_thread(release.wait, 10)
        return {"status_code": 200, "body": {"backend": address}}

    monkeypatch.setattr(main, "forward_get", slow_forward_get)
    threads = [threading.Thread(target=lambda: client.get("/")) for _ in range(capacity)]
    for thread in threads:
        thread.start()
    assert admitted.wait(5)
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and held < capacity:
            time.sleep(0.01)
        assert held == capacity

        response = client.get("/")
        assert response.status_code == 504
        assert response.json()["code"] == "forward_queue_timeout"

        status = client.get("/status").json()
        assert status["forwarding"]["in_flight"] == capacity
        assert status["forwarding"]["waiting"] == 0

        release.set()
        for thread in threads:
            thread.join(5)
    finally:
        release.set()

    # The timed-out waiter never took a slot, so capacity is intact afterwards.
    status = client.get("/status").json()
    assert status["forwarding"]["in_flight"] == 0
    assert status["forwarding"]["acquired_total"] == capacity
    assert client.get("/").status_code == 200


def test_queued_request_uses_table_current_at_dispatch(client, monkeypatch):
    """Wait for a slot, switch A -> B while queued, then dispatch to B.

    Also checks the other half of the contract: a request already sent to A
    finishes normally even though the table no longer lists A.
    """
    monkeypatch.setenv("DRILL_ADMISSION_DELAY", "0.3")
    capacity = main.service.limiter.capacity
    seed(client, upsert("s1", (A, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]

    # The table has a single address, so every selection is A until it is changed.
    sent_to: list[str] = []

    async def slow_a_forward_get(client, address: str, path: str) -> dict:
        sent_to.append(address)
        await asyncio.sleep(0.5)  # already-dispatched request is slow to finish
        return {"status_code": 200, "body": {"backend": address}}

    monkeypatch.setattr(main, "forward_get", slow_a_forward_get)

    results: list = []

    def occupy() -> None:
        results.append(client.get("/"))

    threads = [threading.Thread(target=occupy) for _ in range(capacity)]
    for thread in threads:
        thread.start()
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        status = client.get("/status").json()
        if status["forwarding"]["in_flight"] == capacity and len(sent_to) == capacity:
            break
        time.sleep(0.01)
    assert client.get("/status").json()["forwarding"]["in_flight"] == capacity
    assert len(sent_to) == capacity and set(sent_to) == {A}

    queued_result: list = []
    waiter = threading.Thread(target=lambda: queued_result.append(client.get("/")))
    waiter.start()
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if client.get("/status").json()["forwarding"]["waiting"] >= 1:
            break
        time.sleep(0.01)
    assert client.get("/status").json()["forwarding"]["waiting"] == 1

    # While the queued request is parked, the table switches A -> B.
    update = client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (B, True))]},
    )
    assert update.status_code == 200
    assert update.json()["ready_addresses"] == [B]

    for thread in threads:
        thread.join(10)
    waiter.join(10)

    # The requests already sent to A completed normally.
    assert len(results) == capacity
    assert all(response.status_code == 200 for response in results)
    assert all(response.json()["selected"] == A for response in results)
    # The request that queued during the switch was dispatched to B.
    assert queued_result[0].status_code == 200
    assert queued_result[0].json()["selected"] == B
    assert queued_result[0].json()["waited_s"] > 0
    assert B in sent_to
