"""HTTP forwarding to the selected sample backend."""

from __future__ import annotations

import json

import httpx


class UpstreamError(Exception):
    """The selected backend could not be reached or returned a failure."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


def make_client(timeout: float) -> httpx.AsyncClient:
    """Async client shared by the forwarding path.

    Redirects are deliberately not followed: the drill cares about the selected
    backend's own answer, not about where it might redirect.
    """

    return httpx.AsyncClient(timeout=timeout, follow_redirects=False)


def parse_upstream(response: httpx.Response) -> dict:
    """Turn one upstream response into the drill's forwarding result."""

    url = str(response.request.url)
    if response.status_code != 200:
        raise UpstreamError(
            f"upstream {url} returned HTTP {response.status_code}",
            status_code=response.status_code,
        )
    try:
        body = response.json()
    except (json.JSONDecodeError, ValueError) as exc:
        raise UpstreamError(f"upstream {url} did not return JSON") from exc
    if not isinstance(body, dict):
        raise UpstreamError(f"upstream {url} returned a non-object JSON body")
    return {"status_code": response.status_code, "body": body}


async def forward_get(client: httpx.AsyncClient, address: str, path: str) -> dict:
    """GET ``path`` on the backend ``address`` and return its JSON body.

    The backend address is treated as a base URL (e.g. ``http://backend-a:9000``)
    so the same table format works locally and inside compose.
    """

    url = address.rstrip("/") + "/" + path.lstrip("/")
    try:
        response = await client.get(url)
    except httpx.TimeoutException as exc:
        raise UpstreamError(f"timeout calling {url}") from exc
    except httpx.HTTPError as exc:
        raise UpstreamError(f"transport error calling {url}: {exc}") from exc
    return parse_upstream(response)
