import asyncio
import time

import httpx

from getNewToken import BatchAuth
from helper import handle_response, window_body


def build_async_client(connect_timeout=10.0, read_timeout=120.0):
    timeout = httpx.Timeout(connect=connect_timeout, read=read_timeout, write=read_timeout, pool=read_timeout)
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=50)
    return httpx.AsyncClient(timeout=timeout, limits=limits)


class AsyncBatchAuth(BatchAuth):
    def __init__(self, ui, headers):
        super().__init__(ui, headers)
        self._retry_lock = asyncio.Lock()

    async def ready_headers(self):
        # A late worker must also wait for the first retry to finish.
        async with self._retry_lock:
            return self.snapshot()

    async def retry(self, sent, post, body):
        # One worker tests the new token before other failed requests retry.
        async with self._retry_lock:
            current = self.snapshot()
            if current is sent:
                current = await asyncio.to_thread(self.refresh, sent)
                response = await post(body, current)
                if response is not None and response.status_code == 401:
                    self.rejected(response)
                return current, response
        return current, await post(body, current)


async def fetch_window_adaptive_async(
    self,
    client,
    base_url,
    headers,
    base_body,
    office,
    customers,
    fm,
    to,
    source_codes,
    throttle=None,
    *,
    auth=None,
):
    auth = auth or AsyncBatchAuth(self, headers)
    all_rows = []

    async def post(body, sent):
        started = time.perf_counter()
        try:
            resp = await client.post(base_url, headers=sent, json=body)
        except httpx.RequestError:
            resp = None
        if throttle is not None:
            status = resp.status_code if resp is not None else None
            throttle.record((time.perf_counter() - started) * 1000, status_code=status,
                            is_error=status is None or status in (401, 403))
        return resp

    async def fetch(body, depth=0):
        await asyncio.sleep(0.02)
        sent = await auth.ready_headers()
        resp = await post(body, sent)
        if resp is not None and resp.status_code == 401:
            sent, resp = await auth.retry(sent, post, body)
            if resp is not None and resp.status_code == 401:
                auth.rejected(resp)
        if resp is not None and resp.status_code in (200, 204):
            auth.accepted(sent)

        parts = handle_response(resp, body, all_rows)
        if parts and resp is not None and resp.status_code not in (502, 504):
            await asyncio.sleep(min(8, 0.5 * (2 ** depth)) + 0.2)
        for part in parts:
            await fetch(part, depth + 1)

    await fetch(window_body(base_body, office, customers, fm, to, source_codes))
    return all_rows
