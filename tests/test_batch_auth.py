"""Exercise API retries without the network, keyring, or the real config file."""

import asyncio
from pathlib import Path
import sys
import time
import unittest
from unittest.mock import Mock, patch

import httpx
import requests

CODE = str(Path(__file__).resolve().parents[1] / "Code")
with patch.object(sys, "path", [CODE, *sys.path]):
    import getNewToken
    import helper
    import helper_async
    import process


class BatchAuthTests(unittest.TestCase):
    def setUp(self):
        self.ui = Mock(skip_excel_export=True)
        self.ui.cancel_requested.return_value = False
        self.headers = {"Authorization": "Bearer old", "apikey": "demo"}
        self.params = dict(base_url="https://example.invalid", headers=self.headers, base_body={},
                           office="DEMO", customers=["C1"], fm="20250101", to="20250101", source_codes=["FRT"])

    def test_two_event_loops_with_concurrent_expiry_share_one_refresh_per_batch(self):
        def renew(_):
            time.sleep(0.02)
            return {"headers": {"Authorization": "Bearer new", "apikey": ""}}

        async def run():
            auth = helper_async.AsyncBatchAuth(self.ui, self.headers)
            async def post(_, *, headers, json):
                self.assertEqual(headers["apikey"], "demo")
                if headers["Authorization"] == "Bearer old":
                    return httpx.Response(401)
                return httpx.Response(200, json=[{"row": 1}])

            client = Mock(post=post)
            async def fetch():
                return await helper_async.fetch_window_adaptive_async(self.ui, client, **self.params, auth=auth)
            self.assertEqual(await asyncio.gather(*(fetch() for _ in range(12))), [[{"row": 1}]] * 12)
            self.assertEqual(await fetch(), [{"row": 1}])

        with patch.object(getNewToken, "updateConfigToken", side_effect=renew) as refresh:
            asyncio.run(run())
            asyncio.run(run())
            self.assertEqual(refresh.call_count, 2)

    def test_rejected_token_stops_batch_even_with_a_full_dispatch_queue(self):
        context = dict(env="STG", base_url="https://example.invalid", headers=self.headers, body={},
                       ofc_cd="DEMO", customers_all=["C1"], ranges=[("20250101", "20250101")] * 200,
                       source_codes=["FRT"], office="DEMO")
        cfg = process._load_runtime_config({"runtime": {"max_concurrency": 2, "min_concurrency": 1}})
        sent = []
        def denied(request):
            sent.append(request.headers["Authorization"])
            return httpx.Response(401, text="private response",
                                  headers={"WWW-Authenticate": 'Bearer error_description="Bad credentials", private-header'})

        async def run():
            client = httpx.AsyncClient(transport=httpx.MockTransport(denied))
            with patch.object(sys, "path", [CODE, *sys.path]), \
                 patch.object(helper_async, "build_async_client", return_value=client), \
                 patch.object(process, "_prepare_run_context", return_value=context), \
                 patch.object(process, "clear_temp_file"), patch.object(process, "_merge_parts_fast") as merge, \
                 patch.object(getNewToken, "updateConfigToken", return_value={"headers": {"Authorization": "Bearer new"}}) as refresh:
                with self.assertRaisesRegex(RuntimeError, "HTTP 401.*Bad credentials") as error:
                    await asyncio.wait_for(process.run_pipeline_async(self.ui, True, 0, cfg), 3)
                self.assertNotIn("private", str(error.exception))
                self.assertEqual(self.ui.report_progress.call_args.args[0]["error_rate"], 100)
                refresh.assert_called_once()
                self.assertEqual(sent.count("Bearer new"), 1)
                merge.assert_not_called()
                self.assertTrue(client.is_closed)
                self.assertEqual(asyncio.all_tasks(), {asyncio.current_task()})
        asyncio.run(run())

    def test_refresh_failure_is_not_retried_by_waiters(self):
        auth = getNewToken.BatchAuth(self.ui, self.headers)
        sent = auth.snapshot()
        with patch.object(getNewToken, "updateConfigToken", return_value=None) as refresh:
            for _ in range(3):
                with self.assertRaisesRegex(RuntimeError, "401"):
                    auth.refresh(sent)
            refresh.assert_called_once()

    def test_threaded_401_is_handled_despite_falsey_requests_response(self):
        denied = requests.Response()
        denied.status_code = 401
        empty = requests.Response()
        empty.status_code = 204
        session = Mock()
        session.post.side_effect = [denied, empty, denied, denied]
        with patch.object(getNewToken, "updateConfigToken", return_value={"headers": {"Authorization": "Bearer new"}}):
            self.assertEqual(helper.fetch_window_adaptive(self.ui, session, **self.params), [])
            self.assertEqual(session.post.call_args.kwargs["headers"]["Authorization"], "Bearer new")
            with self.assertRaisesRegex(RuntimeError, "401"):
                helper.fetch_window_adaptive(self.ui, session, **self.params)

    def test_split_request_does_not_hide_failed_source_or_repeat_successes(self):
        seen = []
        async def post(_, *, headers, json):
            codes = [s["source_code"] for s in json["source_code"]]
            seen.append(codes)
            if len(codes) > 1:
                return httpx.Response(504)
            if codes == ["FRT"]:
                return httpx.Response(200, json=[{"row": 1}])
            return httpx.Response(403)
        self.params["source_codes"] = ["FRT", "MRI"]
        with self.assertRaisesRegex(RuntimeError, "403"):
            asyncio.run(helper_async.fetch_window_adaptive_async(self.ui, Mock(post=post), **self.params))
        self.assertEqual(seen, [["FRT", "MRI"], ["FRT"], ["MRI"]])

    def test_valid_empty_responses_and_terminal_failures(self):
        body = {"fm_inv_issue_date": "20250101", "to_inv_issue_date": "20250101",
                "source_code": [{}], "cust_cd": [{}]}
        for response in (httpx.Response(204), httpx.Response(200, json=[])):
            self.assertEqual(helper.handle_response(response, body, []), [])
        for response in (None, httpx.Response(200, text="invalid"), httpx.Response(429), httpx.Response(503)):
            with self.assertRaises(RuntimeError):
                helper.handle_response(response, body, [])
