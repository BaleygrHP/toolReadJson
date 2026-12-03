"""Queue, stop, recovery and durable logs with isolated SQLite/artifacts."""

import asyncio
import importlib.util
from pathlib import Path
import shutil
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient


ROOT = Path(__file__).resolve().parents[1]
PAYLOAD = dict(env="TEST", office_code="DEMO", from_date="20260101", to_date="20260131", source_types=["FRT"])


class TestJobManagement(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.base = Path(cls.temp.name)
        shutil.copyfile(ROOT / "app_web.py", cls.base / "app_web.py")
        shutil.copytree(ROOT / "webui", cls.base / "webui")
        sys.path.insert(0, str(ROOT / "Code"))
        spec = importlib.util.spec_from_file_location("_job_management_test_app", cls.base / "app_web.py")
        cls.module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = cls.module
        with patch.object(threading.Thread, "start"):
            spec.loader.exec_module(cls.module)
        cls.client = TestClient(cls.module.app)

    @classmethod
    def tearDownClass(cls):
        cls.client.close()
        sys.path.remove(str(ROOT / "Code"))
        sys.modules.pop("_job_management_test_app", None)
        cls.temp.cleanup()

    def setUp(self):
        self.module.STATE_DB = self.base / f"{self._testMethodName}.db"
        with patch.object(threading.Thread, "start"):
            self.manager = self.module.JobManager()
        self.module.manager = self.manager

    def submit(self):
        return self.manager.submit(dict(PAYLOAD))

    def test_pending_cancel_is_persistent_skipped_by_worker_and_queue_positions_update(self):
        first, second = self.submit(), self.submit()
        self.assertEqual(self.client.get(f"/api/v1/jobs/{second}").json()["queue_position"], 2)
        response = self.client.post(f"/api/v1/jobs/{first}/cancel")
        self.assertEqual(response.json()["status"], "canceled")
        self.assertEqual(self.client.get(f"/api/v1/jobs/{second}").json()["queue_position"], 1)
        with patch.object(self.module.process, "onFuncButtonClick") as pipeline:
            self.manager._execute(first)
            pipeline.assert_not_called()
        stored = {job.job_id: job for job in self.manager._store.load_jobs()}
        self.assertEqual(stored[first].status, "canceled")
        self.assertIsNone(stored[first].started_at)
        self.assertIsNotNone(stored[first].finished_at)

    def test_running_stop_waits_until_pipeline_exits_and_retry_uses_new_id(self):
        job_id = self.submit()
        entered, release = threading.Event(), threading.Event()

        def pipeline(ui, *_):
            entered.set()
            release.wait(5)
            self.assertTrue(ui.cancel_requested())

        with patch.object(self.module.process, "onFuncButtonClick", pipeline):
            worker = threading.Thread(target=self.manager._execute, args=(job_id,))
            worker.start()
            try:
                self.assertTrue(entered.wait(3))
                self.assertEqual(self.client.post(f"/api/v1/jobs/{job_id}/cancel").json()["status"], "canceling")
                self.assertEqual(self.manager.get_job(job_id).status, "canceling")
                self.assertIsNone(self.manager.get_job(job_id).finished_at)
                self.assertEqual(self.client.post(f"/api/v1/jobs/{job_id}/retry").status_code, 409)
            finally:
                release.set()
                worker.join(5)
            self.assertFalse(worker.is_alive())
        self.assertEqual(self.manager.get_job(job_id).status, "canceled")
        self.assertFalse(self.manager.get_job(job_id).case_files)
        retry = self.client.post(f"/api/v1/jobs/{job_id}/retry")
        self.assertEqual(retry.status_code, 200, retry.text)
        self.assertNotEqual(retry.json()["job_id"], job_id)
        new_job = self.manager.get_job(retry.json()["job_id"])
        self.assertEqual(new_job.payload, PAYLOAD)
        self.assertEqual(new_job.status, "pending")

    def test_logs_survive_memory_trim_restart_and_download_without_missing_lines(self):
        job_id = self.submit()
        with patch.object(self.module, "MAX_LOGS_IN_MEMORY", 2):
            for index in range(8):
                self.manager.append_log(job_id, f"line {index}")
        self.assertEqual(len(self.manager.get_job(job_id).logs), 2)
        url = f"/api/v1/jobs/{job_id}/logs"
        result = self.client.get(url).json()
        self.assertEqual(len(result["logs"]), 9)
        self.assertIn("line 0", result["logs"][1])
        self.assertEqual(self.client.get(url, params={"offset": result["next_offset"]}).json()["logs"], [])
        with patch.object(threading.Thread, "start"):
            self.module.manager = self.module.JobManager()
        self.assertEqual(self.client.get(url).json()["logs"], result["logs"])
        download = self.client.get(url + "/download")
        self.assertEqual(download.text.splitlines(), result["logs"])

    def test_log_pagination_has_no_duplicates(self):
        job_id = self.submit()
        with self.manager._store._connect() as conn:
            conn.executemany("INSERT INTO job_logs(job_id, line, created_at) VALUES (?, ?, ?)",
                             [(job_id, f"line {index}", 1) for index in range(550)])
        first = self.client.get(f"/api/v1/jobs/{job_id}/logs").json()
        second = self.client.get(f"/api/v1/jobs/{job_id}/logs?offset={first['next_offset']}").json()
        self.assertTrue(first["has_more"])
        self.assertFalse(second["has_more"])
        self.assertEqual(len(first["logs"] + second["logs"]), 551)
        self.assertEqual(second["logs"][-1], "line 549")

    def test_restart_restores_pending_fifo_and_marks_interrupted_jobs_failed(self):
        first, second, interrupted = self.submit(), self.submit(), self.submit()
        job = self.manager.get_job(interrupted)
        job.status = "running"
        self.manager._store.upsert_job(job)
        with patch.object(threading.Thread, "start"):
            recovered = self.module.JobManager()
        self.assertEqual([recovered._queue.get_nowait(), recovered._queue.get_nowait()], [first, second])
        self.assertTrue(recovered._queue.empty())
        self.assertEqual(recovered.get_job(interrupted).status, "failed")
        self.assertIn("khởi động lại", recovered.get_job(interrupted).error)

    def test_list_includes_active_jobs_even_with_small_history_limit_and_exposes_payload(self):
        first, second, done = self.submit(), self.submit(), self.submit()
        self.manager.get_job(done).status = "succeeded"
        result = self.client.get("/api/v1/jobs?limit=1").json()
        self.assertEqual({job["job_id"] for job in result["items"]}, {first, second, done})
        self.assertEqual(result["summary"]["pending"], 2)
        self.assertEqual(result["items"][0]["payload"], PAYLOAD)

    def test_invalid_transitions_and_missing_job_are_rejected(self):
        for suffix in ["", "/logs", "/logs/download"]:
            self.assertEqual(self.client.get("/api/v1/jobs/absent" + suffix).status_code, 404)
        for action in ["cancel", "retry"]:
            self.assertEqual(self.client.post("/api/v1/jobs/absent/" + action).status_code, 404)
        job_id = self.submit()
        self.assertEqual(self.client.post(f"/api/v1/jobs/{job_id}/retry").status_code, 409)
        self.manager.get_job(job_id).status = "succeeded"
        self.assertEqual(self.client.post(f"/api/v1/jobs/{job_id}/cancel").status_code, 409)

    def test_empty_success_does_not_reuse_an_old_workbook(self):
        job_id = self.submit()
        old_file = self.base / "output_DEMO_TEST_20200101.xlsx"
        old_file.write_bytes(b"unrelated prior workbook")
        with patch.object(self.module.process, "onFuncButtonClick"):
            self.manager._execute(job_id)
        job = self.manager.get_job(job_id)
        self.assertEqual(job.status, "succeeded", job.error)
        self.assertIsNone(job.output_file)
        self.assertEqual(self.manager.ensure_result_cache(job_id)["sheets"], [])
        self.assertIn("hoàn tất", job.logs[-1])

    def test_cache_preparation_stays_running_and_cancel_does_not_publish_results(self):
        job_id = self.submit()
        original = self.manager.ensure_result_cache

        def build_cache(identifier, **kwargs):
            self.assertEqual(self.manager.get_job(identifier).status, "running")
            meta = original(identifier, **kwargs)
            self.manager.cancel(identifier)
            return meta

        with patch.object(self.module.process, "onFuncButtonClick"), \
             patch.object(self.manager, "ensure_result_cache", side_effect=build_cache):
            self.manager._execute(job_id)
        self.assertEqual(self.manager.get_job(job_id).status, "canceled")
        self.assertEqual(self.client.get(f"/api/v1/jobs/{job_id}/sheets").status_code, 409)

    def test_pipeline_errors_are_failed_and_persisted(self):
        job_id = self.submit()
        with patch.object(self.module.process, "onFuncButtonClick", side_effect=RuntimeError("Demo pipeline failure")):
            self.manager._execute(job_id)
        self.assertEqual(self.manager.get_job(job_id).status, "failed")
        self.assertEqual(self.client.get(f"/api/v1/jobs/{job_id}").json()["error"], "Demo pipeline failure")
        logs = self.client.get(f"/api/v1/jobs/{job_id}/logs").json()["logs"]
        self.assertIn("Demo pipeline failure", logs[-1])

    def test_async_stop_cancels_inflight_requests_and_joins_children(self):
        import helper_async
        import process

        class UI:
            stop = False

            def cancel_requested(self):
                return self.stop

        ui = UI()
        finished = []

        class Client:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *_):
                finished.append("client closed")

        async def fetch(*_, **__):
            ui.stop = True
            try:
                await asyncio.sleep(10)
            finally:
                finished.append("request canceled")

        context = dict(env="TEST", base_url="unused", headers={}, body={}, ofc_cd="DEMO",
                       customers_all=["C1"], ranges=[("20260101", "20260131")], source_codes=["FRT"], office="DEMO")

        async def run():
            with self.assertRaises(self.module.PipelineCancelled):
                await asyncio.wait_for(process._run_async_with_cancellation(ui, True, 0, process._load_runtime_config({})), 3)
            remaining = [task for task in asyncio.all_tasks() if task is not asyncio.current_task() and not task.done()]
            self.assertEqual(remaining, [])

        with patch.object(process, "_prepare_run_context", return_value=context), \
             patch.object(process, "clear_temp_file"), \
             patch.object(helper_async, "build_async_client", return_value=Client()), \
             patch.object(helper_async, "fetch_window_adaptive_async", fetch):
            asyncio.run(run())
        self.assertEqual(finished, ["request canceled", "client closed"])


if __name__ == "__main__":
    unittest.main()
