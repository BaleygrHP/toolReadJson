"""Queue, stop, recovery and durable logs with isolated SQLite/artifacts."""

import asyncio
from contextlib import chdir
import importlib.util
import json
from pathlib import Path
import shutil
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient
import pandas as pd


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

    def test_tagged_customer_file_flows_through_queue_retry_and_request(self):
        import helper
        import secret_provider

        folder = self.base / "ofc_cd" / "test"
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "ANRBB.txt").write_text("OTHER", encoding="utf-8")
        name = "ANRBB_Nhóm_A.txt"
        (folder / name).write_text("\ufeff C2 \nC1\n\n C2\n", encoding="utf-8")
        config = {"envData": dict.fromkeys(["API_HOME_TEST", "API_HOME_STG", "URL_DATA", "URL_DATA_STG"], "mock"),
                  "body": {}, "headers": {}}
        (self.base / "config.json").write_text(json.dumps(config), encoding="utf-8")
        meta = self.client.get("/api/v1/meta/options").json()["customer_files"]["TEST"]
        item = next(row for row in meta if row["filename"] == name)
        self.assertEqual(item, dict(filename=name, office_code="ANRBB", customer_count=2, duplicate_count=1))
        self.assertNotIn("C2", json.dumps(meta))
        req = dict(PAYLOAD, office_code="ANRBB", customer_file=name, customer_count=2)
        job_id = self.client.post("/api/v1/jobs", json=req).json()["job_id"]
        self.manager.cancel(job_id)
        retry_id = self.manager.retry(job_id)
        payload = self.manager.get_job(retry_id).payload
        self.assertEqual(payload, req)
        ui = self.module._BridgeUI(payload, self.manager, retry_id)
        with chdir(self.base), patch.object(secret_provider, "apply_secrets_to_headers", side_effect=lambda c, e, h: h):
            ctx = self.module.process._prepare_run_context(ui)
        self.assertEqual(ctx["customers_all"], ["C2", "C1"])
        self.assertEqual(ctx["body"]["ofc_cd"], "ANRBB")
        body = helper.window_body(ctx["body"], ctx["office"], ctx["customers_all"], *ctx["ranges"][0], ctx["source_codes"])
        self.assertEqual(body["ofc_cd"], "ANRBB")
        self.assertEqual(body["cust_cd"], [{"cust_cd": "C2"}, {"cust_cd": "C1"}])
        (folder / name).write_text("C3", encoding="utf-8")
        with chdir(self.base), self.assertRaisesRegex(ValueError, "Số customer"):
            self.module.process._prepare_run_context(ui)

    def test_customer_file_selection_validates_env_office_and_count(self):
        folder = self.base / "ofc_cd" / "test"
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "ABC.txt").write_text("A", encoding="utf-8")
        (folder / "ABC_demo.txt").write_text("A\nB", encoding="utf-8")
        (folder / "ABC_empty.txt").write_text("  \n", encoding="utf-8")
        (folder / "ABC_invalid.txt").write_bytes(b"\xff\xfe")
        for changes in [dict(customer_file="ABC_empty.txt"), dict(customer_file="ABC_invalid.txt"),
                        dict(customer_file="../test/ABC.txt"), dict(customer_file="ABC_missing.txt"),
                        dict(customer_count=1), dict(env="STG"), dict(office_code="XYZ")]:
            req = dict(PAYLOAD, office_code="ABC", customer_file="ABC_demo.txt")
            req.update(changes)
            self.assertEqual(self.client.post("/api/v1/jobs", json=req).status_code, 400, changes)
        self.assertFalse(self.manager._jobs)
        for stem, count in [("ABC", 1), ("ABC_demo", 2)]:
            response = self.client.post("/api/v1/jobs", json=dict(PAYLOAD, office_code=stem))
            job = self.manager.get_job(response.json()["job_id"])
            self.assertEqual(job.payload["office_code"], "ABC")
            self.assertEqual(job.payload["customer_file"], stem + ".txt")
            self.assertEqual(job.payload["customer_count"], count)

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

    def test_history_and_manual_clear_only_include_successful_jobs(self):
        success, failed, canceled, running = [self.submit() for _ in range(4)]
        for job_id, status in [(success, "succeeded"), (failed, "failed"), (canceled, "canceled"), (running, "running")]:
            job = self.manager.get_job(job_id)
            job.status = status
            self.manager._store.upsert_job(job)
        history = self.client.get("/api/v1/history").json()["items"]
        self.assertEqual([job["job_id"] for job in history], [success])
        self.assertEqual(self.client.delete(f"/api/v1/jobs/{failed}").status_code, 409)
        self.assertEqual(self.client.delete(f"/api/v1/jobs/{canceled}").status_code, 409)

    def test_auto_clear_canceled_cache_retries_after_reader_without_removing_retry_info(self):
        canceled, pending = self.submit(), self.submit()
        folder = self.module.ARTIFACTS_DIR / canceled
        folder.mkdir()
        (folder / "partial.parquet").write_bytes(b"partial")
        job = self.manager.get_job(canceled)
        job.case_files = {"all_cases": str(folder / "partial.parquet")}
        self.manager._store.upsert_job(job)
        self.manager._schema_cache[(canceled, "all_cases")] = {"columns": ["INV_NO"]}
        with self.manager.read_job_scope(canceled):
            self.assertEqual(self.client.post(f"/api/v1/jobs/{canceled}/cancel").json()["status"], "canceled")
            self.assertTrue(self.manager._cleanup_requested.is_set())
            self.assertTrue(self.manager._prune_old_jobs())
            self.assertTrue(folder.exists())
        self.assertFalse(self.manager._prune_old_jobs())
        self.assertFalse(folder.exists())
        self.assertEqual(self.manager.get_job(canceled).status, "canceled")
        self.assertEqual(self.manager.get_job(canceled).case_files, {})
        self.assertTrue(self.manager.get_job(canceled).logs)
        self.assertNotIn((canceled, "all_cases"), self.manager._schema_cache)
        self.assertEqual(self.manager.get_job(pending).status, "pending")
        self.assertEqual(self.client.get("/api/v1/history").json()["items"], [])
        retry = self.client.post(f"/api/v1/jobs/{canceled}/retry")
        self.assertEqual(retry.status_code, 200, retry.text)
        self.assertEqual(self.manager.get_job(retry.json()["job_id"]).payload, PAYLOAD)

    def test_auto_clear_only_after_pipeline_has_finished_and_preserve_error_log(self):
        failed, running = self.submit(), self.submit()
        folder = self.module.ARTIFACTS_DIR / failed
        other_folder = self.module.ARTIFACTS_DIR / running
        other_folder.mkdir()
        (other_folder / "working.parquet").write_bytes(b"working")
        other = self.manager.get_job(running)
        other.status = "running"
        self.manager._store.upsert_job(other)

        def fail_after_writing(ui, *_):
            (folder / "partial.parquet").write_bytes(b"partial")
            self.manager._prune_old_jobs()
            self.assertTrue((folder / "partial.parquet").exists())
            self.assertEqual(self.manager.get_job(failed).status, "running")
            raise RuntimeError("pipeline test failure")

        with patch.object(self.module.process, "onFuncButtonClick", fail_after_writing):
            self.manager._execute(failed)
        self.assertTrue(self.manager._cleanup_requested.is_set())
        self.assertEqual(self.manager.get_job(failed).status, "failed")
        self.manager._prune_old_jobs()
        self.assertFalse(folder.exists())
        self.assertEqual(self.manager.get_job(failed).error, "pipeline test failure")
        self.assertIn("pipeline test failure", self.client.get(f"/api/v1/jobs/{failed}/logs/download").text)
        self.assertTrue((other_folder / "working.parquet").exists())
        self.assertEqual(self.manager.get_job(running).status, "running")

    def test_delete_terminal_job_releases_only_its_artifacts_while_pipeline_runs(self):
        done, running, pending, canceling = [self.submit() for _ in range(4)]
        old = self.manager.get_job(done)
        old.status = "succeeded"
        folder = self.module.ARTIFACTS_DIR / done
        folder.mkdir()
        (folder / "cache.bin").write_bytes(b"x" * 500)
        export_path = folder / "export.xlsx"
        export_path.write_bytes(b"x" * 100)
        external = self.base / "legacy.xlsx"
        external.write_bytes(b"keep")
        old.case_files = {"all_cases": str(folder / "cache.bin")}
        old.output_file = str(external)
        self.manager._store.upsert_job(old)
        self.manager._store.create_export("old-export", done, "pending")
        self.manager._store.update_export("old-export", "succeeded", file_path=str(export_path), finished=True)
        self.manager._schema_cache[(done, "all_cases")] = {"columns": ["INV_NO"]}
        self.manager._cache_lock(done)
        waiting = self.manager.get_job(canceling)
        waiting.status = "canceling"
        self.manager._store.upsert_job(waiting)

        entered, finish = threading.Event(), threading.Event()
        cleanup_entered, cleanup_finish = threading.Event(), threading.Event()
        delete_outcome = []
        real_rmtree = shutil.rmtree

        def pipeline(ui, *_):
            entered.set()
            finish.wait(5)
            self.assertFalse(ui.cancel_requested())

        def slow_cleanup(path, *args, **kwargs):
            if Path(path).name.startswith(f".deleted-{done}-"):
                cleanup_entered.set()
                cleanup_finish.wait(5)
            return real_rmtree(path, *args, **kwargs)

        with patch.object(self.module.process, "onFuncButtonClick", pipeline), patch.object(self.module.shutil, "rmtree", slow_cleanup):
            worker = threading.Thread(target=self.manager._execute, args=(running,))
            worker.start()
            self.assertTrue(entered.wait(3))
            for job_id in [running, pending, canceling]:
                self.assertEqual(self.client.delete(f"/api/v1/jobs/{job_id}").status_code, 409)
            deleter = threading.Thread(target=lambda: delete_outcome.append(self.manager.delete_job(done)))
            deleter.start()
            try:
                self.assertTrue(cleanup_entered.wait(3))
                self.manager.update_progress(running, {"tasks_done": 7})
                self.assertEqual(self.manager.get_job(running).progress["tasks_done"], 7)
                self.assertEqual(self.manager.get_job(running).status, "running")
                self.assertEqual(self.manager.get_job(pending).status, "pending")
                finish.set()
                worker.join(3)
                self.assertFalse(worker.is_alive())
                self.assertEqual(self.manager.get_job(running).status, "succeeded")
            finally:
                finish.set()
                cleanup_finish.set()
                worker.join(5)
                deleter.join(5)
        self.assertEqual(delete_outcome[0]["status"], "deleted")
        self.assertEqual(delete_outcome[0]["released_bytes"], 600)
        self.assertEqual(delete_outcome[0]["external_files_retained"], 1)
        self.assertTrue(external.exists())
        self.assertFalse(folder.exists())
        self.assertIsNone(self.manager.get_job(done))
        self.assertNotIn(done, self.manager._cache_locks)
        self.assertNotIn((done, "all_cases"), self.manager._schema_cache)
        self.assertIsNone(self.manager._store.get_export("old-export"))
        self.assertEqual(self.manager._store.read_logs(done, 0, 100), [])
        self.assertNotIn(done, [job.job_id for job in self.manager._store.load_jobs()])
        self.assertEqual(self.client.get(f"/api/v1/jobs/{done}").status_code, 404)

    def test_delete_rejects_source_while_reading_or_exporting_including_pool(self):
        job_id = self.submit()
        job = self.manager.get_job(job_id)
        job.status = "succeeded"
        folder = self.module.ARTIFACTS_DIR / job_id / "cases"
        folder.mkdir(parents=True)
        path = folder / "all_cases.parquet"
        pd.DataFrame({"INV_NO": ["I1"]}).to_parquet(path, index=False)
        job.case_files = {"all_cases": str(path)}
        self.manager._store.upsert_job(job)
        url = f"/api/v1/jobs/{job_id}"
        for scope in [job_id, "pool-TEST"]:
            with self.manager.read_job_scope(scope):
                self.assertEqual(self.client.delete(url).status_code, 409)
        for scope in [job_id, "pool-TEST"]:
            response = self.client.post(f"/api/v1/jobs/{scope}/exports", json={"sheet": "all_cases"})
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(self.client.delete(url).status_code, 409)
            queued = self.manager._export_queue.get_nowait()
            self.manager._execute_export(queued["job_id"], queued["export_id"], queued["context"])
            self.assertEqual(self.manager.get_export(scope, queued["export_id"])["status"], "succeeded")
        self.assertEqual(self.client.delete(url).status_code, 200)
        self.assertFalse(folder.exists())

    def test_retention_skips_busy_jobs_and_recovers_interrupted_delete(self):
        old = self.submit()
        job = self.manager.get_job(old)
        job.status = "canceled"
        job.created_at = 1
        self.manager._store.upsert_job(job)
        folder = self.module.ARTIFACTS_DIR / old
        folder.mkdir()
        (folder / "data.bin").write_bytes(b"data")
        with self.manager.read_job_scope(old):
            self.manager._prune_old_jobs()
            self.assertTrue(folder.exists())
            self.assertIsNotNone(self.manager.get_job(old))
        # Simulate a crash after renaming the cache but before deleting the DB row.
        quarantine = folder.parent / f".deleted-{old}-{'a' * 32}"
        folder.rename(quarantine)
        self.manager._recover_deleted_artifacts(startup=True)
        self.assertTrue((folder / "data.bin").exists())
        self.assertFalse(quarantine.exists())
        self.manager._prune_old_jobs()
        self.assertFalse(folder.exists())
        self.assertIsNone(self.manager.get_job(old))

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
