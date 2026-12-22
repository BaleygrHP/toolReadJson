"""Exercise the real cache/filter/API boundary using an isolated state database."""

import importlib.util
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


class TestCaseSearchAPI(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.base = Path(cls.temp.name)
        # Import a copy so BASE_DIR, retention and SQLite never touch real jobs.
        shutil.copyfile(ROOT / "app_web.py", cls.base / "app_web.py")
        shutil.copytree(ROOT / "webui", cls.base / "webui")
        sys.path.insert(0, str(ROOT / "Code"))
        spec = importlib.util.spec_from_file_location("_case_search_test_app", cls.base / "app_web.py")
        cls.module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = cls.module
        with patch.object(threading.Thread, "start"):
            spec.loader.exec_module(cls.module)
        cls.client = TestClient(cls.module.app)
        cls.manager = cls.module.manager
        case_dir = cls.base / "artifacts" / "sample" / "cases"
        case_dir.mkdir(parents=True)
        cls.path = case_dir / "all_cases.parquet"
        rows = []
        for inv, bl, flag, currency in [("BAD", "B0", "X", "USD"), ("GOOD1", "B1", "N", "USD"), ("GOOD2", "B2", "N", "EUR")]:
            for kind in ["FRT", "MRI", "DND"]:
                rows.append(dict(INV_NO=inv, BL_SRC_NO=bl, SUBPROCESS=kind, MIG_FLG=flag, CURR=currency))
        pd.DataFrame(rows).to_parquet(cls.path, index=False)
        cls.manager._jobs["sample"] = cls.module.JobState(
            job_id="sample", payload={}, status="succeeded", case_files={"all_cases": str(cls.path)},
        )

    @classmethod
    def tearDownClass(cls):
        cls.client.close()
        sys.path.remove(str(ROOT / "Code"))
        sys.modules.pop("_case_search_test_app", None)
        cls.temp.cleanup()

    def search(self, **overrides):
        payload = dict(required_types=["FRT", "MRI", "DND"], case_count=3)
        payload.update(overrides)
        return self.client.post("/api/v1/jobs/sample/test-cases/search", json=payload)

    def make_job(self, job_id, frame):
        folder = self.base / "artifacts" / job_id / "cases"
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / "all_cases.parquet"
        frame.to_parquet(path, index=False)
        self.manager._jobs[job_id] = self.module.JobState(
            job_id=job_id, payload={}, status="succeeded", case_files={"all_cases": str(path)},
        )
        return f"/api/v1/jobs/{job_id}"

    def test_default_filter_uses_all_cases_and_virtual_sheet_label_discloses_duplicates(self):
        from processCaseInBrim import processDataRawToRealData

        raw = pd.DataFrame([
            ("G", "IF1", "B1", "C1"),
            ("G", "IF2", "B2", "C1"),
            ("S", "IF1", "B1", "C1"),
        ], columns=["INV_NO", "ZZ_IF_ID", "BL_SRC_NO", "INV_CUST_CD"])
        frames = processDataRawToRealData(raw)
        base = self.make_job("default_filter_sheet", frames["all_cases"])
        job = self.manager._jobs["default_filter_sheet"]
        folder = self.base / "artifacts" / job.job_id / "cases"
        # Real jobs list the category sheets before all_cases.
        job.case_files = {}
        for name, frame in frames.items():
            path = folder / f"{name}.parquet"
            frame.to_parquet(path, index=False)
            job.case_files[name] = str(path)

        items = self.client.get(base + "/sheets").json()["items"]
        by_name = {item["name"]: item for item in items}
        self.assertEqual(by_name["all_cases"]["total_rows"], 3)
        self.assertEqual(by_name["__ALL_SHEETS__"]["total_rows"], 7)
        self.assertEqual(by_name["__ALL_SHEETS__"]["label"], "All Sheets (bao gồm dòng trùng)")

        expression = "CASE_GROUP = 'Y' AND CASE_SPLIT_MANUAL = 'Y'"
        validation = self.client.post(base + "/filter/validate", json={"expression": expression}).json()
        self.assertTrue(validation["valid"])
        self.assertEqual(validation["sheet"], "all_cases")
        response = self.client.get(base + "/results", params={"sheet": "all_cases", "filter_expr": expression})
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["filtered_total"], 1)
        self.assertEqual(response.json()["rows"][0]["ZZ_IF_ID"], "IF1")
        lookup = self.client.post(base + "/utility/lookup-rows", json={"field": "INV_NO", "values": ["G"], "filter_expr": expression})
        self.assertEqual(lookup.status_code, 200, lookup.text)
        self.assertEqual(lookup.json()["sheet"], "all_cases")
        self.assertEqual(len(lookup.json()["rows"]), 1)
        explicit = self.client.post(base + "/filter/validate", json={"sheet": "__ALL_SHEETS__", "expression": expression}).json()
        self.assertFalse(explicit["valid"])

    def test_default_filter_falls_back_for_legacy_jobs(self):
        base = self.make_job("legacy_filter_sheet", pd.DataFrame({"INV_NO": ["I1"]}))
        job = self.manager._jobs["legacy_filter_sheet"]
        job.case_files = {"single_case": job.case_files["all_cases"]}
        result = self.client.post(base + "/filter/validate", json={"expression": "INV_NO = 'I1'"}).json()
        self.assertTrue(result["valid"])
        self.assertEqual(result["sheet"], "single_case")

    def test_batches_exclude_every_bl_from_previous_cases(self):
        rows = [
            (f"INV{i}", f"BL{i}", kind)
            for i in range(99) for kind in ("FRT", "MRI")
        ]
        rows.extend([
            ("INV-A", " MIX-A ", "FRT"), ("INV-B", "MIX-B", "MRI"),
            ("INV-C", "MIX-C", "FRT"), ("INV-D", "MIX-D", "MRI"),
        ])
        base = self.make_job("batch_search", pd.DataFrame(rows, columns=["INV_NO", "BL_SRC_NO", "SUBPROCESS"]))
        endpoint = base + "/test-cases/search"
        payload = {"required_types": ["FRT", "MRI"], "case_count": 100}
        first = self.client.post(endpoint, json=payload).json()
        self.assertEqual(first["found_cases"], 100)
        self.assertEqual(first["cases"][-1]["bl_numbers"], ["MIX-A", "MIX-B"])
        used = {bl for case in first["cases"] for bl in case["bl_numbers"]}

        more = self.client.post(endpoint, json={**payload, "excluded_bl_numbers": sorted(used)}).json()
        self.assertEqual(more["found_cases"], 1)
        self.assertEqual(more["shortfall"], 99)
        self.assertEqual({row["BL_SRC_NO"] for row in more["rows"]}, {"MIX-C", "MIX-D"})
        used.update(more["cases"][0]["bl_numbers"])

        exhausted = self.client.post(endpoint, json={**payload, "excluded_bl_numbers": sorted(used)}).json()
        self.assertEqual(exhausted["found_cases"], 0)
        self.assertEqual(exhausted["rows"], [])

    def combination_job(self, job_id):
        frame = pd.DataFrame([
            ("I1", "B1", "USD", "FRT"), ("I1", "B1", "EUR", "FRT"),
            ("I1", "B1", "USD", "MRI"), ("I1", "B1", "EUR", "MRI"),
            ("I1", "B1", "USD", "FRT"), ("I1", "B1", "USD", None),
            ("I2", "B2", "USD", "FRT"), ("I2", "B2", "USD", "FRT"),
            ("I2", "B2", None, "MRI"),
            ("I3", "B3", "USD", "MRI"), ("I3", "B3", "USD", "DND"),
        ], columns=["INV_NO", "BL_SRC_NO", "CURR", "SUBPROCESS"])
        return self.make_job(job_id, frame)

    def test_subprocess_options_normalize_unique_values_and_exclude_nullish(self):
        base = self.make_job("options", pd.DataFrame({"SUBPROCESS": [" frt ", "FRT"] * 15 + ["mri", "DND", "TPB", None, "", "NULL", " NaN "]}))
        other_path = self.base / "artifacts" / "options" / "cases" / "other.parquet"
        pd.DataFrame({"SUBPROCESS": ["EXTRA"]}).to_parquet(other_path, index=False)
        self.manager._jobs["options"].case_files["other"] = str(other_path)
        result = self.client.get(base + "/test-cases/options").json()
        self.assertEqual(result["types"], ["DND", "FRT", "MRI", "TPB"])
        self.assertTrue(result["available"])
        all_sheets = self.client.get(base + "/test-cases/options", params={"sheet": "__ALL_SHEETS__"})
        self.assertEqual(all_sheets.json()["types"], ["DND", "EXTRA", "FRT", "MRI", "TPB"])
        self.assertEqual(self.client.get(base + "/test-cases/options", params={"sheet": "other"}).json()["types"], ["EXTRA"])
        self.assertEqual(self.client.get(base + "/test-cases/options", params={"sheet": "absent"}).status_code, 400)
        self.assertEqual(self.client.get("/api/v1/jobs/absent/test-cases/options").status_code, 404)

    def test_subprocess_options_do_not_invent_values_for_missing_or_empty_column(self):
        for job, frame, available in [
            ("no_subprocess", pd.DataFrame({"INV_NO": ["I1"]}), False),
            ("empty_subprocess", pd.DataFrame({"SUBPROCESS": pd.Series(dtype="string")}), True),
        ]:
            with self.subTest(job=job):
                base = self.make_job(job, frame)
                response = self.client.get(base + "/test-cases/options")
                self.assertEqual(response.status_code, 200, response.text)
                self.assertEqual(response.json()["types"], [])
                self.assertEqual(response.json()["available"], available)

    def test_grouped_results_count_joint_combinations_and_keep_legacy_single_field(self):
        base = self.combination_job("joint_summary")
        params = {"sheet": "all_cases", "group_fields": ["INV_NO"], "distinct_fields": ["CURR", "SUBPROCESS"], "min_distinct": 2}
        response = self.client.get(base + "/grouped-results", params=params)
        self.assertEqual(response.status_code, 200, response.text)
        result = response.json()
        self.assertEqual(result["distinct_fields"], ["CURR", "SUBPROCESS"])
        self.assertEqual([(row["INV_NO"], row["GROUP_DISTINCT_COUNT"], row["GROUP_ROW_COUNT"]) for row in result["rows"]], [("I1", 4, 6), ("I3", 2, 2)])
        self.assertIn('["USD", "FRT"]', result["rows"][0]["GROUP_DISTINCT_VALUES"])
        # I3 passes with one currency: this must count pairs, not each field separately.
        legacy = self.client.get(base + "/grouped-results", params={"sheet": "all_cases", "group_field": "INV_NO", "distinct_field": "CURR"})
        self.assertEqual(legacy.status_code, 200, legacy.text)
        self.assertEqual([(row["INV_NO"], row["GROUP_DISTINCT_COUNT"]) for row in legacy.json()["rows"]], [("I1", 2)])

    def test_joint_grouping_is_consistent_for_rows_lookup_and_test_cases(self):
        base = self.combination_job("joint_consumers")
        grouping = dict(sheet="all_cases", group_enabled=True, group_fields=["INV_NO"], distinct_fields=["CURR", "SUBPROCESS"], min_distinct=4)
        response = self.client.get(base + "/results", params=grouping)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["filtered_total"], 6)
        self.assertEqual({row["INV_NO"] for row in response.json()["rows"]}, {"I1"})
        lookup = self.client.post(base + "/utility/lookup-rows", json={**grouping, "field": "INV_NO", "values": ["I1", "I3"]})
        self.assertEqual(lookup.status_code, 200, lookup.text)
        self.assertEqual({row["INV_NO"] for row in lookup.json()["rows"]}, {"I1"})
        search = self.client.post(base + "/test-cases/search", json={**grouping, "required_types": ["FRT", "MRI"], "case_count": 1})
        self.assertEqual(search.status_code, 200, search.text)
        self.assertEqual(search.json()["found_cases"], 1)
        self.assertEqual({row["INV_NO"] for row in search.json()["rows"]}, {"I1"})
        filtered = self.client.get(base + "/results", params={**grouping, "filter_expr": "CURR = USD"})
        self.assertEqual(filtered.json()["filtered_total"], 0)

    def test_excel_export_keeps_all_distinct_fields(self):
        base = self.combination_job("joint_export")
        context = dict(sheet="all_cases", group_enabled=True, group_fields=["INV_NO"], distinct_fields=["CURR", "SUBPROCESS"], min_distinct=4)
        created = self.client.post(base + "/exports", json=context)
        self.assertEqual(created.status_code, 200, created.text)
        queued = self.manager._export_queue.get_nowait()
        self.assertEqual(queued["context"]["distinct_fields"], ["CURR", "SUBPROCESS"])
        self.manager._execute_export(queued["job_id"], queued["export_id"], queued["context"])
        exported = self.manager.get_export(queued["job_id"], queued["export_id"])
        self.assertEqual(exported["status"], "succeeded", exported.get("error"))
        sheets = pd.read_excel(exported["file_path"], sheet_name=None)
        detail = next(frame for frame in sheets.values() if "SUBPROCESS" in frame.columns)
        self.assertEqual(len(detail), 6)
        self.assertEqual(set(detail.INV_NO), {"I1"})

    def test_joint_distinct_values_do_not_collide_and_support_null_group_keys(self):
        base = self.make_job("joint_collision", pd.DataFrame([
            (None, "B1", "a|b", "c"), (None, "B1", "a", "b|c"),
            (None, "B1", None, "c"), ("I2", "B2", "a|b", "c"),
        ], columns=["INV_NO", "BL_SRC_NO", "CURR", "SUBPROCESS"]))
        params = dict(sheet="all_cases", group_enabled=True, group_fields=["INV_NO", "BL_SRC_NO"], distinct_fields=["CURR", "SUBPROCESS"], min_distinct=2)
        rows = self.client.get(base + "/results", params=params)
        summary = self.client.get(base + "/grouped-results", params=params)
        self.assertEqual(rows.status_code, 200, rows.text)
        self.assertEqual(summary.status_code, 200, summary.text)
        self.assertEqual(rows.json()["filtered_total"], 3)
        self.assertEqual(summary.json()["rows"][0]["GROUP_DISTINCT_COUNT"], 2)
        self.assertIsNone(summary.json()["rows"][0]["INV_NO"])

    def test_invalid_joint_fields_are_rejected(self):
        for fields in [["CURR", "NOT_A_COLUMN"], ["CURR", "INV_NO"], []]:
            with self.subTest(fields=fields):
                response = self.search(group_enabled=True, group_fields=["INV_NO"], distinct_fields=fields)
                self.assertEqual(response.status_code, 400, response.text)

    def test_filter_is_applied_before_sampling_and_rows_keep_original_values(self):
        response = self.search(filter_expr="MIG_FLG != X AND CURR = USD")
        self.assertEqual(response.status_code, 200, response.text)
        result = response.json()
        self.assertEqual(result["found_cases"], 1)
        self.assertEqual(result["row_count"], 3)
        self.assertEqual(result["shortfall"], 2)
        self.assertEqual({row["INV_NO"] for row in result["rows"]}, {"GOOD1"})
        self.assertEqual([row["TEST_REQUIRED_TYPE"] for row in result["rows"]], ["FRT", "MRI", "DND"])
        self.assertEqual(result["columns"][:2], ["TEST_CASE_NO", "TEST_REQUIRED_TYPE"])

    def test_copied_group_condition_is_respected(self):
        response = self.search(group_enabled=True, group_fields=["INV_NO"], distinct_field="SUBPROCESS", min_distinct=4)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertTrue(response.json()["group_enabled"])
        self.assertEqual(response.json()["found_cases"], 0)

    def test_invalid_expression_field_and_bounds_return_errors(self):
        for payload, status in [
            ({"filter_expr": "NOT_A_COLUMN = X"}, 400),
            ({"type_field": "NOT_A_COLUMN"}, 400),
            ({"required_types": []}, 422),
            ({"case_count": 101}, 422),
            ({"required_types": [" "]}, 400),
            ({"sheet": "absent"}, 400),
        ]:
            with self.subTest(payload=payload):
                self.assertEqual(self.search(**payload).status_code, status)
        self.assertEqual(self.client.post("/api/v1/jobs/absent/test-cases/search", json={"required_types": ["FRT"]}).status_code, 404)

    def test_page_loads_external_stylesheet(self):
        page = self.client.get("/")
        self.assertEqual(page.status_code, 200)
        self.assertIn('href="/static/styles.css"', page.text)
        self.assertNotIn("<style>", page.text)
        self.assertNotIn('style="', page.text)
        stylesheet = self.client.get("/static/styles.css")
        self.assertEqual(stylesheet.status_code, 200)
        self.assertIn("text/css", stylesheet.headers["content-type"])
        self.assertIn(".tabs", stylesheet.text)


if __name__ == "__main__":
    unittest.main()
