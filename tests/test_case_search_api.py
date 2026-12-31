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

    def test_pool_across_offices_keeps_source_conditions_and_does_not_mix_environments(self):
        expression = "CASE_GROUP = 'Y' AND CASE_SPLIT_MANUAL = 'Y'"
        columns = ["INV_NO", "BL_SRC_NO", "SUBPROCESS", "CASE_GROUP", "CASE_SPLIT_MANUAL"]
        fixtures = [
            ("pool_old", "TEST", "AAA", [("I1", "B1", "MRI", "Y", "Y"), ("BAD", "B0", "MRI", "Y", "N")]),
            ("pool_new", "TEST", "BBB", [("I1", "B1", "FRT", "Y", "Y")]),
            ("pool_stg", "STG", "CCC", [("I2", "B2", "MRI", "Y", "Y")]),
        ]
        for job_id, env, office, records in fixtures:
            self.make_job(job_id, pd.DataFrame(records, columns=columns))
            self.manager._jobs[job_id].payload = {"env": env, "office_code": office}
        try:
            options = self.client.get("/api/v1/test-cases/pool/options", params={"env": "TEST"}).json()
            self.assertEqual(options["pool_jobs"], 2)
            self.assertEqual(options["pool_offices"], ["AAA", "BBB"])
            self.assertEqual(options["types"], ["FRT", "MRI"])
            payload = {"required_types": ["FRT", "MRI"], "case_count": 1, "filter_expr": expression}
            endpoint = "/api/v1/test-cases/pool/search?env=TEST"
            response = self.client.post(endpoint, json=payload)
            self.assertEqual(response.status_code, 200, response.text)
            empty = response.json()
            self.assertEqual(empty["matched_row_count"], 2)
            self.assertEqual(empty["found_cases"], 0)  # Same BL in two snapshots cannot form a fake pair.

            job_id = "pool_additional"
            self.make_job(job_id, pd.DataFrame([("I3", "B3", "MRI", "Y", "Y")], columns=columns))
            self.manager._jobs[job_id].payload = {"env": "TEST", "office_code": "DDD"}
            result = self.client.post(endpoint, json=payload).json()
            self.assertEqual(result["found_cases"], 1, result)
            self.assertEqual(result["cases"][0]["match_mode"], "multiple_bls")
            self.assertEqual(set(result["cases"][0]["source_offices"]), {"BBB", "DDD"})
            self.assertEqual({row["BL_SRC_NO"] for row in result["rows"]}, {"B1", "B3"})
            self.assertTrue(all(row["CASE_GROUP"] == row["CASE_SPLIT_MANUAL"] == "Y" for row in result["rows"]))
            self.assertTrue(all(row["TEST_SOURCE_ENV"] == "TEST" for row in result["rows"]))
            exhausted = self.client.post(endpoint, json={**payload, "excluded_bl_numbers": result["cases"][0]["bl_numbers"]}).json()
            self.assertEqual(exhausted["found_cases"], 0)
        finally:
            for job_id in [fixture[0] for fixture in fixtures] + ["pool_additional"]:
                self.manager._jobs.pop(job_id, None)

    def test_pool_stops_at_first_matching_job_and_reports_actual_filter_types(self):
        columns = ["INV_NO", "BL_SRC_NO", "SUBPROCESS", "CASE_GROUP", "CASE_SPLIT_MANUAL"]
        for job_id, bl in [("pool_earlier", "B1"), ("pool_latest", "B2")]:
            self.make_job(job_id, pd.DataFrame([("I1", bl, "FRT", "Y", "Y")], columns=columns))
            self.manager._jobs[job_id].payload = {"env": "TEST", "office_code": job_id}
        try:
            payload = {"required_types": ["FRT"], "case_count": 1, "filter_expr": "CASE_GROUP = 'Y' AND CASE_SPLIT_MANUAL = 'Y'"}
            result = self.client.post("/api/v1/test-cases/pool/search?env=TEST", json=payload).json()
            self.assertEqual(result["found_cases"], 1, result)
            self.assertEqual(result["pool_jobs"], 2)
            self.assertEqual(result["searched_jobs"], 1)
            self.assertEqual(result["rows"][0]["TEST_SOURCE_JOB_ID"], "pool_latest")
            self.assertEqual(result["matched_types"], ["FRT"])
            local = self.client.post("/api/v1/jobs/pool_latest/test-cases/search", json={**payload, "required_types": ["FRT", "MRI"]}).json()
            self.assertEqual(local["found_cases"], 0)
            self.assertEqual(local["matched_types"], ["FRT"])
            self.assertEqual(local["matched_row_count"], 1)
        finally:
            for job_id in ["pool_earlier", "pool_latest"]:
                self.manager._jobs.pop(job_id, None)

    def test_pool_prefers_complete_invoice_over_newer_mixed_bl_case(self):
        columns = ["INV_NO", "BL_SRC_NO", "SUBPROCESS"]
        for job_id, records in [("pool_strict", [("I1", "B1", "FRT"), ("I1", "B1", "MRI")]),
                                ("pool_mixed", [("I2", "B2", "FRT"), ("I3", "B3", "MRI")])]:
            self.make_job(job_id, pd.DataFrame(records, columns=columns))
            self.manager._jobs[job_id].payload = {"env": "TEST", "office_code": job_id}
        try:
            result = self.client.post("/api/v1/test-cases/pool/search?env=TEST", json={"required_types": ["FRT", "MRI"], "case_count": 1}).json()
            self.assertEqual(result["found_cases"], 1, result)
            self.assertEqual(result["searched_jobs"], 2)
            self.assertEqual(result["cases"][0]["match_mode"], "same_invoice_bl")
            self.assertEqual(result["cases"][0]["source_job_ids"], ["pool_strict"])
        finally:
            for job_id in ["pool_strict", "pool_mixed"]:
                self.manager._jobs.pop(job_id, None)

    def test_filter_pool_rows_groups_lookup_and_excel_across_offices(self):
        columns = ["INV_NO", "BL_SRC_NO", "SUBPROCESS", "CASE_GROUP", "CASE_SPLIT_MANUAL", "CASE_TAGS"]
        fixtures = [
            ("filter_a", "TEST", "A", [("I", "B1", "FRT", "Y", "Y", "group"), ("I", "B2", "MRI", "Y", "Y", "group")]),
            ("filter_b", "TEST", "B", [("J", "B3", "FRT", "Y", "Y", "group"), ("I", "B4", "DND", "Y", "N", "group")]),
            ("filter_stg", "STG", "C", [("K", "B5", "FRT", "Y", "Y", "group")]),
        ]
        for job_id, env, office, records in fixtures:
            self.make_job(job_id, pd.DataFrame(records, columns=columns))
            self.manager._jobs[job_id].payload = {"env": env, "office_code": office}
        base = "/api/v1/jobs/pool-TEST"
        expression = "CASE_GROUP = 'Y' AND CASE_SPLIT_MANUAL = 'Y'"
        params = {"sheet": "all_cases", "filter_expr": expression, "page_size": 2}
        try:
            category_path = self.base / "artifacts" / "filter_a" / "cases" / "group_case.parquet"
            pd.DataFrame([{"INV_NO": "I", "BL_SRC_NO": "B1", "SUBPROCESS": "FRT"}]).to_parquet(category_path, index=False)
            self.manager._jobs["filter_a"].case_files["group_case"] = str(category_path)
            pool_sheets = self.client.get(base + "/sheets").json()["items"]
            self.assertEqual([item["name"] for item in pool_sheets], ["all_cases", "group_case"])
            self.assertEqual(pool_sheets[1]["pool_jobs"], 1)
            category = self.client.get(base + "/results", params={"sheet": "group_case", "filter_expr": "INV_NO = 'I'"}).json()
            self.assertEqual(category["filtered_total"], 1)
            self.assertEqual(category["rows"][0]["BL_SRC_NO"], "B1")
            category_export = self.manager._build_export_file("pool-TEST", "category_export", context={"sheet": "group_case", "filter_expr": "INV_NO = 'I'"})
            category_data = pd.concat(pd.read_excel(category_export, sheet_name=None).values(), ignore_index=True)
            self.assertEqual(category_data.BL_SRC_NO.tolist(), ["B1"])
            sheet = self.client.get(base + "/sheets").json()["items"][0]
            self.assertEqual(sheet["total_rows"], 4)
            self.assertEqual(sheet["pool_offices"], ["A", "B"])
            self.assertTrue(self.client.post(base + "/filter/validate", json={"expression": expression}).json()["valid"])
            response = self.client.get(base + "/results", params=params)
            self.assertEqual(response.status_code, 200, response.text)
            page1 = response.json()
            page2 = self.client.get(base + "/results", params={**params, "page": 2}).json()
            self.assertEqual(page1["filtered_total"], 3)
            self.assertEqual([row["BL_SRC_NO"] for row in page1["rows"] + page2["rows"]], ["B3", "B1", "B2"])
            self.assertEqual({row["POOL_SOURCE_OFFICE"] for row in page1["rows"] + page2["rows"]}, {"A", "B"})
            clamped = self.client.get(base + "/results", params={**params, "page": 99}).json()
            self.assertEqual(clamped["rows"], page2["rows"])
            searched = self.client.get(base + "/results", params={**params, "search": "B", "search_field": "POOL_SOURCE_OFFICE"}).json()
            self.assertEqual([row["BL_SRC_NO"] for row in searched["rows"]], ["B3"])
            grouping = {"sheet": "all_cases", "group_fields": ["INV_NO"], "distinct_fields": ["SUBPROCESS"], "min_distinct": 2}
            grouped = self.client.get(base + "/grouped-results", params=grouping).json()
            self.assertEqual([(row["POOL_SOURCE_OFFICE"], row["INV_NO"], row["GROUP_DISTINCT_COUNT"]) for row in grouped["rows"]], [("A", "I", 2)])
            lookup = self.client.post(base + "/utility/lookup-rows", json={"sheet": "all_cases", "filter_expr": expression, "field": "BL_SRC_NO", "values": ["B1", "B3", "B4"]}).json()
            self.assertEqual(lookup["matched_values"], ["B1", "B3"])
            self.assertEqual(lookup["missing_values"], ["B4"])
            exported = self.client.post(base + "/exports", json={"sheet": "all_cases", "filter_expr": expression})
            self.assertEqual(exported.status_code, 200, exported.text)
            queued = self.manager._export_queue.get_nowait()
            self.manager._execute_export(queued["job_id"], queued["export_id"], queued["context"])
            result = self.manager.get_export("pool-TEST", queued["export_id"])
            self.assertEqual(result["status"], "succeeded", result.get("error"))
            workbook = pd.read_excel(result["file_path"], sheet_name=None)
            self.assertEqual(list(workbook), ["all_cases"])
            full = pd.concat(workbook.values(), ignore_index=True)
            self.assertEqual(set(full.BL_SRC_NO), {"B1", "B2", "B3"})
            self.assertEqual(set(full.POOL_SOURCE_OFFICE), {"A", "B"})
            self.assertFalse(any(col.startswith("CASE_") for col in full.columns))
            scope = {"sheet": "all_cases", "filter_expr": expression, "search": "A", "search_field": "POOL_SOURCE_OFFICE"}
            visible = self.client.get(base + "/results", params={**scope, "page_size": 1}).json()
            self.assertEqual(visible["filtered_total"], 2)
            # A newly completed batch must not appear in the export of an older visible query.
            self.make_job("filter_new_after_view", pd.DataFrame([("N", "NEW", "FRT", "Y", "Y", "group")], columns=columns))
            self.manager._jobs["filter_new_after_view"].payload = {"env": "TEST", "office_code": "A"}
            try:
                exported_view = self.client.post(base + "/exports", json={**scope, "view_mode": "rows", "pool_job_ids": visible["pool_job_ids"]})
                self.assertEqual(exported_view.status_code, 200, exported_view.text)
                queued = self.manager._export_queue.get_nowait()
                self.manager._execute_export(queued["job_id"], queued["export_id"], queued["context"])
                result = self.manager.get_export("pool-TEST", queued["export_id"])
                self.assertEqual(result["status"], "succeeded", result.get("error"))
                workbook = pd.read_excel(result["file_path"], sheet_name=None)
                self.assertEqual(list(workbook), ["all_cases"])
                self.assertEqual(workbook["all_cases"].BL_SRC_NO.tolist(), ["B1", "B2"])
                exported_grouped = self.client.post(base + "/exports", json={**grouping, "group_enabled": True, "view_mode": "grouped", "search": "MRI", "pool_job_ids": visible["pool_job_ids"]})
                self.assertEqual(exported_grouped.status_code, 200, exported_grouped.text)
                queued = self.manager._export_queue.get_nowait()
                self.manager._execute_export(queued["job_id"], queued["export_id"], queued["context"])
                result = self.manager.get_export("pool-TEST", queued["export_id"])
                self.assertEqual(result["status"], "succeeded", result.get("error"))
                summary = pd.read_excel(result["file_path"], sheet_name="all_cases")
                self.assertEqual(summary.POOL_SOURCE_OFFICE.tolist(), ["A"])
                self.assertEqual(summary.GROUP_DISTINCT_COUNT.tolist(), [2])
            finally:
                self.manager._jobs.pop("filter_new_after_view", None)
            # Lookup must narrow the result after the group qualifies, including in Excel.
            exported_lookup = self.client.post(base + "/exports", json={**grouping, "group_enabled": True, "post_filter_expr": "BL_SRC_NO = 'B1'"})
            self.assertEqual(exported_lookup.status_code, 200, exported_lookup.text)
            queued = self.manager._export_queue.get_nowait()
            self.manager._execute_export(queued["job_id"], queued["export_id"], queued["context"])
            result = self.manager.get_export("pool-TEST", queued["export_id"])
            self.assertEqual(result["status"], "succeeded", result.get("error"))
            lookup_frame = pd.concat(pd.read_excel(result["file_path"], sheet_name=None).values(), ignore_index=True)
            self.assertEqual(lookup_frame.BL_SRC_NO.tolist(), ["B1"])
        finally:
            for job_id, *_ in fixtures:
                self.manager._jobs.pop(job_id, None)

    def test_excel_export_removes_case_flags_after_filtering_and_on_full_export(self):
        flags = ["CASE_SPLIT", "CASE_SPLIT_MANUAL", "CASE_GROUP", "CASE_SUPPLEMENT", "CASE_SINGLE", "CASE_MERGE", "CASE_TAGS"]
        frame = pd.DataFrame([{ "INV_NO": "I1", "BL_SRC_NO": "B1", **dict.fromkeys(flags, "Y") },
                              { "INV_NO": "I2", "BL_SRC_NO": "B2", **dict.fromkeys(flags, "N") }])
        self.make_job("export_clean", frame)
        for export_id, context, expected in [("filtered", {"sheet": "all_cases", "filter_expr": "CASE_GROUP = 'Y' AND CASE_SPLIT_MANUAL = 'Y'"}, ["I1"]), ("full", {}, ["I1", "I2"])]:
            path = self.manager._build_export_file("export_clean", export_id, context=context)
            result = pd.read_excel(path, sheet_name="all_cases")
            self.assertEqual(result.columns.tolist(), ["INV_NO", "BL_SRC_NO"])
            self.assertEqual(result.INV_NO.tolist(), expected)

    def test_results_excel_exports_all_searched_rows_and_grouped_results_in_selected_sheet(self):
        records = [(inv, f"B-{inv}", kind, "Y") for inv in ["TARGET1", "TARGET2", "OTHER"] for kind in ["FRT", "MRI"]]
        base = self.make_job("result_export", pd.DataFrame(records, columns=["INV_NO", "BL_SRC_NO", "SUBPROCESS", "CASE_GROUP"]))
        path = self.base / "artifacts" / "result_export" / "cases" / "single_case.parquet"
        pd.DataFrame({"INV_NO": ["EXTRA"]}).to_parquet(path, index=False)
        self.manager._jobs["result_export"].case_files["single_case"] = str(path)

        def export(payload):
            response = self.client.post(base + "/exports", json=payload)
            self.assertEqual(response.status_code, 200, response.text)
            queued = self.manager._export_queue.get_nowait()
            self.manager._execute_export(queued["job_id"], queued["export_id"], queued["context"])
            result = self.manager.get_export(queued["job_id"], queued["export_id"])
            self.assertEqual(result["status"], "succeeded", result.get("error"))
            workbook = pd.read_excel(result["file_path"], sheet_name=None)
            self.assertEqual(list(workbook), ["all_cases"])
            return workbook["all_cases"]

        context = {"sheet": "all_cases", "filter_expr": "CASE_GROUP = 'Y'", "search": "TARGET", "search_field": "INV_NO"}
        rows_page = self.client.get(base + "/results", params={**context, "page_size": 1}).json()
        self.assertEqual(rows_page["filtered_total"], 4)
        self.assertEqual(len(rows_page["rows"]), 1)
        rows = export({**context, "view_mode": "rows"})
        self.assertEqual(len(rows), 4)
        self.assertEqual(set(rows.INV_NO), {"TARGET1", "TARGET2"})
        self.assertNotIn("CASE_GROUP", rows.columns)

        grouping = {"group_fields": ["INV_NO"], "distinct_fields": ["SUBPROCESS"], "min_distinct": 2}
        grouped_page = self.client.get(base + "/grouped-results", params={**context, **grouping, "page_size": 1}).json()
        self.assertEqual(grouped_page["filtered_total"], 2)
        self.assertEqual(len(grouped_page["rows"]), 1)
        grouped = export({**context, **grouping, "group_enabled": True, "view_mode": "grouped"})
        self.assertEqual(grouped.columns.tolist(), ["INV_NO", "GROUP_ROW_COUNT", "GROUP_DISTINCT_COUNT", "GROUP_DISTINCT_VALUES"])
        self.assertEqual(grouped.INV_NO.tolist(), [row["INV_NO"] for row in self.client.get(base + "/grouped-results", params={**context, **grouping}).json()["rows"]])
        self.assertEqual(grouped.GROUP_DISTINCT_COUNT.tolist(), [2, 2])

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
