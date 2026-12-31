import glob
import json
import math
import os
import queue
import re
import shutil
import sqlite3
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
from fastapi import Body, FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
import xlsxwriter
from pydantic import BaseModel, Field

try:
    import duckdb
except Exception:  # pragma: no cover - optional dependency
    duckdb = None

try:
    import pyarrow.parquet as pq
except Exception:  # pragma: no cover - optional dependency
    pq = None


BASE_DIR = Path(__file__).resolve().parent
CODE_DIR = BASE_DIR / "Code"
ARTIFACTS_DIR = BASE_DIR / "artifacts"
ARTIFACTS_DIR.mkdir(exist_ok=True)
STATE_DB = BASE_DIR / "web_state.db"
RETENTION_DAYS = 7
MAX_LOGS_IN_MEMORY = 3000
EXCEL_EXPORT_MAX_ROWS = 1_000_000
EXPORT_BATCH_SIZE = 50_000
EXCEL_SHEET_TITLE_LIMIT = 31

if str(CODE_DIR) not in sys.path:
    sys.path.append(str(CODE_DIR))

import process  # noqa: E402
from customer_files import customer_files, load_customers, office_from_filename
from util import PipelineCancelled
from web_filter import NULLISH_TEXT_VALUES, apply_to_dataframe, validate_expression
from web_case_search import select_test_cases


def _iso(ts: Optional[float]) -> Optional[str]:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts).isoformat(timespec="seconds")


def _safe_sheet_name(sheet_name: str, idx: int) -> str:
    out = re.sub(r"[^A-Za-z0-9._-]+", "_", sheet_name.strip())
    out = out.strip("_")
    if not out:
        out = f"sheet_{idx}"
    return out


def _json_load(text: Optional[str], default):
    if not text:
        return default
    try:
        return json.loads(text)
    except Exception:
        return default


CASE_COUNT_KEYS = (
    "single_case",
    "split_case",
    "split_case_manual",
    "group_case",
    "supplement_case",
)

ALL_SHEETS_NAME = "__ALL_SHEETS__"
ALL_SHEETS_LABEL = "All Sheets (bao gồm dòng trùng)"
ALL_CASES_SHEET = "all_cases"
SOURCE_SHEET_COLUMN = "SOURCE_SHEET"
FILTER_POOL_IDS = {"pool-TEST": "TEST", "pool-STG": "STG"}
POOL_SOURCE_COLUMNS = ["POOL_SOURCE_OFFICE", "POOL_SOURCE_JOB_ID", "POOL_SOURCE_ENV"]
GROUP_SUMMARY_COLUMNS = ["GROUP_ROW_COUNT", "GROUP_DISTINCT_COUNT", "GROUP_DISTINCT_VALUES"]
TERMINAL_JOB_STATUSES = {"succeeded", "failed", "canceled"}
UNSUCCESSFUL_JOB_STATUSES = {"failed", "canceled"}


def _default_counts():
    return {key: 0 for key in CASE_COUNT_KEYS}


@dataclass
class JobState:
    job_id: str
    payload: Dict
    status: str = "pending"
    created_at: float = field(default_factory=time.time)
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    logs: List[str] = field(default_factory=list)
    # Số dòng log đã bị cắt khỏi đầu buffer (để offset của client là chỉ số tuyệt đối, không lệch khi trim).
    logs_dropped: int = 0
    progress: Dict = field(
        default_factory=lambda: {
            "tasks_done": 0,
            "tasks_total": 0,
            "units_done": 0,
            "units_total": 0,
            "p95_latency_ms": 0.0,
            "error_rate": 0.0,
            "rows_received": 0,
            "parts_written": 0,
        }
    )
    counts: Dict = field(default_factory=_default_counts)
    output_file: Optional[str] = None
    case_files: Dict = field(default_factory=dict)
    error: Optional[str] = None

    def to_db_tuple(self):
        return (
            self.job_id,
            json.dumps(self.payload, ensure_ascii=True),
            self.status,
            float(self.created_at),
            self.started_at,
            self.finished_at,
            json.dumps(self.progress, ensure_ascii=True),
            json.dumps(self.counts, ensure_ascii=True),
            self.output_file,
            json.dumps(self.case_files, ensure_ascii=True),
            self.error,
        )


class JobStore:
    def __init__(self, db_path: Path):
        self.db_path = str(db_path)
        self._init_db()

    @contextmanager
    def _connect(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def _init_db(self):
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id TEXT PRIMARY KEY,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    started_at REAL,
                    finished_at REAL,
                    progress_json TEXT,
                    counts_json TEXT,
                    output_file TEXT,
                    case_files_json TEXT,
                    error TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS job_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id TEXT NOT NULL,
                    line TEXT NOT NULL,
                    created_at REAL NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS job_exports (
                    export_id TEXT PRIMARY KEY,
                    job_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    finished_at REAL,
                    file_path TEXT,
                    error TEXT
                )
                """
            )
            # Lightweight migrations for existing DB.
            self._ensure_column(conn, "jobs", "case_files_json", "TEXT")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_job_logs_job_id ON job_logs(job_id, id)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_jobs_created ON jobs(created_at)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_exports_job_id ON job_exports(job_id)")
            conn.commit()

    def _ensure_column(self, conn, table_name: str, column_name: str, column_type: str):
        rows = conn.execute(f"PRAGMA table_info({table_name})").fetchall()
        columns = {r[1] for r in rows}
        if column_name not in columns:
            conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_type}")

    def upsert_job(self, job: JobState):
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO jobs (
                    job_id, payload_json, status, created_at, started_at, finished_at,
                    progress_json, counts_json, output_file, case_files_json, error
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(job_id) DO UPDATE SET
                    payload_json=excluded.payload_json,
                    status=excluded.status,
                    created_at=excluded.created_at,
                    started_at=excluded.started_at,
                    finished_at=excluded.finished_at,
                    progress_json=excluded.progress_json,
                    counts_json=excluded.counts_json,
                    output_file=excluded.output_file,
                    case_files_json=excluded.case_files_json,
                    error=excluded.error
                """,
                job.to_db_tuple(),
            )
            conn.commit()

    def append_log(self, job_id: str, line: str, created_at: float):
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO job_logs(job_id, line, created_at) VALUES (?, ?, ?)",
                (job_id, line, float(created_at)),
            )
            conn.commit()

    def load_jobs(self, limit: int = 500, max_logs_per_job: int = MAX_LOGS_IN_MEMORY) -> List[JobState]:
        out = []
        with self._connect() as conn:
            rows = conn.execute(
                """SELECT * FROM jobs WHERE status IN ('pending', 'queued', 'running', 'canceling')
                   OR job_id IN (SELECT job_id FROM jobs ORDER BY created_at DESC LIMIT ?)
                   ORDER BY created_at DESC""",
                (int(limit),),
            ).fetchall()
            for row in rows:
                logs = conn.execute(
                    """
                    SELECT line FROM job_logs
                    WHERE job_id = ?
                    ORDER BY id DESC
                    LIMIT ?
                    """,
                    (row["job_id"], int(max_logs_per_job)),
                ).fetchall()
                logs = [x["line"] for x in reversed(logs)]
                job = JobState(
                    job_id=row["job_id"],
                    payload=_json_load(row["payload_json"], {}),
                    status=row["status"],
                    created_at=float(row["created_at"]),
                    started_at=row["started_at"],
                    finished_at=row["finished_at"],
                    logs=logs,
                    progress=_json_load(row["progress_json"], {}),
                    counts=_json_load(row["counts_json"], {}),
                    output_file=row["output_file"],
                    case_files=_json_load(row["case_files_json"], {}),
                    error=row["error"],
                )
                out.append(job)
        return out

    def create_export(self, export_id: str, job_id: str, status: str):
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO job_exports(export_id, job_id, status, created_at, finished_at, file_path, error)
                VALUES (?, ?, ?, ?, NULL, NULL, NULL)
                """,
                (export_id, job_id, status, float(time.time())),
            )
            conn.commit()

    def read_logs(self, job_id: str, offset: int, limit: int = 500):
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT line FROM job_logs WHERE job_id = ? ORDER BY id LIMIT ? OFFSET ?",
                (job_id, limit, offset),
            ).fetchall()
        return [row["line"] for row in rows]

    def stream_logs(self, job_id: str):
        with self._connect() as conn:
            cursor = conn.execute("SELECT line FROM job_logs WHERE job_id = ? ORDER BY id", (job_id,))
            for row in cursor:
                yield (row["line"] + "\n").encode("utf-8")

    def update_export(
        self,
        export_id: str,
        status: str,
        file_path: Optional[str] = None,
        error: Optional[str] = None,
        finished: bool = False,
    ):
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE job_exports
                SET status = ?, file_path = ?, error = ?, finished_at = ?
                WHERE export_id = ?
                """,
                (status, file_path, error, float(time.time()) if finished else None, export_id),
            )
            conn.commit()

    def get_export(self, export_id: str):
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM job_exports WHERE export_id = ?", (export_id,)).fetchone()
            return dict(row) if row else None

    def get_export_for_job(self, job_id: str, export_id: str):
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM job_exports WHERE job_id = ? AND export_id = ?",
                (job_id, export_id),
            ).fetchone()
            return dict(row) if row else None

    def get_latest_succeeded_export_for_job(self, job_id: str):
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT * FROM job_exports
                WHERE job_id = ? AND status = 'succeeded'
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (job_id,),
            ).fetchone()
            return dict(row) if row else None

    def terminal_jobs_before(self, cutoff_ts: float) -> List[str]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT job_id FROM jobs
                WHERE created_at < ? AND status IN (?, ?, ?)
                """,
                (float(cutoff_ts), *TERMINAL_JOB_STATUSES),
            ).fetchall()
            return [row["job_id"] for row in rows]

    def unsuccessful_job_ids(self) -> List[str]:
        with self._connect() as conn:
            rows = conn.execute("SELECT job_id FROM jobs WHERE status IN ('failed','canceled')").fetchall()
            return [row["job_id"] for row in rows]

    def clear_unsuccessful_job_artifacts(self, job_id: str):
        with self._connect() as conn:
            updated = conn.execute(
                "UPDATE jobs SET output_file=NULL,case_files_json='{}',counts_json=? WHERE job_id=? AND status IN ('failed','canceled') AND NOT EXISTS (SELECT 1 FROM job_exports WHERE job_id=? AND status IN ('pending','running'))",
                (json.dumps(_default_counts()), job_id, job_id),
            ).rowcount
            if updated != 1:
                raise HTTPException(status_code=409, detail="Job chưa đủ điều kiện dọn cache.")
            conn.execute("DELETE FROM job_exports WHERE job_id=?", (job_id,))

    def get_job_delete_info(self, job_id: str):
        with self._connect() as conn:
            row = conn.execute("SELECT status,payload_json,output_file,case_files_json FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
            return dict(row) if row else None

    def has_active_exports(self, job_id: str) -> bool:
        with self._connect() as conn:
            return conn.execute("SELECT 1 FROM job_exports WHERE job_id = ? AND status IN ('pending','running') LIMIT 1", (job_id,)).fetchone() is not None

    def recover_interrupted_exports(self):
        with self._connect() as conn:
            conn.execute("UPDATE job_exports SET status='failed', error=?, finished_at=? WHERE status IN ('pending','running')",
                         ("Backend đã khởi động lại trong khi xuất Excel. Hãy xuất lại.", time.time()))

    def delete_terminal_job(self, job_id: str):
        with self._connect() as conn:
            deleted = conn.execute("DELETE FROM jobs WHERE job_id = ? AND status IN (?, ?, ?) AND NOT EXISTS (SELECT 1 FROM job_exports WHERE job_id = ? AND status IN ('pending','running'))",
                                   (job_id, *TERMINAL_JOB_STATUSES, job_id)).rowcount
            if deleted != 1:
                raise HTTPException(status_code=409, detail="Job không còn ở trạng thái cho phép xóa.")
            conn.execute("DELETE FROM job_logs WHERE job_id = ?", (job_id,))
            conn.execute("DELETE FROM job_exports WHERE job_id = ?", (job_id,))

    def prune_pool_exports_before(self, cutoff_ts: float) -> List[str]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT export_id,file_path FROM job_exports WHERE job_id IN (?, ?) AND created_at < ? AND status IN ('succeeded','failed')",
                (*FILTER_POOL_IDS, cutoff_ts),
            ).fetchall()
            conn.executemany("DELETE FROM job_exports WHERE export_id = ?", [(row["export_id"],) for row in rows])
            return [row["file_path"] for row in rows if row["file_path"]]


class _Combo:
    def __init__(self, value):
        self._value = value

    def currentText(self):
        return self._value


class _Line:
    def __init__(self, value):
        self._value = value

    def text(self):
        return self._value


class _Check:
    def __init__(self, value=False):
        self._value = bool(value)

    def isChecked(self):
        return self._value


class _Label:
    def __init__(self, value="0"):
        self._value = str(value)

    def setText(self, value):
        self._value = str(value)

    def text(self):
        return self._value


class _StatusText:
    def __init__(self, manager, job_id):
        self.manager = manager
        self.job_id = job_id

    def append(self, msg):
        self.manager.append_log(self.job_id, str(msg))

    def toPlainText(self):
        job = self.manager.get_job(self.job_id)
        if not job:
            return ""
        return "\n".join(job.logs)


class _BridgeUI:
    def __init__(self, payload: Dict, manager, job_id: str):
        self._manager = manager
        self._job_id = job_id
        source_types = set(payload.get("source_types", []))
        cache_dir = ARTIFACTS_DIR / job_id / "cases"
        cache_dir.mkdir(parents=True, exist_ok=True)
        self.envCombobox = _Combo(payload["env"])
        # Older queued jobs stored the whole file stem in office_code.
        self.customer_root = BASE_DIR
        self.customer_file = payload.get("customer_file") or f'{payload["office_code"]}.txt'
        self.customer_count = payload.get("customer_count")
        self.officeCode = _Combo(office_from_filename(self.customer_file))
        self.fromDate = _Line(payload["from_date"])
        self.toDtae = _Line(payload["to_date"])
        self.MRI = _Check("MRI" in source_types)
        self.FRT = _Check("FRT" in source_types)
        self.DMT = _Check("DMT" in source_types)
        self.TBP = _Check("TBP" in source_types)
        self.statusText = _StatusText(manager, job_id)
        self.single_case_count = _Label("0")
        self.split_case_count = _Label("0")
        self.split_manual_case_count = _Label("0")
        self.group_case_count = _Label("0")
        self.supplement_case_count = _Label("0")
        self.skip_excel_export = True
        self.web_output_dir = str(cache_dir)
        self.web_case_files = {}

    def cancel_requested(self):
        job = self._manager.get_job(self._job_id)
        return job is None or job.status == "canceling"

    def report_progress(self, progress):
        self._manager.update_progress(self._job_id, progress)


class JobManager:
    def __init__(self):
        self._lock = threading.Lock()
        self._jobs: Dict[str, JobState] = {}
        self._queue: "queue.Queue[str]" = queue.Queue()
        self._export_queue: "queue.Queue[Dict]" = queue.Queue()
        self._store = JobStore(STATE_DB)
        self._cache_locks: Dict[str, threading.Lock] = {}
        self._schema_cache: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self._deleting_jobs = set()
        self._job_readers: Dict[str, int] = {}
        self._pool_readers: Dict[str, int] = {}
        self._export_dependencies: Dict[str, List[str]] = {}
        self._cleanup_requested = threading.Event()

        self._store.recover_interrupted_exports()
        self._recover_deleted_artifacts(startup=True)
        self._load_from_store()
        if self._prune_old_jobs():
            self._cleanup_requested.set()

        self._worker = threading.Thread(target=self._worker_loop, daemon=True)
        self._worker.start()

        self._export_worker = threading.Thread(target=self._export_worker_loop, daemon=True)
        self._export_worker.start()

        self._retention = threading.Thread(target=self._retention_loop, daemon=True)
        self._retention.start()

    def _load_from_store(self):
        loaded = self._store.load_jobs(limit=1000)
        with self._lock:
            for job in sorted(loaded, key=lambda item: item.created_at):
                self._jobs[job.job_id] = job
                if job.status in ("running", "canceling"):
                    job.status = "failed"
                    job.finished_at = time.time()
                    job.error = "Backend đã khởi động lại khi batch đang xử lý. Có thể chạy lại batch."
                    self._store.upsert_job(job)
                    line = f"[{datetime.now():%H:%M:%S}] [ERR] {job.error}"
                    job.logs.append(line)
                    self._store.append_log(job.job_id, line, time.time())
                elif job.status in ("pending", "queued"):
                    job.status = "pending"
                    self._queue.put(job.job_id)

    def _retention_loop(self):
        pending_cleanup = False
        while True:
            self._cleanup_requested.wait(timeout=5 if pending_cleanup else 3600)
            self._cleanup_requested.clear()
            pending_cleanup = self._prune_old_jobs()

    def _prune_old_jobs(self):
        cutoff = time.time() - (RETENTION_DAYS * 24 * 3600)
        for path in self._store.prune_pool_exports_before(cutoff):
            if path:
                target = Path(path).resolve()
                if any(target.is_relative_to((ARTIFACTS_DIR / pool_id / "exports").resolve()) for pool_id in FILTER_POOL_IDS):
                    try:
                        target.unlink(missing_ok=True)
                    except OSError:
                        pass
        pending_cleanup = self._recover_deleted_artifacts()
        pending_cleanup = self._clear_unsuccessful_jobs() or pending_cleanup
        for job_id in self._store.terminal_jobs_before(cutoff):
            try:
                self.delete_job(job_id, allow_unloaded=True, automatic=True)
            except (HTTPException, OSError, ValueError):
                # A download, export or pool query may still be using this job.
                # It remains eligible at the next retention pass.
                continue
        return pending_cleanup

    @contextmanager
    def read_job_scope(self, job_id: str):
        """Reserve a job or environment while a request uses its data."""
        env = FILTER_POOL_IDS.get(job_id)
        readers = self._pool_readers if env else self._job_readers
        key = env or job_id
        with self._lock:
            if not env:
                if job_id in self._deleting_jobs:
                    raise HTTPException(status_code=409, detail="Job đang được xóa.")
                if job_id not in self._jobs:
                    raise HTTPException(status_code=404, detail="job not found")
            readers[key] = readers.get(key, 0) + 1
        try:
            yield
        finally:
            with self._lock:
                self._release_reader_locked(readers, key)

    @staticmethod
    def _release_reader_locked(readers: Dict[str, int], key: str):
        count = readers.get(key, 0)
        if count <= 1:
            readers.pop(key, None)
        else:
            readers[key] = count - 1

    @staticmethod
    def _owned_artifact_directory(job_id: str) -> Path:
        if not re.fullmatch(r"[A-Za-z0-9_-]+", job_id) or job_id in FILTER_POOL_IDS:
            raise HTTPException(status_code=400, detail="Job ID không hợp lệ để dọn dữ liệu.")
        root = ARTIFACTS_DIR.resolve()
        path = root / job_id
        if path.resolve() != path:
            raise HTTPException(status_code=409, detail="Thư mục cache của job không hợp lệ để xóa.")
        return path

    def _recover_deleted_artifacts(self, startup=False):
        root = ARTIFACTS_DIR.resolve()
        pending_cleanup = False
        for path in root.glob(".deleted-*"):
            match = re.fullmatch(r"\.deleted-([A-Za-z0-9_-]+)-([0-9a-f]{32})", path.name)
            if not match or path.resolve() != path:
                continue
            job_id = match.group(1)
            with self._lock:
                if job_id in self._deleting_jobs:
                    continue
            try:
                if self._store.get_job_delete_info(job_id):
                    if startup:
                        original = self._owned_artifact_directory(job_id)
                        if not original.exists():
                            path.rename(original)
                else:
                    shutil.rmtree(path)
            except (OSError, HTTPException):
                continue
        for path in root.glob(".discarded-*"):
            match = re.fullmatch(r"\.discarded-([A-Za-z0-9_-]+)-([0-9a-f]{32})", path.name)
            if not match or path.resolve() != path:
                continue
            job_id = match.group(1)
            with self._lock:
                if self._job_readers.get(job_id) or job_id in self._deleting_jobs:
                    pending_cleanup = True
                    continue
            info = self._store.get_job_delete_info(job_id)
            if info and info["status"] not in UNSUCCESSFUL_JOB_STATUSES:
                continue
            try:
                shutil.rmtree(path)
            except OSError:
                pending_cleanup = True
        return pending_cleanup

    def _clear_unsuccessful_jobs(self):
        pending_cleanup = False
        for job_id in self._store.unsuccessful_job_ids():
            try:
                pending_cleanup = self._clear_unsuccessful_job_artifacts(job_id) or pending_cleanup
            except (HTTPException, OSError, ValueError):
                # A busy or locked artifact stays eligible for the next pass.
                pending_cleanup = True
        return pending_cleanup

    def _clear_unsuccessful_job_artifacts(self, job_id: str):
        artifact_dir = self._owned_artifact_directory(job_id)
        with self._lock:
            job = self._jobs.get(job_id)
            info = self._store.get_job_delete_info(job_id)
            if not info or info["status"] not in UNSUCCESSFUL_JOB_STATUSES:
                return False
            if job and job.status not in UNSUCCESSFUL_JOB_STATUSES:
                return False
            if not artifact_dir.exists() and not info.get("output_file") and not _json_load(info.get("case_files_json"), {}):
                # A previously cleared failure has no files left to clean.
                return False
            if job_id in self._deleting_jobs or self._job_readers.get(job_id) or self._store.has_active_exports(job_id):
                return True
            self._job_readers[job_id] = 1

        quarantine = artifact_dir.parent / f".discarded-{job_id}-{uuid.uuid4().hex}"
        moved = False
        committed = False
        try:
            if artifact_dir.exists():
                artifact_dir.rename(quarantine)
                moved = True
            with self._lock:
                self._store.clear_unsuccessful_job_artifacts(job_id)
                committed = True
                job = self._jobs.get(job_id)
                if job:
                    job.case_files = {}
                    job.output_file = None
                    job.counts = _default_counts()
                self._cache_locks.pop(job_id, None)
                for key in [key for key in self._schema_cache if key[0] == job_id]:
                    self._schema_cache.pop(key, None)
            if moved:
                shutil.rmtree(quarantine)
        finally:
            try:
                if moved and not committed and quarantine.exists():
                    quarantine.rename(artifact_dir)
            finally:
                with self._lock:
                    self._release_reader_locked(self._job_readers, job_id)
        return False

    def delete_job(self, job_id: str, *, allow_unloaded=False, automatic=False) -> Dict[str, Any]:
        artifact_dir = self._owned_artifact_directory(job_id)
        with self._lock:
            if job_id in self._deleting_jobs:
                raise HTTPException(status_code=409, detail="Job đang được xóa.")
            job = self._jobs.get(job_id)
            if not job and not allow_unloaded:
                raise HTTPException(status_code=404, detail="job not found")
            info = self._store.get_job_delete_info(job_id)
            if not info:
                raise HTTPException(status_code=404, detail="job not found")
            status = job.status if job else info["status"]
            payload = job.payload if job else _json_load(info["payload_json"], {})
            if status not in TERMINAL_JOB_STATUSES or info["status"] not in TERMINAL_JOB_STATUSES:
                raise HTTPException(status_code=409, detail="Chỉ xóa được job đã kết thúc. Batch đang chạy/chờ/dừng phải hoàn tất trước.")
            if not automatic and (status != "succeeded" or info["status"] != "succeeded"):
                raise HTTPException(status_code=409, detail="Chỉ job Success cần xóa thủ công; job lỗi hoặc đã hủy được dọn tự động.")
            if self._job_readers.get(job_id) or self._pool_readers.get(payload.get("env")) or self._store.has_active_exports(job_id):
                raise HTTPException(status_code=409, detail="Job đang được đọc, tải xuống hoặc xuất Excel (có thể qua pool). Hãy thử lại sau.")
            self._deleting_jobs.add(job_id)

        external_files_retained = set()
        quarantine = artifact_dir.parent / f".deleted-{job_id}-{uuid.uuid4().hex}"
        moved = False
        committed = False
        released_bytes = 0
        cleanup_pending = False
        try:
            case_files = _json_load(info.get("case_files_json"), {}) or {}
            for raw_path in [info.get("output_file"), *case_files.values()]:
                if raw_path:
                    path = Path(raw_path).resolve()
                    if not path.is_relative_to(artifact_dir) and path.is_file():
                        external_files_retained.add(path)
            if artifact_dir.exists():
                artifact_dir.rename(quarantine)
                moved = True
            self._store.delete_terminal_job(job_id)
            committed = True
            with self._lock:
                self._jobs.pop(job_id, None)
                self._cache_locks.pop(job_id, None)
                for key in [key for key in self._schema_cache if key[0] == job_id]:
                    self._schema_cache.pop(key, None)
            if moved:
                try:
                    released_bytes = sum(path.stat().st_size for path in quarantine.rglob("*") if not path.is_symlink() and path.is_file())
                    shutil.rmtree(quarantine)
                except OSError:
                    released_bytes = 0
                    cleanup_pending = True  # retention retries the remaining directory
            return {"job_id": job_id, "status": "deleted", "released_bytes": released_bytes,
                    "cleanup_pending": cleanup_pending, "external_files_retained": len(external_files_retained)}
        except OSError as exc:
            raise HTTPException(status_code=409, detail="Không thể dọn thư mục job. Có thể file đang mở; hãy thử lại sau.") from exc
        finally:
            try:
                if moved and not committed and quarantine.exists():
                    quarantine.rename(artifact_dir)
            finally:
                with self._lock:
                    self._deleting_jobs.discard(job_id)

    def submit(self, payload: Dict) -> str:
        job_id = uuid.uuid4().hex[:12]
        job = JobState(job_id=job_id, payload=payload)
        with self._lock:
            self._jobs[job_id] = job
            self._store.upsert_job(job)
            self.append_log_locked(job, "Đã thêm batch vào hàng chờ.")
            self._queue.put(job_id)
        return job_id

    def cancel(self, job_id: str):
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                raise HTTPException(status_code=404, detail="job not found")
            if job.status in ("pending", "queued"):
                job.status = "canceled"
                job.finished_at = time.time()
                message = "Đã hủy batch trong hàng chờ."
            elif job.status == "running":
                job.status = "canceling"
                message = "Đã yêu cầu dừng. Đang chờ các thao tác hiện tại kết thúc an toàn."
            elif job.status in ("canceling", "canceled"):
                return {"job_id": job_id, "status": job.status}
            else:
                raise HTTPException(status_code=409, detail="Batch đã kết thúc; không thể hủy.")
            self.append_log_locked(job, message)
            if job.status == "canceled":
                self._cleanup_requested.set()
            return {"job_id": job_id, "status": job.status}

    def retry(self, job_id: str):
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                raise HTTPException(status_code=404, detail="job not found")
            if job.status not in ("failed", "canceled"):
                raise HTTPException(status_code=409, detail="Chỉ chạy lại batch lỗi hoặc đã hủy.")
            payload = dict(job.payload)
        return self.submit(payload)

    def update_progress(self, job_id: str, progress: Dict):
        with self._lock:
            job = self._jobs.get(job_id)
            if job:
                job.progress.update(progress)
                self._store.upsert_job(job)

    def job_snapshot(self, job: JobState, queue_position=None):
        now = job.finished_at or time.time()
        counts = _default_counts()
        counts.update(job.counts or {})
        return {
            "job_id": job.job_id, "status": job.status, "payload": dict(job.payload),
            "created_at": _iso(job.created_at), "started_at": _iso(job.started_at),
            "finished_at": _iso(job.finished_at), "progress": dict(job.progress), "counts": counts,
            "queue_position": queue_position,
            "elapsed_seconds": max(0, now - job.started_at) if job.started_at else 0,
            "waiting_seconds": max(0, (job.started_at or now) - job.created_at),
            "last_log": job.logs[-1] if job.logs else "",
            "has_output": job.status == "succeeded" and bool(job.output_file or job.case_files), "error": job.error,
        }

    def snapshots(self):
        with self._lock:
            jobs = sorted((job for job in self._jobs.values() if job.job_id not in self._deleting_jobs), key=lambda job: job.created_at)
            positions = {job.job_id: index + 1 for index, job in enumerate(
                job for job in jobs if job.status in ("pending", "queued")
            )}
            return [self.job_snapshot(job, positions.get(job.job_id)) for job in reversed(jobs)]

    def get_job(self, job_id: str) -> Optional[JobState]:
        with self._lock:
            return None if job_id in self._deleting_jobs else self._jobs.get(job_id)

    def list_jobs(self) -> List[JobState]:
        with self._lock:
            return sorted((job for job in self._jobs.values() if job.job_id not in self._deleting_jobs), key=lambda j: j.created_at, reverse=True)

    def append_log(self, job_id: str, msg: str):
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                return
            self.append_log_locked(job, msg)

    def append_log_locked(self, job: JobState, msg: str):
        line = f"[{datetime.now():%H:%M:%S}] {msg}"
        job.logs.append(line)
        if len(job.logs) > MAX_LOGS_IN_MEMORY:
            overflow = len(job.logs) - MAX_LOGS_IN_MEMORY
            job.logs = job.logs[-MAX_LOGS_IN_MEMORY:]
            job.logs_dropped += overflow
        self._update_progress_from_log(job, msg)
        self._store.upsert_job(job)
        self._store.append_log(job.job_id, line, time.time())

    def _update_progress_from_log(self, job: JobState, msg: str):
        job.progress["last_activity_at"] = _iso(time.time())
        for marker, stage in (
            ("Start processing", "Chuẩn bị"), ("Calling API", "Lấy dữ liệu API"),
            ("Merging parts", "Gộp dữ liệu"), ("Done processing data", "Lưu dữ liệu case"),
            ("Processing case data", "Phân loại case"),
            ("Done cache case files", "Chuẩn bị kết quả"),
        ):
            if marker in msg:
                job.progress["stage"] = stage
        tune_match = re.search(r"done=(\d+)/(\d+)\s+units=(\d+)/(\d+)", msg)
        if tune_match:
            job.progress["tasks_done"] = int(tune_match.group(1))
            job.progress["tasks_total"] = int(tune_match.group(2))
            job.progress["units_done"] = int(tune_match.group(3))
            job.progress["units_total"] = int(tune_match.group(4))

        perf_match = re.search(r"p95=([0-9.]+)ms err=([0-9.]+)%", msg)
        if perf_match:
            job.progress["p95_latency_ms"] = float(perf_match.group(1))
            job.progress["error_rate"] = float(perf_match.group(2))

        fetch_match = re.search(r"tasks=(\d+)\s+rows=(\d+)\s+parts=(\d+)", msg)
        if fetch_match:
            job.progress["tasks_done"] = int(fetch_match.group(1))
            job.progress["rows_received"] = int(fetch_match.group(2))
            job.progress["parts_written"] = int(fetch_match.group(3))

    def _worker_loop(self):
        while True:
            job_id = self._queue.get()
            try:
                self._execute(job_id)
            finally:
                self._queue.task_done()

    def _export_worker_loop(self):
        while True:
            item = self._export_queue.get()
            try:
                self._execute_export(item["job_id"], item["export_id"], context=item.get("context") or {})
            finally:
                self._export_queue.task_done()

    def create_export(
        self,
        job_id: str,
        context: Optional[Dict[str, Any]] = None,
    ) -> Dict:
        with self.read_job_scope(job_id):
            return self._create_export(job_id, context)

    def _create_export(self, job_id: str, context: Optional[Dict[str, Any]]) -> Dict:
        pool = job_id in FILTER_POOL_IDS
        job = self.get_job(job_id)

        if not pool and not job:
            raise HTTPException(
                status_code=404,
                detail="job not found",
            )

        if not pool and job.status != "succeeded":
            raise HTTPException(
                status_code=400,
                detail="job is not completed",
            )

        export_context: Dict[str, Any] = {}
        context = context or {}
        if pool:
            context = {**context, "sheet": context.get("sheet") or self.default_filter_sheet(job_id)}

        if context:
            sheet = (
                str(
                    context.get("sheet") or ""
                ).strip()
                or self.default_filter_sheet(job_id)
            )

            filter_expr = str(
                context.get("filter_expr") or ""
            ).strip()

            if pool:
                try:
                    jobs, schema, _ = self._filter_pool_context(job_id, sheet, context.get("pool_job_ids"))
                except ValueError as exc:
                    raise HTTPException(status_code=400, detail=str(exc)) from exc
                if not jobs:
                    raise HTTPException(status_code=400, detail="Không có dữ liệu pool để xuất Excel.")
                validation = validate_expression(filter_expr, schema["columns"])
                if not validation["valid"]:
                    raise HTTPException(status_code=400, detail={"message": "filter expression is invalid", "errors": validation["errors"]})
            else:
                validation, schema = self._compile_filter_expr(job_id, sheet, filter_expr)
            post_filter = validate_expression(context.get("post_filter_expr", ""), schema["columns"])
            if not post_filter["valid"]:
                raise HTTPException(status_code=400, detail={"message": "post-filter expression is invalid", "errors": post_filter["errors"]})

            grouping = self._resolve_grouping(
                schema,
                group_enabled=bool(
                    context.get("group_enabled")
                ),
                group_fields=(
                    context.get("group_fields")
                    or []
                ),
                group_field=str(
                    context.get("group_field")
                    or ""
                ),
                distinct_field=str(
                    context.get("distinct_field")
                    or ""
                ),
                distinct_fields=context.get("distinct_fields") or [],
                min_distinct=(
                    context.get("min_distinct")
                    or 2
                ),
            )
            view_mode = context.get("view_mode", "")
            if view_mode not in ("", "rows", "grouped"):
                raise HTTPException(status_code=400, detail="Chế độ kết quả không hợp lệ.")
            if view_mode == "grouped" and not grouping:
                raise HTTPException(status_code=400, detail="Grouped cần Group condition đã áp dụng.")
            if view_mode == "grouped" and post_filter["normalized_expression"]:
                raise HTTPException(status_code=400, detail="Không áp điều kiện tra dòng lên bảng Grouped.")

            resolved_group_fields = (
                grouping["group_fields"]
                if grouping
                else []
            )

            export_context = {
                "sheet": sheet,
                "filter_expr": validation.get(
                    "normalized_expression",
                    "",
                ),
                "post_filter_expr": post_filter["normalized_expression"],
                "view_mode": view_mode,
                "search": context.get("search", ""),
                "search_field": context.get("search_field", ""),
                "group_enabled": bool(grouping),
                "group_fields": (
                    resolved_group_fields
                ),
                "group_field": (
                    resolved_group_fields[0]
                    if resolved_group_fields
                    else ""
                ),
                "distinct_field": (
                    grouping["distinct_field"]
                    if grouping
                    else ""
                ),
                "distinct_fields": grouping["distinct_fields"] if grouping else [],
                "min_distinct": (
                    grouping["min_distinct"]
                    if grouping
                    else 2
                ),
            }
            if pool:
                export_context["pool_job_ids"] = [job.job_id for job in jobs]

        export_id = uuid.uuid4().hex[:10]
        dependencies = list(dict.fromkeys(export_context.get("pool_job_ids", [job_id])))
        with self._lock:
            for source_id in dependencies:
                self._job_readers[source_id] = self._job_readers.get(source_id, 0) + 1
            self._export_dependencies[export_id] = dependencies
        try:
            self._store.create_export(export_id, job_id, "pending")
            self._export_queue.put({"job_id": job_id, "export_id": export_id, "context": export_context})
        except Exception:
            self._release_export_dependencies(export_id)
            raise

        return {
            "export_id": export_id,
            "status": "pending",
        }

    def get_export(self, job_id: str, export_id: str) -> Dict:
        row = self._store.get_export_for_job(job_id, export_id)
        if not row:
            raise HTTPException(status_code=404, detail="export not found")
        return row

    def _release_export_dependencies(self, export_id: str):
        with self._lock:
            for job_id in self._export_dependencies.pop(export_id, []):
                self._release_reader_locked(self._job_readers, job_id)

    def _execute_export(self, job_id: str, export_id: str, context: Optional[Dict[str, Any]] = None):
        try:
            self._store.update_export(export_id, "running", finished=False)
            out_path = self._build_export_file(job_id, export_id, context=context or {})
            self._store.update_export(export_id, "succeeded", file_path=out_path, finished=True)
        except Exception as exc:
            self._store.update_export(export_id, "failed", error=self._friendly_export_error(exc), finished=True)
        finally:
            self._release_export_dependencies(export_id)

    def _friendly_export_error(self, exc: Exception) -> str:
        text = str(exc).strip() or exc.__class__.__name__
        lowered = text.lower()
        if "permission denied" in lowered:
            return "Khong the ghi file Excel. Hay dong file dang mo roi thu lai."
        if "no sheet data to export" in lowered:
            return "Khong co du lieu sheet de xuat Excel."
        if "job not found" in lowered:
            return "Khong tim thay job de xuat Excel."
        return text

    def _unique_export_sheet_title(self, used_names: set, base_name: str, part_idx: int, force_suffix: bool) -> str:
        base = _safe_sheet_name(base_name, len(used_names) + 1)
        suffix = f"_{part_idx}" if force_suffix or part_idx > 1 else ""
        max_base_len = max(1, EXCEL_SHEET_TITLE_LIMIT - len(suffix))
        candidate = f"{base[:max_base_len]}{suffix}"
        seq = 1
        while candidate in used_names:
            extra = f"_{seq}"
            max_base_len = max(1, EXCEL_SHEET_TITLE_LIMIT - len(suffix) - len(extra))
            candidate = f"{base[:max_base_len]}{suffix}{extra}"
            seq += 1
        used_names.add(candidate)
        return candidate

    def _new_export_sheet(self, workbook, used_names: set, base_name: str, part_idx: int, force_suffix: bool, columns: List[str]):
        title = self._unique_export_sheet_title(used_names, base_name, part_idx, force_suffix)
        ws = workbook.add_worksheet(title)
        ws._export_next_row = 0
        if columns:
            ws.write_row(0, 0, [str(c) for c in columns])
            ws._export_next_row = 1
        return ws

    @staticmethod
    def _frame_to_rows(frame: pd.DataFrame) -> List[List[Any]]:
        # Vectorized NaN -> None conversion; .tolist() coerces numpy scalars to
        # native Python types (str/int/float/Timestamp/None) that xlsxwriter writes
        # directly. Avoids per-cell Python calls which dominated the old export cost.
        if frame.empty:
            return []
        obj = frame.astype(object).where(pd.notna(frame), None)
        return obj.values.tolist()

    def _write_rows_to_sheet(self, ws, rows: List[List[Any]]) -> None:
        next_row = ws._export_next_row
        write_row = ws.write_row
        for row in rows:
            write_row(next_row, 0, row)
            next_row += 1
        ws._export_next_row = next_row

    def _dataset_columns_for_path(self, data_path: Path) -> List[str]:
        if data_path.suffix.lower() == ".parquet":
            if pq is not None:
                return list(pq.ParquetFile(data_path).schema_arrow.names)
            return list(pd.read_parquet(data_path, engine="pyarrow").columns)
        return list(pd.read_csv(data_path, nrows=0).columns)

    def _iter_dataset_batches(self, data_path: Path, columns: List[str]):
        if data_path.suffix.lower() == ".parquet":
            if pq is not None:
                parquet_file = pq.ParquetFile(data_path)
                for batch in parquet_file.iter_batches(batch_size=EXPORT_BATCH_SIZE, columns=columns or None):
                    yield batch.to_pandas()
                return
            yield pd.read_parquet(data_path, engine="pyarrow", columns=columns or None)
            return

        for chunk in pd.read_csv(data_path, chunksize=EXPORT_BATCH_SIZE):
            yield chunk.reindex(columns=columns)

    def _append_dataframe_to_workbook(
        self,
        workbook,
        used_names: set,
        base_name: str,
        df: pd.DataFrame,
        columns: List[str],
    ) -> int:
        columns = [col for col in (columns or df.columns.tolist()) if not str(col).startswith("CASE_")]
        frame = df.reindex(columns=columns)
        total_rows = int(len(frame.index))
        part_count = max(1, int(math.ceil(total_rows / float(EXCEL_EXPORT_MAX_ROWS)))) if total_rows else 1
        rows_written = 0

        for part_idx in range(1, part_count + 1):
            ws = self._new_export_sheet(workbook, used_names, base_name, part_idx, part_count > 1, columns)
            part_frame = frame.iloc[rows_written : rows_written + EXCEL_EXPORT_MAX_ROWS]
            self._write_rows_to_sheet(ws, self._frame_to_rows(part_frame))
            rows_written += int(len(part_frame.index))

        return rows_written

    def _append_dataset_path_to_workbook(
        self,
        workbook,
        used_names: set,
        base_name: str,
        data_path: Path,
        expected_rows: Optional[int] = None,
    ) -> int:
        columns = [col for col in self._dataset_columns_for_path(data_path) if not str(col).startswith("CASE_")]
        part_count = 0
        rows_in_current_sheet = EXCEL_EXPORT_MAX_ROWS
        ws = None
        rows_written = 0
        force_suffix = bool(expected_rows and expected_rows > EXCEL_EXPORT_MAX_ROWS)

        for batch_df in self._iter_dataset_batches(data_path, columns):
            if batch_df.empty and rows_written:
                continue
            batch_df = batch_df.reindex(columns=columns)
            offset = 0
            while offset < len(batch_df.index):
                if ws is None or rows_in_current_sheet >= EXCEL_EXPORT_MAX_ROWS:
                    part_count += 1
                    ws = self._new_export_sheet(workbook, used_names, base_name, part_count, force_suffix or part_count > 1, columns)
                    rows_in_current_sheet = 0
                remaining = EXCEL_EXPORT_MAX_ROWS - rows_in_current_sheet
                part_df = batch_df.iloc[offset : offset + remaining]
                self._write_rows_to_sheet(ws, self._frame_to_rows(part_df))
                chunk_rows = int(len(part_df.index))
                rows_written += chunk_rows
                rows_in_current_sheet += chunk_rows
                offset += chunk_rows

        if part_count == 0:
            self._new_export_sheet(workbook, used_names, base_name, 1, force_suffix, columns)

        return rows_written

    def _append_frames_to_workbook(self, workbook, used_names: set, sheet_name: str, frames, columns: List[str]):
        """Write consecutive batches to one logical worksheet, splitting only at the row limit."""
        columns = [col for col in columns if not str(col).startswith("CASE_")]
        part = 0
        ws = None
        rows_in_sheet = 0
        for frame in frames:
            frame = frame.reindex(columns=columns)
            offset = 0
            while offset < len(frame):
                if ws is None or rows_in_sheet == EXCEL_EXPORT_MAX_ROWS:
                    part += 1
                    ws = self._new_export_sheet(workbook, used_names, sheet_name, part, part > 1, columns)
                    rows_in_sheet = 0
                take = min(EXCEL_EXPORT_MAX_ROWS - rows_in_sheet, EXPORT_BATCH_SIZE, len(frame) - offset)
                self._write_rows_to_sheet(ws, self._frame_to_rows(frame.iloc[offset:offset + take]))
                offset += take
                rows_in_sheet += take
        if ws is None:
            self._new_export_sheet(workbook, used_names, sheet_name, 1, False, columns)

    def _build_export_file(self, job_id: str, export_id: str, context: Optional[Dict[str, Any]] = None) -> str:
        job = self.get_job(job_id)
        if not job and job_id not in FILTER_POOL_IDS:
            raise Exception("job not found")

        export_dir = ARTIFACTS_DIR / job_id / "exports"
        export_dir.mkdir(parents=True, exist_ok=True)
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        out_file = export_dir / f"export_{export_id}_{ts}.xlsx"
        tmp_file = export_dir / f"export_{export_id}_{ts}.tmp.xlsx"
        workbook = xlsxwriter.Workbook(
            str(tmp_file),
            {"constant_memory": True, "default_date_format": "yyyy-mm-dd hh:mm:ss", "strings_to_formulas": False, "strings_to_urls": False},
        )
        used_sheet_names = set()
        workbook_closed = False

        try:
            context = context or {}
            view_mode = context.get("view_mode", "")
            search = context.get("search", "")
            search_field = context.get("search_field", "")
            if job_id in FILTER_POOL_IDS:
                sheet = context.get("sheet") or self.default_filter_sheet(job_id)
                jobs, schema, _, validation, grouping = self._pool_filter_config(
                    job_id, sheet, context.get("filter_expr", ""),
                    context.get("group_enabled", False), context.get("group_fields"), context.get("group_field", ""),
                    context.get("distinct_field", ""), context.get("distinct_fields"), context.get("min_distinct", 2),
                    job_ids=context.get("pool_job_ids"),
                )
                grouped = view_mode == "grouped"
                columns = POOL_SOURCE_COLUMNS + (grouping["group_fields"] + GROUP_SUMMARY_COLUMNS if grouped else schema["columns"])
                post_filter = validate_expression(context.get("post_filter_expr", ""), schema["columns"])
                if not post_filter["valid"]:
                    raise ValueError("Điều kiện tra dòng không hợp lệ.")
                extra_fields = post_filter["referenced_columns"] + ([search_field] if view_mode == "rows" else [])

                def batches():
                    for source_job, path, frame in self._pool_filtered_jobs(jobs, sheet, validation, grouping, extra_fields):
                        provenance = self._pool_source_values(source_job)
                        if grouped:
                            records = [{**provenance, **row} for row in self._build_group_summary_rows(frame, grouping)]
                            records = self._search_grouped_rows(records, grouping["group_fields"], search, POOL_SOURCE_COLUMNS)
                            yield pd.DataFrame(records, columns=columns)
                        else:
                            if post_filter["normalized_expression"]:
                                local_schema = self._get_dataset_schema(source_job.job_id, sheet)
                                frame = frame.loc[apply_to_dataframe(frame, post_filter["ast"], local_schema["column_info"])]
                            if view_mode == "rows":
                                frame = self._search_rows(frame, search, search_field, provenance=provenance)
                            if not frame.empty:
                                yield self._hydrate_pool_rows(source_job, path, frame.index.tolist(), schema["columns"])

                self._append_frames_to_workbook(workbook, used_sheet_names, sheet, batches(), columns)
            elif context.get("sheet"):
                sheet = str(context.get("sheet") or ALL_SHEETS_NAME)
                filter_expr = str(context.get("filter_expr") or "")
                df, _, schema, _, grouping, grouped_rows = self.materialize_query_frame(
                    job_id,
                    sheet,
                    filter_expr=filter_expr,
                    group_enabled=bool(
                        context.get(
                            "group_enabled"
                        )
                    ),
                    group_fields=(
                        context.get(
                            "group_fields"
                        )
                        or []
                    ),
                    group_field=str(
                        context.get(
                            "group_field"
                        )
                        or ""
                    ),
                    distinct_field=str(
                        context.get(
                            "distinct_field"
                        )
                        or ""
                    ),
                    distinct_fields=context.get("distinct_fields") or [],
                    min_distinct=(
                        context.get(
                            "min_distinct"
                        )
                        or 2
                    ),
                    with_summary=view_mode == "grouped",
                )
                post_filter = validate_expression(context.get("post_filter_expr", ""), schema["columns"])
                if not post_filter["valid"]:
                    raise ValueError("Điều kiện tra dòng không hợp lệ.")
                if post_filter["normalized_expression"]:
                    df = df.loc[apply_to_dataframe(df, post_filter["ast"], schema["column_info"])]
                columns = schema["columns"]
                if view_mode == "grouped":
                    columns = grouping["group_fields"] + GROUP_SUMMARY_COLUMNS
                    df = pd.DataFrame(self._search_grouped_rows(grouped_rows, grouping["group_fields"], search), columns=columns)
                elif view_mode == "rows":
                    df = self._search_rows(df, search, search_field)
                output_sheet = "filtered_results" if sheet == ALL_SHEETS_NAME else sheet
                self._append_frames_to_workbook(
                    workbook,
                    used_sheet_names,
                    output_sheet,
                    [df],
                    columns,
                )
            else:
                meta = self.ensure_result_cache(job_id)
                sheet_map = [
                    (x.get("name"), x.get("path"), x.get("row_count"))
                    for x in meta.get("sheets", [])
                ]
                if not sheet_map:
                    raise Exception("no sheet data to export")

                exported_any_sheet = False
                for sheet_name, path, row_count in sheet_map:
                    if not sheet_name or not path:
                        continue
                    data_path = Path(path)
                    if not data_path.exists():
                        continue
                    self._append_dataset_path_to_workbook(
                        workbook,
                        used_sheet_names,
                        str(sheet_name),
                        data_path,
                        expected_rows=int(row_count or 0),
                    )
                    exported_any_sheet = True

                if not exported_any_sheet:
                    raise Exception("no sheet data to export")

            workbook.close()
            workbook_closed = True
            if not tmp_file.exists() or tmp_file.stat().st_size <= 0:
                raise Exception("Excel export created an empty file")
            tmp_file.replace(out_file)
            return str(out_file)
        except Exception:
            if not workbook_closed:
                try:
                    workbook.close()
                except Exception:
                    pass
            for candidate in (tmp_file, out_file):
                if candidate.exists():
                    try:
                        candidate.unlink()
                    except OSError:
                        pass
            raise

    def _execute(self, job_id: str):
        with self._lock:
            job = self._jobs.get(job_id)
            if not job or job.status not in ("pending", "queued"):
                return
            job.status = "running"
            job.started_at = time.time()
            self._store.upsert_job(job)

        output_file = None
        case_files = {}

        try:
            ui = _BridgeUI(job.payload, self, job_id)
            process.onFuncButtonClick(ui, None, True)
            if ui.cancel_requested():
                raise PipelineCancelled()
            case_files = dict(getattr(ui, "web_case_files", {}) or {})

            counts = {
                "single_case": int(ui.single_case_count.text()),
                "split_case": int(ui.split_case_count.text()),
                "split_case_manual": int(ui.split_manual_case_count.text()),
                "group_case": int(ui.group_case_count.text()),
                "supplement_case": int(ui.supplement_case_count.text()),
            }

            with self._lock:
                job = self._jobs.get(job_id)
                if not job:
                    return
                if job.status == "canceling":
                    raise PipelineCancelled()
                job.counts = counts
                job.output_file = output_file
                job.case_files = case_files
                self._store.upsert_job(job)

            # Publish succeeded only once cache metadata is ready.
            self.ensure_result_cache(job_id, preparing=True)
            with self._lock:
                if job.status == "canceling":
                    raise PipelineCancelled()
                job.status = "succeeded"
                job.finished_at = time.time()
                job.progress["stage"] = "Hoàn tất"
                self.append_log_locked(job, "Batch hoàn tất. Kết quả đã sẵn sàng.")
        except PipelineCancelled:
            with self._lock:
                job.status = "canceled"
                job.finished_at = time.time()
                job.case_files = {}
                job.output_file = None
                job.progress["stage"] = "Đã hủy"
                self.append_log_locked(job, "Đã dừng batch. Không công bố kết quả chưa hoàn tất.")
                self._cleanup_requested.set()
        except Exception as exc:
            with self._lock:
                job = self._jobs.get(job_id)
                if not job:
                    return
                job.status = "failed"
                job.finished_at = time.time()
                job.error = str(exc)
                self.append_log_locked(job, f"[ERR] {exc}")
                self._cleanup_requested.set()

    def _detect_output_file(self, payload, before_files, after_files):
        env = payload["env"]
        office = payload["office_code"]
        new_files = sorted(list(after_files - before_files), key=lambda p: os.path.getmtime(p), reverse=True)
        pattern = str(BASE_DIR / f"output_{office}_{env}_*.xlsx")
        matched = sorted(glob.glob(pattern), key=lambda p: os.path.getmtime(p), reverse=True)
        if matched:
            return matched[0]
        if new_files:
            return new_files[0]
        return None

    def _cache_meta_path(self, job_id: str) -> Path:
        return ARTIFACTS_DIR / job_id / "meta.json"

    def _cache_lock(self, job_id: str) -> threading.Lock:
        with self._lock:
            lock = self._cache_locks.get(job_id)
            if lock is None:
                lock = threading.Lock()
                self._cache_locks[job_id] = lock
            return lock

    def _resolve_sheet_path(self, job_id: str, item: Dict) -> Optional[Path]:
        path = item.get("path")
        if path:
            p = Path(path)
            if not p.is_absolute():
                p = (BASE_DIR / p).resolve()
            else:
                p = p.resolve()
            return p

        parquet_name = item.get("parquet")
        if parquet_name:
            return (ARTIFACTS_DIR / job_id / parquet_name).resolve()
        return None

    def _count_rows_for_path(self, data_path: Path) -> int:
        if duckdb is not None:
            con = duckdb.connect(database=":memory:")
            try:
                source_fn = "read_parquet" if data_path.suffix.lower() == ".parquet" else "read_csv_auto"
                return int(con.execute(f"SELECT COUNT(*) FROM {source_fn}(?)", [str(data_path)]).fetchone()[0] or 0)
            finally:
                con.close()

        if data_path.suffix.lower() == ".parquet":
            return int(len(pd.read_parquet(data_path)))
        return int(len(pd.read_csv(data_path)))

    def _sync_job_counts_from_meta(self, job_id: str, meta: Dict):
        counts = _default_counts()
        for item in meta.get("sheets", []):
            name = str(item.get("name", "")).strip()
            if name in counts:
                try:
                    counts[name] = max(0, int(item.get("row_count", 0) or 0))
                except Exception:
                    counts[name] = 0

        with self._lock:
            job = self._jobs.get(job_id)
            if not job or dict(job.counts or {}) == counts:
                return
            job.counts = counts
            self._store.upsert_job(job)

    def _normalize_cache_meta(self, job_id: str, meta: Dict) -> Dict:
        if not isinstance(meta, dict):
            meta = {}

        changed = False
        normalized_sheets = []
        for item in meta.get("sheets", []):
            if not isinstance(item, dict):
                changed = True
                continue

            sheet_name = str(item.get("name", "")).strip()
            if not sheet_name:
                changed = True
                continue

            resolved_path = self._resolve_sheet_path(job_id, item)
            row_count = item.get("row_count")
            try:
                row_count = max(0, int(row_count))
            except Exception:
                row_count = None

            if resolved_path and resolved_path.exists():
                resolved_path_str = str(resolved_path)
                if item.get("path") != resolved_path_str:
                    changed = True
                if row_count is None:
                    row_count = self._count_rows_for_path(resolved_path)
                    changed = True
            else:
                resolved_path_str = str(resolved_path) if resolved_path else ""
                if row_count is None:
                    row_count = 0
                    changed = True

            normalized_sheets.append(
                {
                    "name": sheet_name,
                    "path": resolved_path_str,
                    "row_count": int(row_count or 0),
                }
            )

        normalized_meta = {
            "created_at": meta.get("created_at") or _iso(time.time()),
            "sheets": normalized_sheets,
        }
        if normalized_meta != meta:
            changed = True

        if changed:
            meta_path = self._cache_meta_path(job_id)
            meta_path.parent.mkdir(parents=True, exist_ok=True)
            meta_path.write_text(json.dumps(normalized_meta, ensure_ascii=True, indent=2), encoding="utf-8")

        self._sync_job_counts_from_meta(job_id, normalized_meta)
        return normalized_meta

    def ensure_result_cache(self, job_id: str, *, preparing: bool = False) -> Dict:
        job = self.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="job not found")
        if job.status != "succeeded" and not preparing:
            raise HTTPException(status_code=409, detail="Batch chưa hoàn tất; chưa thể mở kết quả.")

        meta_path = self._cache_meta_path(job_id)
        if meta_path.exists():
            meta = _json_load(meta_path.read_text(encoding="utf-8"), {"sheets": []})
            return self._normalize_cache_meta(job_id, meta)

        lock = self._cache_lock(job_id)
        with lock:
            if meta_path.exists():
                meta = _json_load(meta_path.read_text(encoding="utf-8"), {"sheets": []})
                return self._normalize_cache_meta(job_id, meta)

            cache_dir = meta_path.parent
            cache_dir.mkdir(parents=True, exist_ok=True)

            sheets = []
            if job.case_files:
                for sheet_name, path in job.case_files.items():
                    if path and os.path.exists(path):
                        resolved = Path(path).resolve()
                        sheets.append(
                            {
                                "name": sheet_name,
                                "path": str(resolved),
                                "row_count": self._count_rows_for_path(resolved),
                            }
                        )

            if not sheets:
                if not job.output_file or not os.path.exists(job.output_file):
                    # Job đã chạy xong nhưng không có dữ liệu (0 dòng trả về) => cache rỗng,
                    # để UI hiển thị "không có dữ liệu" thay vì báo lỗi khó hiểu.
                    if job.status == "succeeded" or preparing:
                        meta = {"created_at": _iso(time.time()), "sheets": [], "empty": True}
                        meta_path.write_text(
                            json.dumps(meta, ensure_ascii=True, indent=2), encoding="utf-8"
                        )
                        return self._normalize_cache_meta(job_id, meta)
                    raise HTTPException(status_code=409, detail="job chưa hoàn tất hoặc chưa có kết quả")
                xls = pd.ExcelFile(job.output_file)
                used_files = set()
                for idx, sheet in enumerate(xls.sheet_names, 1):
                    safe = _safe_sheet_name(sheet, idx)
                    while safe in used_files:
                        safe = f"{safe}_{idx}"
                    used_files.add(safe)
                    pq_name = f"{safe}.parquet"
                    pq_path = cache_dir / pq_name
                    df = pd.read_excel(xls, sheet_name=sheet)
                    df.to_parquet(pq_path, index=False, engine="pyarrow", compression="zstd")
                    sheets.append({"name": sheet, "path": str(pq_path.resolve()), "row_count": int(len(df))})

            meta = {"created_at": _iso(time.time()), "sheets": sheets}
            meta_path.write_text(json.dumps(meta, ensure_ascii=True, indent=2), encoding="utf-8")
            return self._normalize_cache_meta(job_id, meta)

    def sheet_names(self, job_id: str) -> List[str]:
        return [x["name"] for x in self.sheet_items(job_id)]

    def _source_fn_for_path(self, data_path: Path) -> str:
        return "read_parquet" if data_path.suffix.lower() == ".parquet" else "read_csv_auto"

    def _read_cached_frame(self, data_path: Path) -> pd.DataFrame:
        if data_path.suffix.lower() == ".parquet":
            return pd.read_parquet(data_path)
        return pd.read_csv(data_path)

    def _preview_cached_frame(self, data_path: Path, limit: int = 20) -> pd.DataFrame:
        if duckdb is not None:
            con = duckdb.connect(database=":memory:")
            try:
                source_fn = self._source_fn_for_path(data_path)
                return con.execute(
                    f"SELECT * FROM {source_fn}(?) LIMIT ?",
                    [str(data_path), int(limit)],
                ).fetchdf()
            finally:
                con.close()

        if data_path.suffix.lower() == ".parquet":
            return pd.read_parquet(data_path)
        return pd.read_csv(data_path, nrows=limit)

    def _infer_column_kind(self, series: pd.Series) -> str:
        if pd.api.types.is_numeric_dtype(series):
            return "number"
        return "text"

    def _real_sheet_sources(self, job_id: str) -> List[Dict[str, Any]]:
        meta = self.ensure_result_cache(job_id)
        out: List[Dict[str, Any]] = []
        for item in meta.get("sheets", []):
            name = str(item.get("name", "")).strip()
            resolved = self._resolve_sheet_path(job_id, item)
            if not name or not resolved or not resolved.exists():
                continue
            out.append(
                {
                    "name": name,
                    "label": name,
                    "path": resolved,
                    "row_count": int(item.get("row_count", 0) or 0),
                    "is_virtual": False,
                }
            )
        return out

    def _get_dataset_sources(self, job_id: str, sheet: str) -> Tuple[List[Dict[str, Any]], bool]:
        sources = self._real_sheet_sources(job_id)
        if sheet == ALL_SHEETS_NAME:
            return sources, True
        for source in sources:
            if source["name"] == sheet:
                return [source], False
        raise HTTPException(status_code=400, detail=f"sheet not found: {sheet}")

    def _dataset_total_rows(self, sources: List[Dict[str, Any]]) -> int:
        return int(sum(int(x.get("row_count", 0) or 0) for x in sources))

    def default_filter_sheet(self, job_id: str) -> str:
        if job_id in FILTER_POOL_IDS:
            items = self.sheet_items(job_id)
            return items[0]["name"] if items else ALL_CASES_SHEET
        sources = self._real_sheet_sources(job_id)
        if any(source["name"] == ALL_CASES_SHEET for source in sources):
            return ALL_CASES_SHEET
        return sources[0]["name"] if sources else ALL_SHEETS_NAME

    def _get_dataset_schema(self, job_id: str, sheet: str) -> Dict[str, Any]:
        if job_id in FILTER_POOL_IDS:
            return self._filter_pool_context(job_id, sheet)[1]
        cache_key = (job_id, sheet)
        with self._lock:
            cached = self._schema_cache.get(cache_key)
        if cached is not None:
            return cached

        sources, include_source_sheet = self._get_dataset_sources(job_id, sheet)
        columns: List[str] = []
        column_info: Dict[str, Dict[str, Any]] = {}
        if sources:
            preview = self._preview_cached_frame(sources[0]["path"], limit=20)
            columns = [str(c) for c in preview.columns.tolist()]
            for col in columns:
                column_info[col] = {"kind": self._infer_column_kind(preview[col])}

        if include_source_sheet and SOURCE_SHEET_COLUMN not in columns:
            columns.append(SOURCE_SHEET_COLUMN)
            column_info[SOURCE_SHEET_COLUMN] = {"kind": "text"}

        schema = {"columns": columns, "column_info": column_info}
        with self._lock:
            self._schema_cache[cache_key] = schema
        return schema

    def sheet_items(self, job_id: str) -> List[Dict]:
        if job_id in FILTER_POOL_IDS:
            by_sheet = {}
            for job, sources in self._pool_cached_jobs(FILTER_POOL_IDS[job_id]):
                for source in sources:
                    by_sheet.setdefault(source["name"], []).append((job, source))
            items = []
            for sheet, entries in sorted(by_sheet.items(), key=lambda item: (item[0] != ALL_CASES_SHEET, item[0])):
                jobs = [job for job, _ in entries]
                # The selector only needs column names. Read the Parquet schema
                # metadata rather than sampling rows from every sheet in the pool.
                columns = None
                for _, source in entries:
                    names = self._dataset_columns_for_path(source["path"])
                    columns = names if columns is None else [name for name in columns if name in names]
                items.append({"name": sheet, "label": sheet, "total_rows": sum(source["row_count"] for _, source in entries),
                              "is_virtual": False, "columns": columns or [], "pool_jobs": len(jobs),
                              "pool_offices": sorted({job.payload.get("office_code", "") for job in jobs} - {""})})
            return items
        sources = self._real_sheet_sources(job_id)
        all_schema = self._get_dataset_schema(job_id, ALL_SHEETS_NAME) if sources else {"columns": [SOURCE_SHEET_COLUMN]}
        items = [
            {
                "name": ALL_SHEETS_NAME,
                "label": ALL_SHEETS_LABEL,
                "total_rows": self._dataset_total_rows(sources),
                "is_virtual": True,
                "columns": list(all_schema.get("columns", [])),
            }
        ]
        for source in sources:
            schema = self._get_dataset_schema(job_id, source["name"])
            items.append(
                {
                    "name": source["name"],
                    "label": source["label"],
                    "total_rows": int(source["row_count"]),
                    "is_virtual": False,
                    "columns": list(schema.get("columns", [])),
                }
            )
        return items

    def validate_filter(self, job_id: str, expression: str, sheet: str = "") -> Dict[str, Any]:
        sheet = sheet or self.default_filter_sheet(job_id)
        schema = self._get_dataset_schema(job_id, sheet)
        result = validate_expression(expression, schema.get("columns", []))
        result.pop("ast", None)
        result["sheet"] = sheet
        result["columns"] = list(schema.get("columns", []))
        return result

    def _compile_filter_expr(self, job_id: str, sheet: str, filter_expr: str) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        schema = self._get_dataset_schema(job_id, sheet)
        validation = validate_expression(filter_expr, schema.get("columns", []))
        if not validation["valid"]:
            raise HTTPException(
                status_code=400,
                detail={
                    "message": "filter expression is invalid",
                    "errors": validation.get("errors", []),
                    "suggestions": validation.get("suggestions", []),
                },
            )
        return validation, schema

    @staticmethod
    def _normalize_group_fields(
        group_fields: Optional[List[str]] = None,
        group_field: str = "",
    ) -> List[str]:
        """
        Chuẩn hóa group fields.

        Hỗ trợ:
        - Contract mới: group_fields=["INV_NO", "BL_SRC_NO"]
        - Contract cũ: group_field="INV_NO"
        - Comma-separated: group_fields=["INV_NO,BL_SRC_NO"]
        """
        raw_values: List[Any] = []

        if isinstance(group_fields, (list, tuple)):
            raw_values.extend(group_fields)
        elif group_fields:
            raw_values.append(group_fields)

        # Backward compatibility với client cũ.
        if not raw_values and group_field:
            raw_values.append(group_field)

        normalized: List[str] = []
        seen = set()

        for raw in raw_values:
            for value in str(raw or "").split(","):
                field = value.strip()

                if not field or field in seen:
                    continue

                seen.add(field)
                normalized.append(field)

        return normalized

    def _validate_grouping_fields(
        self, schema: Dict[str, Any], group_fields: Optional[List[str]],
        distinct_field: str, group_field: str = "",
        distinct_fields: Optional[List[str]] = None,
    ) -> Tuple[List[str], List[str], List[str]]:
        columns = list(schema.get("columns", []))
        groups = self._normalize_group_fields(group_fields, group_field)
        distincts = self._normalize_group_fields(distinct_fields, distinct_field)
        if not groups:
            raise HTTPException(status_code=400, detail="group_fields must contain at least one field")
        if not distincts:
            raise HTTPException(status_code=400, detail="distinct_fields must contain at least one field")
        for label, fields in (("group_fields", groups), ("distinct_fields", distincts)):
            missing = [field for field in fields if field not in columns]
            if missing:
                raise HTTPException(status_code=400, detail=f"{label} not found: {', '.join(missing)}")
        if set(groups) & set(distincts):
            raise HTTPException(status_code=400, detail="distinct_fields must be different from every group field")
        return groups, distincts, columns

    def _resolve_grouping(
        self, schema: Dict[str, Any], group_enabled: bool = False,
        group_fields: Optional[List[str]] = None, group_field: str = "",
        distinct_field: str = "", min_distinct: int = 2,
        distinct_fields: Optional[List[str]] = None,
    ) -> Optional[Dict[str, Any]]:
        if not group_enabled:
            return None
        groups, distincts, _ = self._validate_grouping_fields(
            schema, group_fields, distinct_field, group_field, distinct_fields,
        )
        try:
            min_distinct = int(min_distinct or 2)
        except (TypeError, ValueError):
            raise HTTPException(status_code=400, detail="min_distinct must be an integer >= 2")
        if min_distinct < 2:
            raise HTTPException(status_code=400, detail="min_distinct must be >= 2")
        return {
            "group_fields": groups, "group_field": groups[0],
            "distinct_fields": distincts, "distinct_field": distincts[0],
            "min_distinct": min_distinct,
        }

    @staticmethod
    def _distinct_series(df: pd.DataFrame, fields: List[str]) -> pd.Series:
        if len(fields) == 1:
            return df[fields[0]].copy()
        # Actual tuples avoid delimiter collisions. A row missing any component
        # cannot prove a complete distinct combination, as with single-field NULLs.
        valid = df[fields].notna().all(axis=1).to_numpy()
        values = [tuple(row) if complete else None for row, complete in zip(
            df[fields].itertuples(index=False, name=None), valid,
        )]
        return pd.Series(values, index=df.index, dtype=object)

    def _grouping_row_mask(self, df: pd.DataFrame, grouping: Dict[str, Any]) -> pd.Series:
        group_fields = grouping["group_fields"]
        distinct_fields = grouping["distinct_fields"]
        if df.empty:
            return pd.Series(False, index=df.index, dtype=bool)
        # Use an object sentinel so real group values cannot collide with NULL.
        null_sentinel = object()
        work = df[group_fields].astype(object).copy()
        for field in group_fields:
            work[field] = work[field].where(work[field].notna(), null_sentinel)
        work["__distinct_value"] = self._distinct_series(df, distinct_fields).to_numpy()
        counts = work.groupby(group_fields, sort=False, dropna=False)["__distinct_value"].nunique(dropna=True)
        valid_index = counts.index[counts.to_numpy() >= grouping["min_distinct"]]
        if len(group_fields) == 1:
            mask = work[group_fields[0]].isin(valid_index).to_numpy()
        else:
            mask = pd.MultiIndex.from_frame(work[group_fields]).isin(valid_index)
        return pd.Series(mask, index=df.index, dtype=bool)

    def _build_group_summary_rows(self, df: pd.DataFrame, grouping: Dict[str, Any]) -> List[Dict[str, Any]]:
        group_fields = grouping["group_fields"]
        distinct_fields = grouping["distinct_fields"]
        if df.empty:
            return []
        null_sentinel = object()
        work = df[group_fields].astype(object).copy()
        for field in group_fields:
            work[field] = work[field].where(work[field].notna(), null_sentinel)
        value_column = "__distinct_value"
        while value_column in work.columns:
            value_column += "_"
        label_column = value_column + "_label"
        while label_column in work.columns:
            label_column += "_"
        work[value_column] = self._distinct_series(df, distinct_fields).to_numpy()
        stats = work.groupby(group_fields, sort=False, dropna=False)[value_column].agg(["size", "nunique"])
        stats = stats.loc[stats["nunique"] >= grouping["min_distinct"]]
        if stats.empty:
            return []
        pairs = work.loc[work[value_column].notna()].drop_duplicates()
        if len(distinct_fields) == 1:
            pairs[label_column] = pairs[value_column].astype(str)
        else:
            pairs[label_column] = pairs[value_column].map(
                lambda value: json.dumps(list(value), ensure_ascii=False, default=str)
            )
        labels = pairs.sort_values(label_column, kind="stable").groupby(
            group_fields, sort=False, dropna=False,
        )[label_column].agg(", ".join)
        rows = []
        for key, row_count, distinct_count in zip(stats.index, stats["size"], stats["nunique"]):
            keys = (key,) if len(group_fields) == 1 else tuple(key)
            row = {field: None if value is null_sentinel else str(value) for field, value in zip(group_fields, keys)}
            row.update({
                "GROUP_ROW_COUNT": int(row_count), "GROUP_DISTINCT_COUNT": int(distinct_count),
                "GROUP_DISTINCT_VALUES": labels.get(key),
            })
            rows.append(row)
        rows.sort(key=lambda row: (
            -row["GROUP_DISTINCT_COUNT"], -row["GROUP_ROW_COUNT"],
            tuple(str(row[field] or "") for field in group_fields),
        ))
        return rows

    def _apply_grouping_to_frame(
        self,
        df: pd.DataFrame,
        grouping: Optional[Dict[str, Any]],
        with_summary: bool = False,
    ) -> Tuple[pd.DataFrame, List[Dict[str, Any]]]:
        if not grouping:
            return df, []

        mask = self._grouping_row_mask(df, grouping)
        filtered = df.loc[mask].copy()
        if filtered.empty:
            return filtered, []
        summary_rows = self._build_group_summary_rows(filtered, grouping) if with_summary else []
        return filtered, summary_rows

    def _build_duckdb_source_sql(self, sources: List[Dict[str, Any]], include_source_sheet: bool) -> Tuple[str, List[Any]]:
        parts: List[str] = []
        params: List[Any] = []
        for source in sources:
            source_fn = self._source_fn_for_path(source["path"])
            if include_source_sheet:
                parts.append(f'SELECT *, ? AS "{SOURCE_SHEET_COLUMN}" FROM {source_fn}(?)')
                params.extend([source["name"], str(source["path"])])
            else:
                parts.append(f"SELECT * FROM {source_fn}(?)")
                params.append(str(source["path"]))
        return " UNION ALL ".join(parts), params

    def _read_dataset_frame(self, sources: List[Dict[str, Any]], include_source_sheet: bool, schema_columns: List[str]) -> pd.DataFrame:
        frames: List[pd.DataFrame] = []
        for source in sources:
            df = self._read_cached_frame(source["path"])
            if include_source_sheet and SOURCE_SHEET_COLUMN not in df.columns:
                df[SOURCE_SHEET_COLUMN] = source["name"]
            frames.append(df)

        if not frames:
            return pd.DataFrame(columns=schema_columns)

        if len(frames) == 1:
            merged = frames[0].copy()
        else:
            merged = pd.concat(frames, ignore_index=True, copy=False)

        for col in schema_columns:
            if col not in merged.columns:
                merged[col] = None
        return merged.reindex(columns=schema_columns)

    def materialize_filtered_frame(
        self,
        job_id: str,
        sheet: str,
        filter_expr: str = "",
        search: str = "",
        search_field: str = "",
    ) -> Tuple[pd.DataFrame, Dict[str, Any], Dict[str, Any], int]:
        sources, include_source_sheet = self._get_dataset_sources(job_id, sheet)
        validation, schema = self._compile_filter_expr(job_id, sheet, filter_expr)
        df = self._read_dataset_frame(sources, include_source_sheet, schema.get("columns", []))
        if validation.get("normalized_expression"):
            mask = apply_to_dataframe(df, validation["ast"], schema["column_info"])
            df = df.loc[mask].copy()
        if search and search_field and search_field in df.columns:
            token = search.strip().lower()
            df = df[df[search_field].astype(str).str.lower().str.contains(token, na=False)]
        return df, validation, schema, self._dataset_total_rows(sources)

    def materialize_query_frame(
        self,
        job_id: str,
        sheet: str,
        filter_expr: str = "",
        group_enabled: bool = False,
        group_fields: Optional[List[str]] = None,
        group_field: str = "",
        distinct_field: str = "",
        distinct_fields: Optional[List[str]] = None,
        min_distinct: int = 2,
        with_summary: bool = False,
    ) -> Tuple[
        pd.DataFrame,
        Dict[str, Any],
        Dict[str, Any],
        int,
        Optional[Dict[str, Any]],
        List[Dict[str, Any]],
    ]:
        df, validation, schema, unfiltered_total = (
            self.materialize_filtered_frame(
                job_id,
                sheet,
                filter_expr=filter_expr,
            )
        )

        grouping = self._resolve_grouping(
            schema,
            group_enabled=group_enabled,
            group_fields=group_fields,
            group_field=group_field,
            distinct_field=distinct_field,
            distinct_fields=distinct_fields,
            min_distinct=min_distinct,
        )

        df, grouped_rows = self._apply_grouping_to_frame(
            df,
            grouping,
            with_summary=with_summary,
        )

        return (
            df,
            validation,
            schema,
            unfiltered_total,
            grouping,
            grouped_rows,
        )

    @staticmethod
    def _search_rows(frame, search="", search_field="", filters=None, provenance=None):
        provenance = provenance or {}
        conditions = [(search_field, search)] + [(item.get("field", ""), item.get("value", "")) for item in filters or []]
        for raw_field, raw_value in conditions:
            field = str(raw_field).strip()
            token = str(raw_value).strip().lower()
            if not field or not token:
                continue
            if field in frame.columns:
                frame = frame.loc[frame[field].astype(str).str.lower().str.contains(token, na=False)]
            elif field in provenance and token not in str(provenance[field]).lower():
                frame = frame.iloc[0:0]
        return frame

    @staticmethod
    def _search_grouped_rows(rows, group_fields, search="", source_columns=()):
        token = str(search or "").strip().lower()
        if not token:
            return rows
        columns = [*source_columns, *group_fields, "GROUP_DISTINCT_VALUES"]
        return [row for row in rows if any(token in str(row.get(col) or "").lower() for col in columns)]

    def query_results(
        self,
        job_id: str,
        sheet: str,
        page: int,
        page_size: int,
        search: str,
        search_field: str,
        filter_expr: str = "",
        filters: Optional[List[Dict]] = None,
        group_enabled: bool = False,
        group_fields: Optional[List[str]] = None,
        group_field: str = "",
        distinct_field: str = "",
        distinct_fields: Optional[List[str]] = None,
        min_distinct: int = 2,
    ):
        if job_id in FILTER_POOL_IDS:
            return self.query_filter_pool(job_id, sheet, page, page_size, filter_expr=filter_expr,
                                          search=search, search_field=search_field, filters=filters,
                                          group_enabled=group_enabled, group_fields=group_fields,
                                          group_field=group_field, distinct_field=distinct_field,
                                          distinct_fields=distinct_fields, min_distinct=min_distinct)
        filters = filters or []

        (
            df,
            validation,
            schema,
            unfiltered_total,
            grouping,
            _,
        ) = self.materialize_query_frame(
            job_id,
            sheet,
            filter_expr=filter_expr,
            group_enabled=group_enabled,
            group_fields=group_fields,
            group_field=group_field,
            distinct_field=distinct_field,
            distinct_fields=distinct_fields,
            min_distinct=min_distinct,
        )

        normalized_filter_expr = validation.get(
            "normalized_expression",
            "",
        )

        columns = list(schema.get("columns", []))

        source_rows_filtered = int(len(df.index))

        df = self._search_rows(df, search, search_field, filters)

        filtered_total = len(df)

        total_pages = (
            max(
                1,
                int(
                    math.ceil(
                        filtered_total
                        / float(page_size)
                    )
                ),
            )
            if filtered_total
            else 1
        )

        page = max(
            1,
            min(int(page), total_pages),
        )

        offset = (page - 1) * page_size

        page_df = df.iloc[
            offset : offset + page_size
        ].copy()

        page_df = page_df.astype(object).where(
            pd.notnull(page_df),
            None,
        )

        page_row_from = (
            offset + 1
            if filtered_total
            else 0
        )

        page_row_to = (
            offset + len(page_df.index)
            if filtered_total
            else 0
        )

        resolved_group_fields = (
            grouping["group_fields"]
            if grouping
            else []
        )

        return {
            "sheet": sheet,
            "page": page,
            "page_size": page_size,
            "total": int(filtered_total),
            "unfiltered_total": unfiltered_total,
            "filtered_total": int(filtered_total),
            "total_pages": total_pages,
            "has_prev": page > 1,
            "has_next": page < total_pages,
            "page_row_from": page_row_from,
            "page_row_to": page_row_to,
            "columns": columns,
            "filter_expr": filter_expr,
            "normalized_filter_expression": (
                normalized_filter_expr
            ),
            "applied_filters": filters,
            "group_enabled": bool(grouping),

            # Contract mới.
            "group_fields": resolved_group_fields,

            # Contract cũ.
            "group_field": (
                resolved_group_fields[0]
                if resolved_group_fields
                else ""
            ),

            "distinct_field": (
                grouping["distinct_field"]
                if grouping
                else ""
            ),
            "distinct_fields": grouping["distinct_fields"] if grouping else [],
            "min_distinct": (
                grouping["min_distinct"]
                if grouping
                else None
            ),
            "source_rows_filtered": (
                source_rows_filtered
            ),
            "rows": page_df.to_dict(
                orient="records"
            ),
        }

    def query_grouped_results(
        self,
        job_id: str,
        sheet: str,
        distinct_field: str,
        page: int,
        page_size: int,
        group_fields: Optional[List[str]] = None,
        group_field: str = "",
        filter_expr: str = "",
        min_distinct: int = 2,
        search: str = "",
        distinct_fields: Optional[List[str]] = None,
    ):
        if job_id in FILTER_POOL_IDS:
            return self.query_filter_pool(job_id, sheet, page, page_size, filter_expr=filter_expr,
                                          search=search, group_enabled=True, grouped=True, group_fields=group_fields,
                                          group_field=group_field, distinct_field=distinct_field,
                                          distinct_fields=distinct_fields, min_distinct=min_distinct)
        (
            df,
            validation,
            _,
            source_rows_total,
            grouping,
            grouped_rows,
        ) = self.materialize_query_frame(
            job_id,
            sheet,
            filter_expr=filter_expr,
            group_enabled=True,
            group_fields=group_fields,
            group_field=group_field,
            distinct_field=distinct_field,
            distinct_fields=distinct_fields,
            min_distinct=min_distinct,
            with_summary=True,
        )

        normalized_filter_expr = validation.get(
            "normalized_expression",
            "",
        )

        if not grouping:
            raise HTTPException(
                status_code=400,
                detail=(
                    "grouping configuration "
                    "is required"
                ),
            )

        resolved_group_fields = grouping[
            "group_fields"
        ]

        distinct_field = grouping[
            "distinct_field"
        ]

        min_distinct = grouping[
            "min_distinct"
        ]

        summary_columns = [*resolved_group_fields, *GROUP_SUMMARY_COLUMNS]

        source_rows_filtered = int(
            len(df.index)
        )

        search = str(search or "").strip()

        visible_grouped_rows = self._search_grouped_rows(grouped_rows, resolved_group_fields, search)

        filtered_total = len(
            visible_grouped_rows
        )

        total_pages = (
            max(
                1,
                int(
                    math.ceil(
                        filtered_total
                        / float(page_size)
                    )
                ),
            )
            if filtered_total
            else 1
        )

        page = max(
            1,
            min(int(page), total_pages),
        )

        offset = (page - 1) * page_size

        page_rows = visible_grouped_rows[
            offset : offset + page_size
        ]

        page_row_from = (
            offset + 1
            if filtered_total
            else 0
        )

        page_row_to = (
            offset + len(page_rows)
            if filtered_total
            else 0
        )

        return {
            "mode": "grouped",
            "sheet": sheet,
            "page": page,
            "page_size": page_size,
            "total": int(filtered_total),
            "unfiltered_total": (
                source_rows_total
            ),
            "filtered_total": int(
                filtered_total
            ),
            "source_rows_total": (
                source_rows_total
            ),
            "source_rows_filtered": (
                source_rows_filtered
            ),
            "total_pages": total_pages,
            "has_prev": page > 1,
            "has_next": page < total_pages,
            "page_row_from": page_row_from,
            "page_row_to": page_row_to,
            "columns": summary_columns,

            # Contract mới.
            "group_fields": (
                resolved_group_fields
            ),

            # Contract cũ.
            "group_field": (
                resolved_group_fields[0]
            ),

            "distinct_field": distinct_field,
            "distinct_fields": grouping["distinct_fields"],
            "min_distinct": min_distinct,
            "search": search,
            "filter_expr": filter_expr,
            "normalized_filter_expression": (
                normalized_filter_expr
            ),
            "group_enabled": True,
            "rows": page_rows,
        }

    def test_case_options(self, job_id: str, sheet: str) -> Dict[str, Any]:
        sources, _ = self._get_dataset_sources(job_id, sheet)
        values = set()
        available = False
        for source in sources:
            if "SUBPROCESS" not in self._dataset_columns_for_path(source["path"]):
                continue
            available = True
            for batch in self._iter_dataset_batches(source["path"], ["SUBPROCESS"]):
                normalized = batch["SUBPROCESS"].astype("string").str.strip().str.upper().dropna()
                values.update(normalized[~normalized.isin(NULLISH_TEXT_VALUES)].unique().tolist())
        return {"sheet": sheet, "type_field": "SUBPROCESS", "available": available, "types": sorted(values)}

    def _pool_cached_jobs(self, env: str):
        if env not in ("TEST", "STG"):
            raise HTTPException(status_code=400, detail="Chọn môi trường TEST hoặc STG.")
        for job in self.list_jobs():
            if job.status != "succeeded" or job.payload.get("env") != env:
                continue
            if not job.case_files and not self._cache_meta_path(job.job_id).exists():
                continue
            sources = self._real_sheet_sources(job.job_id)
            yield job, sources

    def _test_pool_jobs(self, env: str, sheet: str):
        if sheet == ALL_SHEETS_NAME:
            raise HTTPException(status_code=400, detail="Chọn sheet dữ liệu cụ thể khi tìm trong pool.")
        for job, sources in self._pool_cached_jobs(env):
            if any(source["name"] == sheet for source in sources):
                yield job

    def _filter_pool_context(self, pool_id: str, sheet: str, job_ids=None):
        env = FILTER_POOL_IDS[pool_id]
        if job_ids is None:
            jobs = list(self._test_pool_jobs(env, sheet))
        else:
            jobs = []
            for job_id in job_ids:
                job = self.get_job(job_id)
                if not job or job.status != "succeeded" or job.payload.get("env") != env:
                    raise ValueError("Một job nguồn trong pool đã hết thời hạn lưu trữ hoặc không thuộc môi trường. Hãy lọc và xuất lại.")
                jobs.append(job)
        total = 0
        for job in jobs:
            sources, _ = self._get_dataset_sources(job.job_id, sheet)
            total += self._dataset_total_rows(sources)
        return jobs, self._common_pool_schema(jobs, sheet), total

    def _common_pool_schema(self, jobs, sheet):
        columns = None
        column_info = {}
        for job in jobs:
            schema = self._get_dataset_schema(job.job_id, sheet)
            if columns is None:
                columns = schema["columns"].copy()
                column_info = schema["column_info"].copy()
            else:
                columns = [col for col in columns if col in schema["columns"]]
        return {"columns": columns or [], "column_info": column_info}

    @staticmethod
    def _pool_source_values(job: JobState) -> dict:
        return {"POOL_SOURCE_OFFICE": job.payload.get("office_code", ""),
                "POOL_SOURCE_JOB_ID": job.job_id, "POOL_SOURCE_ENV": job.payload.get("env", "")}

    def _pool_filtered_jobs(self, jobs, sheet, validation, grouping, extra_fields=()):
        """Read projections one job at a time, retaining original row offsets."""
        for job in jobs:
            sources, _ = self._get_dataset_sources(job.job_id, sheet)
            schema = self._get_dataset_schema(job.job_id, sheet)
            fields = list(validation["referenced_columns"])
            if grouping:
                fields.extend(grouping["group_fields"] + grouping["distinct_fields"])
            fields.extend(field for field in extra_fields if field in schema["columns"])
            fields = list(dict.fromkeys(fields)) or schema["columns"][:1]
            path = sources[0]["path"]
            frame = (pd.read_parquet(path, columns=fields) if path.suffix.lower() == ".parquet"
                     else pd.read_csv(path, usecols=fields)).reset_index(drop=True)
            if validation.get("normalized_expression"):
                frame = frame.loc[apply_to_dataframe(frame, validation["ast"], schema["column_info"])]
            if grouping:
                frame = frame.loc[self._grouping_row_mask(frame, grouping)]
            yield job, path, frame

    def _pool_filter_config(self, pool_id, sheet, filter_expr="", group_enabled=False,
                            group_fields=None, group_field="", distinct_field="", distinct_fields=None, min_distinct=2, job_ids=None):
        jobs, schema, total = self._filter_pool_context(pool_id, sheet, job_ids)
        if not jobs:
            raise HTTPException(status_code=400, detail=f"Không có job đã hoàn tất với sheet {sheet} trong pool.")
        validation = validate_expression(filter_expr, schema["columns"])
        if not validation["valid"]:
            raise HTTPException(status_code=400, detail={"message": "filter expression is invalid", "errors": validation["errors"]})
        grouping = self._resolve_grouping(schema, group_enabled=group_enabled, group_fields=group_fields,
                                          group_field=group_field, distinct_field=distinct_field,
                                          distinct_fields=distinct_fields, min_distinct=min_distinct)
        return jobs, schema, total, validation, grouping

    def _hydrate_pool_rows(self, job, path, offsets, columns):
        frame = self._read_cached_frame(path).iloc[offsets].reindex(columns=columns).copy()
        for name, value in self._pool_source_values(job).items():
            frame[name] = value
        return frame.reindex(columns=POOL_SOURCE_COLUMNS + columns)

    def query_filter_pool(self, pool_id, sheet, page, page_size, *, filter_expr="", search="", search_field="",
                          filters=None, group_enabled=False, grouped=False, group_fields=None,
                          group_field="", distinct_field="", distinct_fields=None, min_distinct=2):
        jobs, schema, total, validation, grouping = self._pool_filter_config(
            pool_id, sheet, filter_expr, group_enabled, group_fields, group_field,
            distinct_field, distinct_fields, min_distinct,
        )
        columns = schema["columns"]
        source_filtered = filtered_total = 0
        requested_offset = (page - 1) * page_size
        page_items, tail = [], []
        search_fields = [search_field, *(item.get("field", "") for item in filters or [])]

        for job, path, frame in self._pool_filtered_jobs(jobs, sheet, validation, grouping, search_fields):
            source_filtered += len(frame)
            provenance = self._pool_source_values(job)
            if grouped:
                records = self._build_group_summary_rows(frame, grouping)
                items = [{**provenance, **row} for row in records]
                items = self._search_grouped_rows(items, grouping["group_fields"], search, POOL_SOURCE_COLUMNS)
                count = len(items)

                def window(start, stop):
                    return items[start:stop]
            else:
                frame = self._search_rows(frame, search, search_field, filters, provenance)
                count = len(frame)

                def window(start, stop):
                    return [(job, path, int(offset)) for offset in frame.index[start:stop]]

            # Only keep the requested page and the last page-sized window. This
            # avoids retaining millions of rows from earlier jobs in memory.
            start = max(0, requested_offset - filtered_total)
            stop = min(count, requested_offset + page_size - filtered_total)
            if start < stop:
                page_items.extend(window(start, stop))
            if count:
                tail = (tail + window(max(0, count - page_size), count))[-page_size:]
            filtered_total += count

        total_pages = max(1, math.ceil(filtered_total / page_size))
        if page > total_pages:
            page = total_pages
            last_count = filtered_total - (page - 1) * page_size
            page_items = tail[-last_count:] if last_count else []
        if grouped:
            rows = page_items
            result_columns = POOL_SOURCE_COLUMNS + grouping["group_fields"] + GROUP_SUMMARY_COLUMNS
        else:
            rows = []
            # Page references are already ordered by job and source row.
            for job_id in dict.fromkeys(item[0].job_id for item in page_items):
                refs = [item for item in page_items if item[0].job_id == job_id]
                full = self._hydrate_pool_rows(refs[0][0], refs[0][1], [item[2] for item in refs], columns)
                rows.extend(json.loads(full.to_json(orient="records", date_format="iso")))
            result_columns = POOL_SOURCE_COLUMNS + columns
        return {"mode": "grouped" if grouped else "rows", "sheet": sheet, "page": page, "page_size": page_size,
                "total": filtered_total, "unfiltered_total": total, "source_rows_total": total,
                "filtered_total": filtered_total, "source_rows_filtered": source_filtered, "total_pages": total_pages,
                "has_prev": page > 1, "has_next": page < total_pages, "page_row_from": (page - 1) * page_size + 1 if filtered_total else 0,
                "page_row_to": (page - 1) * page_size + len(rows) if filtered_total else 0,
                "columns": result_columns, "rows": rows, "filter_expr": filter_expr, "normalized_filter_expression": validation["normalized_expression"],
                "group_enabled": bool(grouping), "group_fields": grouping["group_fields"] if grouping else [],
                "group_field": grouping["group_field"] if grouping else "", "distinct_field": grouping["distinct_field"] if grouping else "",
                "distinct_fields": grouping["distinct_fields"] if grouping else [], "min_distinct": min_distinct if grouping else None,
                "pool_env": FILTER_POOL_IDS[pool_id], "pool_jobs": len(jobs), "pool_job_ids": [job.job_id for job in jobs]}

    def test_case_pool_options(self, env: str, sheet: str) -> Dict[str, Any]:
        jobs = list(self._test_pool_jobs(env, sheet))
        values = set()
        available = False
        for job in jobs:
            options = self.test_case_options(job.job_id, sheet)
            values.update(options["types"])
            available = available or options["available"]
        return {"sheet": sheet, "type_field": "SUBPROCESS", "available": available,
                "types": sorted(values), "pool_env": env, "pool_jobs": len(jobs),
                "pool_offices": sorted({job.payload.get("office_code", "") for job in jobs} - {""})}

    @staticmethod
    def _test_case_types_in_frame(frame: pd.DataFrame, type_field: str) -> set:
        if type_field not in frame.columns:
            return set()
        values = frame[type_field].astype("string").str.strip().str.upper().dropna()
        return set(values[~values.isin(NULLISH_TEXT_VALUES)].unique())

    def find_test_cases_in_pool(self, env: str, req: "FindTestCasesRequest") -> Dict[str, Any]:
        jobs = list(self._test_pool_jobs(env, req.sheet))
        required = list(dict.fromkeys(value.strip().upper() for value in req.required_types if value.strip()))
        if not required:
            raise HTTPException(status_code=400, detail="Chọn ít nhất một loại dữ liệu.")
        if req.type_field in ("INV_NO", "BL_SRC_NO"):
            raise HTTPException(status_code=400, detail="Field phân loại phải khác INV_NO và BL_SRC_NO.")
        if not jobs:
            raise HTTPException(status_code=400, detail=f"Không có job {env} đã hoàn tất có sheet {req.sheet}.")
        excluded = {value.strip() for value in req.excluded_bl_numbers}
        cases, rows, leftovers, skipped = [], [], [], []
        matched_rows = 0
        matched_types, candidate_types = set(), set()
        columns = ["TEST_CASE_NO", "TEST_REQUIRED_TYPE", "TEST_SOURCE_JOB_ID", "TEST_SOURCE_OFFICE", "TEST_SOURCE_ENV"]
        searched = 0
        normalized = ""
        last_missing = required.copy()
        job_by_id = {job.job_id: job for job in jobs}

        def load_candidates(job):
            sources, _ = self._get_dataset_sources(job.job_id, req.sheet)
            validation, schema = self._compile_filter_expr(job.job_id, req.sheet, req.filter_expr)
            grouping = self._resolve_grouping(
                schema, group_enabled=req.group_enabled, group_fields=req.group_fields,
                distinct_field=req.distinct_field, distinct_fields=req.distinct_fields,
                min_distinct=req.min_distinct,
            )
            fields = ["INV_NO", "BL_SRC_NO", req.type_field, *validation["referenced_columns"]]
            if grouping:
                fields.extend(grouping["group_fields"] + grouping["distinct_fields"])
            fields = list(dict.fromkeys(fields))
            if any(field not in schema["columns"] for field in fields):
                raise ValueError("Sheet thiếu cột để tìm case.")
            # Scan only columns needed for conditions and case selection. The
            # original row offset survives filtering and grouping for hydration.
            path = sources[0]["path"]
            frame = (pd.read_parquet(path, columns=fields) if path.suffix.lower() == ".parquet"
                     else pd.read_csv(path, usecols=fields)).reset_index(drop=True)
            if validation.get("normalized_expression"):
                frame = frame.loc[apply_to_dataframe(frame, validation["ast"], schema["column_info"])]
            if grouping:
                frame = frame.loc[self._grouping_row_mask(frame, grouping)]
            return frame, validation, schema, path

        def add_columns(schema):
            columns.extend(col for col in schema["columns"] if col not in columns)

        def add_case(case, records, source_jobs):
            case.pop("row_positions", None)
            case["case_no"] = len(cases) + 1
            case["source_job_ids"] = list(dict.fromkeys(job.job_id for job in source_jobs))
            case["source_offices"] = list(dict.fromkeys(job.payload.get("office_code", "") for job in source_jobs))
            excluded.update(case["bl_numbers"])
            cases.append(case)
            for kind, record, job in zip(required, records, source_jobs):
                rows.append({**record, "TEST_CASE_NO": case["case_no"], "TEST_REQUIRED_TYPE": kind,
                             "TEST_SOURCE_JOB_ID": job.job_id, "TEST_SOURCE_OFFICE": job.payload.get("office_code", ""),
                             "TEST_SOURCE_ENV": env})

        # Search newest caches first for complete INV + BL sets. Stop early only
        # when enough of these preferred cases have been found. Defer weaker
        # matches until every available job has had a chance to qualify.
        for job in jobs:
            try:
                frame, validation, schema, path = load_candidates(job)
                result = select_test_cases(frame, req.type_field, required, req.case_count - len(cases), list(excluded),
                                           same_invoice_only=True)
            except (HTTPException, ValueError) as exc:
                if isinstance(exc, HTTPException) and exc.status_code not in (400, 404, 409):
                    raise
                skipped.append({"job_id": job.job_id, "office": job.payload.get("office_code", ""),
                                "reason": exc.detail if isinstance(exc, HTTPException) else str(exc)})
                continue
            searched += 1
            matched_rows += len(frame)
            matched_types.update(self._test_case_types_in_frame(frame, req.type_field))
            candidate_types.update(set(required) - set(result["missing_types"]))
            normalized = validation.get("normalized_expression", "")
            add_columns(schema)
            if result["cases"]:
                full_frame = self._read_cached_frame(path)
            for case in result["cases"]:
                offsets = frame.index.take(case["row_positions"])
                records = json.loads(full_frame.iloc[offsets].to_json(orient="records", date_format="iso"))
                add_case(case, records, [job] * len(records))
            if result["cases"]:
                del full_frame
            if len(cases) == req.case_count:
                break

            # Keep only narrow row references for the cross-job fallback, not
            # millions of full invoice rows in memory. All flags remain those
            # calculated in the source job.
            keys = frame[["INV_NO", "BL_SRC_NO", req.type_field]].astype("string").reset_index(drop=True)
            keys["INV_NO"] = keys["INV_NO"].str.strip()
            keys["BL_SRC_NO"] = keys["BL_SRC_NO"].str.strip()
            keys[req.type_field] = keys[req.type_field].str.strip().str.upper()
            valid = (keys[req.type_field].isin(required) & keys["INV_NO"].notna() & keys["BL_SRC_NO"].notna()
                     & ~keys["INV_NO"].str.upper().isin(NULLISH_TEXT_VALUES)
                     & ~keys["BL_SRC_NO"].str.upper().isin(NULLISH_TEXT_VALUES)
                     & ~keys["BL_SRC_NO"].isin(excluded))
            keys["__row_position"] = frame.index.to_numpy()
            keys = keys.loc[valid].drop_duplicates(["INV_NO", "BL_SRC_NO", req.type_field]).copy()
            keys["__job_id"] = job.job_id
            if not keys.empty:
                leftovers.append(keys)
            del frame

        if not searched:
            raise HTTPException(status_code=400, detail={"message": "Không có job nào áp dụng được điều kiện tìm case.", "skipped_jobs": skipped})

        if len(cases) < req.case_count and leftovers:
            candidates = pd.concat(leftovers, ignore_index=True)
            candidates = candidates.loc[~candidates["BL_SRC_NO"].isin(excluded)]
            # A repeated BL may occur in overlapping snapshots. Choose one
            # snapshot for that BL (most requested types, newest on ties).
            coverage = candidates.groupby(["BL_SRC_NO", "__job_id"], sort=False)[req.type_field].nunique().reset_index(name="__coverage")
            chosen = coverage.sort_values("__coverage", ascending=False, kind="stable").drop_duplicates("BL_SRC_NO")
            candidates = candidates.merge(chosen[["BL_SRC_NO", "__job_id"]], on=["BL_SRC_NO", "__job_id"], how="inner")
            fallback = select_test_cases(candidates, req.type_field, required, req.case_count - len(cases))
            last_missing = fallback["remaining_missing_types"]
            selected_positions = [pos for case in fallback["cases"] for pos in case["row_positions"]]
            references = candidates.iloc[selected_positions]
            # Hydrate only the selected source jobs and rows for the result.
            records_by_position = {}
            for job_id, refs in references.groupby("__job_id", sort=False):
                sources, _ = self._get_dataset_sources(job_id, req.sheet)
                frame = self._read_cached_frame(sources[0]["path"])
                records = json.loads(frame.iloc[refs["__row_position"].tolist()].to_json(orient="records", date_format="iso"))
                records_by_position.update(zip(refs.index, records))
            for case in fallback["cases"]:
                positions = case["row_positions"]
                add_case(case, [records_by_position[pos] for pos in positions],
                         [job_by_id[candidates.iloc[pos]["__job_id"]] for pos in positions])

        return {"required_types": required, "requested_cases": req.case_count, "found_cases": len(cases),
                "shortfall": req.case_count - len(cases), "missing_types": [kind for kind in required if kind not in candidate_types],
                "remaining_missing_types": last_missing if len(cases) < req.case_count else [], "cases": cases,
                "sheet": req.sheet, "type_field": req.type_field, "normalized_filter_expression": normalized,
                "group_enabled": req.group_enabled, "columns": columns, "rows": rows, "row_count": len(rows),
                "matched_row_count": matched_rows, "matched_types": sorted(matched_types), "pool_env": env,
                "pool_jobs": len(jobs), "searched_jobs": searched, "skipped_jobs": skipped}

    def find_test_cases(
        self, job_id: str, sheet: str, type_field: str, required_types: List[str],
        case_count: int, filter_expr: str = "", group_enabled: bool = False,
        group_fields: Optional[List[str]] = None, distinct_field: str = "",
        distinct_fields: Optional[List[str]] = None,
        min_distinct: int = 2,
        excluded_bl_numbers: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        frame, validation, schema, _, grouping, _ = self.materialize_query_frame(
            job_id, sheet, filter_expr=filter_expr, group_enabled=group_enabled,
            group_fields=group_fields, distinct_field=distinct_field,
            distinct_fields=distinct_fields,
            min_distinct=min_distinct,
        )
        try:
            result = select_test_cases(frame, type_field, required_types, case_count, excluded_bl_numbers or ())
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        rows = []
        for case in result["cases"]:
            selected = frame.iloc[case.pop("row_positions")]
            records = json.loads(selected.to_json(orient="records", date_format="iso"))
            for kind, record in zip(result["required_types"], records):
                rows.append({**record, "TEST_CASE_NO": case["case_no"], "TEST_REQUIRED_TYPE": kind})
        return {
            **result, "sheet": sheet, "type_field": type_field,
            "matched_row_count": len(frame), "matched_types": sorted(self._test_case_types_in_frame(frame, type_field)),
            "normalized_filter_expression": validation.get("normalized_expression", ""),
            "group_enabled": bool(grouping),
            "columns": ["TEST_CASE_NO", "TEST_REQUIRED_TYPE", *[
                col for col in schema["columns"] if col not in ("TEST_CASE_NO", "TEST_REQUIRED_TYPE")
            ]],
            "rows": rows, "row_count": len(rows),
        }

    def _normalize_lookup_values(self, values: List[Any]) -> Tuple[List[str], List[str]]:
        normalized: List[str] = []
        distinct: List[str] = []
        seen = set()
        for item in values or []:
            text = str("" if item is None else item).strip()
            if not text:
                continue
            normalized.append(text)
            if text in seen:
                continue
            seen.add(text)
            distinct.append(text)
        return normalized, distinct

    def _format_lookup_literal(self, value: str) -> str:
        text = str(value or "").strip()
        if re.fullmatch(r"-?\d+(?:\.\d+)?", text):
            return text
        if re.fullmatch(r"[A-Za-z0-9_%./:-]+", text):
            return text
        return "'" + text.replace("'", "''") + "'"

    def lookup_rows(
        self,
        job_id: str,
        sheet: str,
        field: str,
        values: List[Any],
        filter_expr: str = "",
        group_enabled: bool = False,
        group_fields: Optional[List[str]] = None,
        group_field: str = "",
        distinct_field: str = "",
        distinct_fields: Optional[List[str]] = None,
        min_distinct: int = 2,
    ) -> Dict[str, Any]:
        if job_id in FILTER_POOL_IDS:
            jobs, schema, total, validation, grouping = self._pool_filter_config(
                job_id, sheet, filter_expr, group_enabled, group_fields, group_field,
                distinct_field, distinct_fields, min_distinct,
            )
            field = str(field or "").strip()
            if field not in schema["columns"]:
                raise HTTPException(status_code=400, detail=f"field not found: {field}")
            raw_values, distinct_values = self._normalize_lookup_values(values)
            if not distinct_values:
                raise HTTPException(status_code=400, detail="values must contain at least one non-empty item")
            expression = f"{field} IN ({', '.join(self._format_lookup_literal(value) for value in distinct_values)})"
            lookup = validate_expression(expression, schema["columns"])
            if not lookup["valid"]:
                raise HTTPException(status_code=400, detail={"message": "lookup expression is invalid", "errors": lookup["errors"]})
            records, matched, source_filtered = [], set(), 0
            for job, path, frame in self._pool_filtered_jobs(jobs, sheet, validation, grouping, [field]):
                source_filtered += len(frame)
                local_schema = self._get_dataset_schema(job.job_id, sheet)
                selected = frame.loc[apply_to_dataframe(frame, lookup["ast"], local_schema["column_info"])]
                if not selected.empty:
                    matched.update(selected[field].dropna().astype(str).str.strip().tolist())
                    full = self._hydrate_pool_rows(job, path, selected.index.tolist(), schema["columns"])
                    records.extend(json.loads(full.to_json(orient="records", date_format="iso")))
            order = {value: index for index, value in enumerate(distinct_values)}
            records.sort(key=lambda row: order.get(str(row.get(field) or "").strip(), len(order)))
            found = [value for value in distinct_values if value in matched]
            missing = [value for value in distinct_values if value not in matched]
            return {"sheet": sheet, "field": field, "columns": POOL_SOURCE_COLUMNS + schema["columns"], "rows": records,
                    "lookup_input_total": len(raw_values), "lookup_distinct_total": len(distinct_values),
                    "matched_rows_total": len(records), "matched_values_total": len(found), "missing_values_total": len(missing),
                    "matched_values": found, "missing_values": missing, "lookup_expression": lookup["normalized_expression"],
                    "filter_expr": filter_expr, "normalized_filter_expression": validation["normalized_expression"],
                    "group_enabled": bool(grouping), "group_fields": grouping["group_fields"] if grouping else [],
                    "distinct_fields": grouping["distinct_fields"] if grouping else [], "min_distinct": min_distinct if grouping else None,
                    "source_rows_total": total, "source_rows_filtered": source_filtered, "pool_env": FILTER_POOL_IDS[job_id]}
        df, validation, schema, unfiltered_total, grouping, _ = self.materialize_query_frame(
            job_id,
            sheet,
            filter_expr=filter_expr,
            group_enabled=group_enabled,
            group_fields=group_fields,
            group_field=group_field,
            distinct_field=distinct_field,
            distinct_fields=distinct_fields,
            min_distinct=min_distinct,
        )
        columns = list(schema.get("columns", []))
        field = str(field or "").strip()
        if not field or field not in columns:
            raise HTTPException(status_code=400, detail=f"field not found: {field or '(empty)'}")

        raw_values, distinct_values = self._normalize_lookup_values(values)
        if not distinct_values:
            raise HTTPException(status_code=400, detail="values must contain at least one non-empty item")

        lookup_expr = f"{field} IN ({', '.join(self._format_lookup_literal(value) for value in distinct_values)})"
        lookup_validation = validate_expression(lookup_expr, columns)
        if not lookup_validation["valid"]:
            raise HTTPException(
                status_code=400,
                detail={
                    "message": "lookup expression is invalid",
                    "errors": lookup_validation.get("errors", []),
                    "suggestions": lookup_validation.get("suggestions", []),
                },
            )

        mask = apply_to_dataframe(df, lookup_validation["ast"], schema.get("column_info", {}))
        matched_df = df.loc[mask].copy()

        def to_lookup_text(value: Any) -> str:
            try:
                if pd.isna(value):
                    return ""
            except Exception:
                pass
            return str(value).strip()

        order_map = {value: index for index, value in enumerate(distinct_values)}
        if not matched_df.empty:
            matched_df["__lookup_order"] = matched_df[field].map(lambda value: order_map.get(to_lookup_text(value), len(order_map)))
            matched_df["__lookup_row_order"] = range(len(matched_df.index))
            matched_df = matched_df.sort_values(by=["__lookup_order", "__lookup_row_order"], kind="stable")
            matched_df = matched_df.drop(columns=["__lookup_order", "__lookup_row_order"])

        matched_value_set = {to_lookup_text(value) for value in matched_df[field].tolist()}
        matched_value_set.discard("")
        matched_values = [value for value in distinct_values if value in matched_value_set]
        missing_values = [value for value in distinct_values if value not in matched_value_set]
        matched_df = matched_df.reindex(columns=columns).astype(object).where(pd.notnull(matched_df), None)
        normalized_filter_expr = validation.get("normalized_expression", "")
        resolved_group_fields = (
            grouping["group_fields"]
            if grouping
            else []
        )
        return {
            "sheet": sheet,
            "field": field,
            "columns": columns,
            "rows": matched_df.to_dict(orient="records"),
            "lookup_input_total": len(raw_values),
            "lookup_distinct_total": len(distinct_values),
            "matched_rows_total": int(len(matched_df.index)),
            "matched_values_total": len(matched_values),
            "missing_values_total": len(missing_values),
            "matched_values": matched_values,
            "missing_values": missing_values,
            "lookup_expression": lookup_validation.get("normalized_expression", lookup_expr),
            "filter_expr": filter_expr,
            "normalized_filter_expression": normalized_filter_expr,
            "group_enabled": bool(grouping),
            "group_fields": resolved_group_fields,
            "group_field": (
                resolved_group_fields[0]
                if resolved_group_fields
                else ""
            ),
            "distinct_field": (
                grouping["distinct_field"]
                if grouping
                else ""
            ),
            "distinct_fields": grouping["distinct_fields"] if grouping else [],
            "min_distinct": (
                grouping["min_distinct"]
                if grouping
                else None
            ),
            "source_rows_total": int(unfiltered_total),
            "source_rows_filtered": int(len(df.index)),
            
        }


manager = JobManager()


class RunJobRequest(BaseModel):
    env: str = Field(..., description="TEST or STG")
    office_code: str
    customer_file: Optional[str] = None
    customer_count: Optional[int] = Field(None, ge=1)
    from_date: str
    to_date: str
    source_types: List[str] = Field(default_factory=list)


class ValidateFilterRequest(BaseModel):
    expression: str = ""
    sheet: str = ""


class LookupRowsRequest(BaseModel):
    sheet: str = ""
    field: str
    values: List[str] = Field(default_factory=list)
    filter_expr: str = ""
    group_enabled: bool = False

    # Contract mới.
    group_fields: List[str] = Field(
        default_factory=list
    )

    # Contract cũ.
    group_field: str = ""

    distinct_field: str = ""
    distinct_fields: List[str] = Field(default_factory=list)
    min_distinct: int = 2


class FindTestCasesRequest(BaseModel):
    sheet: str = "all_cases"
    type_field: str = "SUBPROCESS"
    required_types: List[str] = Field(..., min_length=1, max_length=20)
    case_count: int = Field(3, ge=1, le=100)
    excluded_bl_numbers: List[str] = Field(default_factory=list)
    filter_expr: str = ""
    group_enabled: bool = False
    group_fields: List[str] = Field(default_factory=list)
    distinct_field: str = ""
    distinct_fields: List[str] = Field(default_factory=list)
    min_distinct: int = Field(2, ge=1)


class CreateExportRequest(BaseModel):
    sheet: str = ""
    filter_expr: str = ""
    post_filter_expr: str = ""
    view_mode: str = ""
    search: str = ""
    search_field: str = ""
    pool_job_ids: Optional[List[str]] = None
    group_enabled: bool = False

    # Contract mới.
    group_fields: List[str] = Field(
        default_factory=list
    )

    # Contract cũ.
    group_field: str = ""

    distinct_field: str = ""
    distinct_fields: List[str] = Field(default_factory=list)
    min_distinct: int = 2


class JobReadLeaseMiddleware:
    """Keep source artifacts available through the entire HTTP response."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        source_id = None
        if scope["type"] == "http" and scope.get("method") != "DELETE":
            path = scope.get("path", "")
            match = re.match(r"^/api/v1/jobs/([^/]+)(?:/|$)", path)
            if match:
                source_id = match.group(1)
            elif path in ("/api/v1/test-cases/pool/options", "/api/v1/test-cases/pool/search"):
                from urllib.parse import parse_qs
                env = parse_qs(scope.get("query_string", b"").decode()).get("env", [""])[0]
                if env in FILTER_POOL_IDS.values():
                    source_id = f"pool-{env}"
        if not source_id:
            return await self.app(scope, receive, send)
        lease = manager.read_job_scope(source_id)
        try:
            lease.__enter__()
        except HTTPException as exc:
            return await JSONResponse({"detail": exc.detail}, status_code=exc.status_code)(scope, receive, send)
        try:
            return await self.app(scope, receive, send)
        finally:
            lease.__exit__(None, None, None)


app = FastAPI(title="toolReadJson Web")
app.mount("/static", StaticFiles(directory=str(BASE_DIR / "webui")), name="static")
app.add_middleware(JobReadLeaseMiddleware)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://127.0.0.1", "http://127.0.0.1:8000", "http://localhost", "http://localhost:8000"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/", response_class=HTMLResponse)
def index():
    html_path = BASE_DIR / "webui" / "index.html"
    if not html_path.exists():
        return "<h1>webui/index.html not found</h1>"
    return html_path.read_text(encoding="utf-8")


@app.get("/healthz")
def healthz():
    return {
        "status": "ok",
        "app": "toolReadJson Web",
        "time": datetime.now().isoformat(timespec="seconds"),
    }


@app.get("/api/v1/meta/options")
def meta_options():
    files = {env: customer_files(BASE_DIR, env) for env in ("TEST", "STG")}
    return {
        "envs": ["TEST", "STG"],
        "source_types": ["FRT", "MRI", "DMT", "TBP"],
        "offices": {env: [item["filename"][:-4] for item in items] for env, items in files.items()},
        "customer_files": files,
    }


@app.post("/api/v1/jobs")
def create_job(req: RunJobRequest):
    env = req.env.strip().upper()
    if env not in ("TEST", "STG"):
        raise HTTPException(status_code=400, detail="env must be TEST or STG")
    if not re.match(r"^\d{8}$", req.from_date) or not re.match(r"^\d{8}$", req.to_date):
        raise HTTPException(status_code=400, detail="from_date/to_date must be YYYYMMDD")
    valid_sources = {"FRT", "MRI", "DMT", "TBP"}
    for src in req.source_types:
        if src not in valid_sources:
            raise HTTPException(status_code=400, detail=f"unsupported source_type: {src}")

    office = req.office_code.strip()
    filename = req.customer_file if req.customer_file is not None else f"{office}.txt"
    try:
        if req.customer_file is None:
            office = office_from_filename(filename)
        codes, _ = load_customers(BASE_DIR, env, filename, office, req.customer_count)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    payload = {
        "env": env,
        "office_code": office,
        "customer_file": filename,
        "customer_count": len(codes),
        "from_date": req.from_date.strip(),
        "to_date": req.to_date.strip(),
        "source_types": req.source_types,
    }
    job_id = manager.submit(payload)
    return {"job_id": job_id, "status": "queued"}


@app.get("/api/v1/jobs")
def list_jobs(limit: int = Query(100, ge=1, le=1000)):
    items = manager.snapshots()
    active_statuses = {"pending", "queued", "running", "canceling"}
    active = [item for item in items if item["status"] in active_statuses]
    recent = [item for item in items if item["status"] not in active_statuses][:limit]
    summary = {status: sum(item["status"] == status for item in items)
               for status in ("pending", "running", "canceling", "succeeded", "failed", "canceled")}
    return {"items": active + recent, "summary": summary, "worker_count": 1}


@app.post("/api/v1/jobs/{job_id}/cancel")
def cancel_job(job_id: str):
    return manager.cancel(job_id)


@app.post("/api/v1/jobs/{job_id}/retry")
def retry_job(job_id: str):
    return {"job_id": manager.retry(job_id), "status": "queued"}


@app.delete("/api/v1/jobs/{job_id}")
def delete_job(job_id: str):
    return manager.delete_job(job_id)


@app.get("/api/v1/jobs/{job_id}")
def get_job(job_id: str):
    job = manager.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="job not found")
    if job.status == "succeeded":
        try:
            manager.ensure_result_cache(job_id)
            job = manager.get_job(job_id) or job
        except Exception:
            pass
    with manager._lock:
        pending = sorted((item for item in manager._jobs.values() if item.status in ("pending", "queued")),
                         key=lambda item: item.created_at)
        position = next((index + 1 for index, item in enumerate(pending) if item.job_id == job_id), None)
        return manager.job_snapshot(job, position)


@app.get("/api/v1/jobs/{job_id}/logs")
def get_job_logs(job_id: str, offset: int = Query(0, ge=0)):
    job = manager.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="job not found")
    lines = manager._store.read_logs(job_id, offset, limit=501)
    return {"logs": lines[:500], "next_offset": offset + min(len(lines), 500), "has_more": len(lines) > 500}


@app.get("/api/v1/jobs/{job_id}/logs/download")
def download_job_logs(job_id: str):
    if not manager.get_job(job_id):
        raise HTTPException(status_code=404, detail="job not found")
    filename = re.sub(r"[^A-Za-z0-9_-]", "_", job_id)
    return StreamingResponse(manager._store.stream_logs(job_id), media_type="text/plain; charset=utf-8",
                             headers={"Content-Disposition": f'attachment; filename="batch_{filename}.log"'})


@app.get("/api/v1/jobs/{job_id}/sheets")
def get_job_sheets(job_id: str):
    items = manager.sheet_items(job_id)
    return {
        "sheets": [x["name"] for x in items],
        "items": items,
        "all_sheets_name": ALL_SHEETS_NAME,
    }


@app.post("/api/v1/jobs/{job_id}/filter/validate")
def validate_filter(job_id: str, req: ValidateFilterRequest):
    return manager.validate_filter(job_id, req.expression, sheet=req.sheet)


@app.post(
    "/api/v1/jobs/{job_id}/utility/lookup-rows"
)
def lookup_job_rows(
    job_id: str,
    req: LookupRowsRequest,
):
    return manager.lookup_rows(
        job_id,
        sheet=req.sheet or manager.default_filter_sheet(job_id),
        field=req.field,
        values=req.values,
        filter_expr=req.filter_expr,
        group_enabled=req.group_enabled,
        group_fields=req.group_fields,
        group_field=req.group_field,
        distinct_field=req.distinct_field,
        distinct_fields=req.distinct_fields,
        min_distinct=req.min_distinct,
    )


@app.get("/api/v1/jobs/{job_id}/test-cases/options")
def get_test_case_options(job_id: str, sheet: str = Query("all_cases")):
    return manager.test_case_options(job_id, sheet)


@app.post("/api/v1/jobs/{job_id}/test-cases/search")
def find_job_test_cases(job_id: str, req: FindTestCasesRequest):
    return manager.find_test_cases(
        job_id, sheet=req.sheet, type_field=req.type_field,
        required_types=req.required_types, case_count=req.case_count,
        excluded_bl_numbers=req.excluded_bl_numbers,
        filter_expr=req.filter_expr, group_enabled=req.group_enabled,
        group_fields=req.group_fields, distinct_field=req.distinct_field,
        distinct_fields=req.distinct_fields,
        min_distinct=req.min_distinct,
    )


@app.get("/api/v1/test-cases/pool/options")
def get_test_case_pool_options(env: str = Query(...), sheet: str = Query(ALL_CASES_SHEET)):
    return manager.test_case_pool_options(env, sheet)


@app.post("/api/v1/test-cases/pool/search")
def find_test_cases_in_pool(req: FindTestCasesRequest, env: str = Query(...)):
    return manager.find_test_cases_in_pool(env, req)


@app.get("/api/v1/jobs/{job_id}/results")
def get_job_results(
    job_id: str,
    sheet: str = Query(...),
    page: int = Query(1, ge=1),
    page_size: int = Query(
        100,
        ge=1,
        le=500,
    ),
    search: str = Query(""),
    search_field: str = Query("INV_NO"),
    filter_expr: str = Query(""),
    group_enabled: bool = Query(False),

    # Query mới hỗ trợ:
    # ?group_fields=INV_NO
    # &group_fields=BL_SRC_NO
    group_fields: Optional[List[str]] = Query(
        None
    ),

    # Query cũ.
    group_field: str = Query(""),

    distinct_field: str = Query(""),
    distinct_fields: Optional[List[str]] = Query(None),
    min_distinct: int = Query(
        2,
        ge=2,
        le=1000,
    ),
    filters_json: str = Query(""),
):
    filters = []

    if filters_json:
        try:
            raw = json.loads(filters_json)

            if isinstance(raw, list):
                for item in raw:
                    if not isinstance(item, dict):
                        continue

                    filters.append(
                        {
                            "field": str(
                                item.get(
                                    "field",
                                    "",
                                )
                            ).strip(),
                            "value": str(
                                item.get(
                                    "value",
                                    "",
                                )
                            ).strip(),
                        }
                    )
        except Exception:
            raise HTTPException(
                status_code=400,
                detail=(
                    "filters_json is invalid"
                ),
            )

    return manager.query_results(
        job_id,
        sheet,
        page,
        page_size,
        search,
        search_field,
        filter_expr=filter_expr,
        filters=filters,
        group_enabled=group_enabled,
        group_fields=group_fields or [],
        group_field=group_field,
        distinct_field=distinct_field,
        distinct_fields=distinct_fields,
        min_distinct=min_distinct,
    )

@app.get(
    "/api/v1/jobs/{job_id}/grouped-results"
)
def get_job_grouped_results(
    job_id: str,
    sheet: str = Query(...),

    group_fields: Optional[List[str]] = Query(
        None
    ),

    # Backward compatibility.
    group_field: str = Query(""),

    distinct_field: str = Query(""),
    distinct_fields: Optional[List[str]] = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(
        100,
        ge=1,
        le=500,
    ),
    filter_expr: str = Query(""),
    min_distinct: int = Query(
        2,
        ge=2,
        le=1000,
    ),
    search: str = Query(""),
):
    return manager.query_grouped_results(
        job_id,
        sheet,
        group_fields=group_fields or [],
        group_field=group_field,
        distinct_field=distinct_field,
        distinct_fields=distinct_fields,
        page=page,
        page_size=page_size,
        filter_expr=filter_expr,
        min_distinct=min_distinct,
        search=search,
    )


@app.get("/api/v1/jobs/{job_id}/download")
def download_job_file(job_id: str):
    job = manager.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="job not found")
    file_path = None
    if job.output_file and os.path.exists(job.output_file):
        file_path = job.output_file
    else:
        latest = manager._store.get_latest_succeeded_export_for_job(job_id)
        if latest:
            candidate = latest.get("file_path")
            if candidate and os.path.exists(candidate):
                file_path = candidate
    if not file_path:
        raise HTTPException(status_code=400, detail="output file not ready")
    file_name = os.path.basename(file_path)
    return FileResponse(
        file_path,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        filename=file_name,
    )


@app.post("/api/v1/jobs/{job_id}/exports")
def create_export(job_id: str, req: Optional[CreateExportRequest] = Body(None)):
    context = None
    if req is not None and (req.sheet or req.filter_expr or req.post_filter_expr or req.group_enabled or req.view_mode or req.search):
        context = {
            "sheet": req.sheet,
            "filter_expr": req.filter_expr,
            "post_filter_expr": req.post_filter_expr,
            "view_mode": req.view_mode,
            "search": req.search,
            "search_field": req.search_field,
            "pool_job_ids": req.pool_job_ids,
            "group_enabled": req.group_enabled,
            "group_fields": req.group_fields,
            "group_field": req.group_field,
            "distinct_field": req.distinct_field,
            "distinct_fields": req.distinct_fields,
            "min_distinct": req.min_distinct,
        }
    return manager.create_export(job_id, context=context)


@app.get("/api/v1/jobs/{job_id}/exports/{export_id}")
def get_export_status(job_id: str, export_id: str):
    row = manager.get_export(job_id, export_id)
    return {
        "export_id": row["export_id"],
        "job_id": row["job_id"],
        "status": row["status"],
        "created_at": _iso(row["created_at"]),
        "finished_at": _iso(row["finished_at"]),
        "has_file": bool(row.get("file_path") and os.path.exists(row["file_path"])),
        "error": row.get("error"),
    }


@app.get("/api/v1/jobs/{job_id}/exports/{export_id}/download")
def download_export(job_id: str, export_id: str):
    row = manager.get_export(job_id, export_id)
    if row["status"] != "succeeded":
        raise HTTPException(status_code=400, detail="export not ready")
    file_path = row.get("file_path")
    if not file_path or not os.path.exists(file_path):
        raise HTTPException(status_code=404, detail="export file not found")
    file_name = os.path.basename(file_path)
    return FileResponse(
        file_path,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        filename=file_name,
    )


@app.get("/api/v1/history")
def history(limit: int = Query(30, ge=1, le=200)):
    out = []
    terminal_jobs = [job for job in manager.list_jobs() if job.status == "succeeded"]
    for job in terminal_jobs[:limit]:
        if job.status == "succeeded":
            try:
                with manager.read_job_scope(job.job_id):
                    manager.ensure_result_cache(job.job_id)
                    job = manager.get_job(job.job_id) or job
            except Exception:
                if manager.get_job(job.job_id) is None:
                    continue
        counts = _default_counts()
        counts.update(job.counts or {})
        out.append(
            {
                "job_id": job.job_id,
                "env": job.payload.get("env"),
                "office_code": job.payload.get("office_code"),
                "customer_file": job.payload.get("customer_file"),
                "customer_count": job.payload.get("customer_count"),
                "from_date": job.payload.get("from_date"),
                "to_date": job.payload.get("to_date"),
                "status": job.status,
                "created_at": _iso(job.created_at),
                "started_at": _iso(job.started_at),
                "finished_at": _iso(job.finished_at),
                "counts": counts,
                **counts,
                "has_output": bool((job.output_file and os.path.exists(job.output_file)) or (job.case_files and len(job.case_files) > 0)),
            }
        )
    return {"items": out}
