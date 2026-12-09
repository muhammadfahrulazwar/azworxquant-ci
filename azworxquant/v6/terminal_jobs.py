"""Restart-safe, bounded synthetic terminal jobs. No user-provided command strings."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import asdict
from datetime import datetime, timezone
import json
from math import isfinite
import ntpath
import os
import re
from pathlib import Path, PureWindowsPath
import sqlite3
import stat
import subprocess
import sys
import threading
from time import monotonic
from uuid import uuid4

from azworxquant.v6.ledger import encode
from azworxquant.v6.tick_import import REPO

MAX_JOBS = 128
MAX_PENDING = 4
WALL_LIMIT = 90
SQLITE_LIMIT = 8 * 1024 * 1024
STAGES = {"queued", "starting", "fixture-verified", "offline-council", "forecasting",
          "strategy-research", "verifying-results", "completed", "cancelled", "failed"}


class JobError(ValueError):
    pass


def now():
    return datetime.now(timezone.utc).isoformat()


def _checked_root(path, *, strict):
    root = Path(path).absolute()
    if ".." in root.parts or (os.name == "nt" and root.drive.startswith(("\\\\?\\", "\\\\.\\"))):
        raise ValueError("artifact root uses traversal or a device namespace")
    for component in (*reversed(root.parents), root):
        try:
            metadata = component.lstat()
        except FileNotFoundError:
            if strict:
                raise
            continue
        if _is_link(metadata):
            raise ValueError("artifact root must not contain links or reparse points")
    # Windows can expand a normal short-name alias without traversing a link.
    canonical = root.resolve(strict=strict)
    if "private_histdata" in {part.casefold() for part in canonical.parts}:
        raise ValueError("artifact roots must be outside private historical directories")
    return canonical


def _is_link(metadata):
    return (stat.S_ISLNK(metadata.st_mode)
            or bool(getattr(metadata, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT))


def controlled_root(path):
    root = _checked_root(path, strict=False)
    if root.is_relative_to(REPO):
        raise ValueError("terminal roots must be outside the checkout")
    return root


def safe_file(root, name, *, limit=SQLITE_LIMIT):
    """Restrict server-owned artifact identifiers to regular local files."""
    try:
        reserved = ntpath.isreserved(name) if hasattr(ntpath, "isreserved") else PureWindowsPath(name).is_reserved()
        if (not name or name in {".", ".."} or any(char in name for char in "/\\:")
                or name.endswith((".", " ")) or reserved):
            raise ValueError("invalid artifact name")
        canonical_root = _checked_root(root, strict=True)
        path = canonical_root / name
        metadata = path.lstat()
        if (_is_link(metadata) or not stat.S_ISREG(metadata.st_mode)
                or metadata.st_size > limit):
            raise ValueError("invalid artifact type or size")
        resolved = path.resolve(strict=True)
        if resolved.parent != canonical_root or resolved != path:
            raise ValueError("artifact escaped its root")
        return resolved
    except (OSError, ValueError, RuntimeError):
        raise ValueError("artifact unavailable or outside the configured root") from None


@contextmanager
def open_readonly(root, name):
    path = safe_file(root, name)
    for suffix in ("-wal", "-shm", "-journal"):
        if path.with_name(path.name + suffix).exists() or path.with_name(path.name + suffix).is_symlink():
            raise ValueError("only closed SQLite artifacts may be inspected")
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        yield db


def validate_spec(spec):
    if isinstance(spec, dict) and spec.get("kind") == "orchestrator":
        from azworxquant.v6.orchestrator import configuration

        if set(spec) != {"kind", "dataset", "strategy", "engine", "session"} or (
            spec["dataset"], spec["strategy"], spec["engine"]
        ) not in {("strategy-lab-v1", "S3", "stdlib-reference"),
                  ("strategy-lab-aligned-v2", "S3", "stdlib-reference")}:
            raise JobError("unsupported_job")
        try:
            cfg = configuration(spec["session"])
            if cfg.dataset != spec["dataset"]:
                raise ValueError("session dataset mismatch")
            return {**spec, "session": asdict(cfg)}
        except (ValueError, TypeError):
            raise JobError("invalid_research_configuration") from None
    if isinstance(spec, dict) and spec.get("kind") == "strategy-lab":
        from azworxquant.v6.strategy_lab import configuration

        if set(spec) != {"kind", "dataset", "strategy", "engine", "research"} or (
            spec["dataset"], spec["strategy"], spec["engine"]
        ) != ("strategy-lab-v1", "S3", "stdlib-reference"):
            raise JobError("unsupported_job")
        try:
            normalized = configuration(spec["research"])
        except ValueError:
            raise JobError("invalid_research_configuration") from None
        return {**spec, "research": asdict(normalized)}
    if not isinstance(spec, dict) or set(spec) != {"kind", "dataset", "strategy", "engine"}:
        raise JobError("unsupported_job")
    kind, dataset, strategy, engine = (spec[k] for k in ("kind", "dataset", "strategy", "engine"))
    if (dataset != "xauusd-fixture" or kind not in ("backtest", "council", "forecast")
            or strategy not in ("S0", "S1", "S2") or engine not in ("stdlib-reference", "nautilus")):
        raise JobError("unsupported_job")
    if strategy == "S2" and engine != "stdlib-reference":
        raise JobError("unsupported_engine_strategy")
    if kind == "council" and strategy != "S1":
        raise JobError("unsupported_council_strategy")
    if kind == "forecast" and (strategy != "S1" or engine != "stdlib-reference"):
        raise JobError("unsupported_forecast_configuration")
    return spec


class Jobs:
    def __init__(self, directory, *, research_sources=None, external_broker=None):
        self.research_sources = research_sources or {}
        self.external_broker = external_broker
        self.root = controlled_root(directory)
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if (self.root / "jobs.sqlite").exists():
            safe_file(self.root, "jobs.sqlite")
        for name in ("jobs.sqlite", "jobs.sqlite-journal", "jobs.sqlite-wal", "jobs.sqlite-shm", ".owner.lock"):
            if (self.root / name).is_symlink():
                raise ValueError("unsafe terminal state file")
        self.database = self.root / "jobs.sqlite"
        self._owner = (self.root / ".owner.lock").open("a+b")
        try:
            if os.name == "nt":
                import msvcrt
                self._owner.seek(0)
                msvcrt.locking(self._owner.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self._owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self._owner.close()
            raise ValueError("terminal already owns this workspace") from None
        self._lock = threading.Lock()
        self._shutdown = threading.Event()
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="synthetic-research")
        self._broker_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="terminal-broker")
        self._broker_future = None
        self.db("""CREATE TABLE IF NOT EXISTS jobs(
            id TEXT PRIMARY KEY, spec TEXT NOT NULL, state TEXT NOT NULL, stage TEXT NOT NULL,
            created TEXT NOT NULL, started TEXT, ended TEXT, duration REAL, error TEXT,
            cancel_requested INTEGER NOT NULL DEFAULT 0)""")
        self.db("""CREATE TABLE IF NOT EXISTS job_events(
            sequence INTEGER PRIMARY KEY, job_id TEXT NOT NULL, utc TEXT NOT NULL, stage TEXT NOT NULL,
            detail TEXT)""")
        for interrupted in self.db("SELECT id FROM jobs WHERE state IN ('queued','running')"):
            self.log(interrupted["id"], "failed", "interrupted_by_restart")
        self.db("""UPDATE jobs SET state='failed', stage='failed', ended=?, error='interrupted_by_restart'
                   WHERE state IN ('queued','running')""", (now(),))

    def db(self, query, args=()):
        with closing(sqlite3.connect(self.database, timeout=3)) as db, db:
            db.row_factory = sqlite3.Row
            return [dict(row) for row in db.execute(query, args)]

    def log(self, job_id, stage, detail=None):
        self.db("INSERT INTO job_events(job_id,utc,stage,detail) VALUES (?,?,?,?)",
                (job_id, now(), stage, detail))

    def history(self, job_id):
        return self.db("SELECT utc,stage,detail FROM job_events WHERE job_id=? ORDER BY sequence LIMIT 32",
                       (job_id,))

    def get(self, job_id):
        rows = self.db("SELECT * FROM jobs WHERE id=?", (job_id,))
        return self.public(rows[0]) if rows else None

    def list(self):
        return [self.public(row) for row in self.db("SELECT * FROM jobs ORDER BY created DESC LIMIT ?", (MAX_JOBS,))]

    @staticmethod
    def public(row):
        return {**row, "spec": json.loads(row["spec"]), "cancel_requested": bool(row["cancel_requested"])}

    def submit(self, spec):
        spec = validate_spec(spec)
        if spec["kind"] == "orchestrator" and spec["session"]["mode"] == "configured-external":
            if self.external_broker is None or not spec["session"].get("external_authorized"):
                raise JobError("external_not_authorized")
        serialized = encode(spec)
        with self._lock:
            prior = self.db("""SELECT id FROM jobs WHERE spec=? AND state IN ('queued','running','completed')
                               ORDER BY created DESC LIMIT 1""", (serialized,))
            if prior and spec["kind"] != "orchestrator":
                return self.get(prior[0]["id"]), True
            counts = self.db("""SELECT count(*) AS total, sum(state IN ('queued','running')) AS pending FROM jobs""")[0]
            if counts["total"] >= MAX_JOBS or (counts["pending"] or 0) >= MAX_PENDING or self._shutdown.is_set():
                raise JobError("queue_full")
            job_id = uuid4().hex
            work = self.root / job_id
            work.mkdir(mode=0o700)
            (work / "config.json").write_text(serialized, encoding="utf-8")
            self.db("INSERT INTO jobs(id,spec,state,stage,created) VALUES (?,?, 'queued','queued',?)",
                    (job_id, serialized, now()))
            self.log(job_id, "queued")
            self._executor.submit(self._run, job_id)
            return self.get(job_id), False

    def resume(self, job_id):
        with self._lock:
            job = self.get(job_id)
            if (not job or job["spec"]["kind"] != "orchestrator" or job["state"] != "failed"
                    or job["cancel_requested"]
                    or job["error"] not in ("interrupted_by_restart", "terminal_stopped")):
                raise JobError("session_not_resumable")
            pending = self.db("SELECT count(*) AS n FROM jobs WHERE state IN ('queued','running')")[0]["n"]
            if pending >= MAX_PENDING or self._shutdown.is_set():
                raise JobError("queue_full")
            self.db("""UPDATE jobs SET state='queued',stage='queued',ended=NULL,error=NULL
                       WHERE id=?""", (job_id,))
            self.log(job_id, "queued", "operator_resume")
            self._executor.submit(self._run, job_id)
            return self.get(job_id)

    def cancel(self, job_id):
        with self._lock:
            job = self.get(job_id)
            if job is None:
                return None
            if job["state"] == "queued":
                self.db("UPDATE jobs SET state='cancelled',stage='cancelled',ended=? WHERE id=?", (now(), job_id))
                self.log(job_id, "cancelled")
            elif job["state"] == "running":
                self.db("UPDATE jobs SET cancel_requested=1 WHERE id=?", (job_id,))
            return self.get(job_id)

    def _run(self, job_id):
        start = monotonic()
        with self._lock:
            job = self.get(job_id)
            if job["state"] != "queued" or self._shutdown.is_set():
                return
            self.db("UPDATE jobs SET state='running',stage='starting',started=? WHERE id=?", (now(), job_id))
            self.log(job_id, "starting")
        work = self.root / job_id
        state, reason = "failed", "worker_failed"
        is_session = job["spec"]["kind"] == "orchestrator"
        wall_limit = (job["spec"]["session"]["wall_seconds"] + 2 if is_session else
                      job["spec"].get("research", {}).get("wall_seconds", WALL_LIMIT))
        cancellation_started = None
        child_env = {k: v for k, v in os.environ.items() if k in (
            "PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "TMPDIR", "PYTHONPATH", "LD_LIBRARY_PATH",
        )}
        child_env.update(AQ_MODE="paper", OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1",
                         POLARS_MAX_THREADS="1", HF_HUB_OFFLINE="1", TRANSFORMERS_OFFLINE="1")
        if is_session:
            for name, path in self.research_sources.items():
                child_env["AQ_RESEARCH_" + name.upper()] = str(path)
        generation = uuid4().hex
        if is_session:
            deadline = start + job["spec"]["session"]["wall_seconds"]
            child_env["AQ_ORCHESTRATOR_DEADLINE"] = str(deadline)
        broker_cancelled = threading.Event()
        if self.external_broker is not None:
            child_env["AQ_BROKER_GENERATION"] = generation
            child_env["AQ_BROKER_MOCK"] = "1" if getattr(self.external_broker, "mock", True) else "0"
        try:
            with subprocess.Popen([sys.executable, "-m", "azworxquant.v6.terminal_worker", str(work)],
                                  cwd=REPO, env=child_env, stdin=subprocess.DEVNULL,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as worker:
                while worker.poll() is None:
                    current = self.get(job_id)
                    tick = monotonic()
                    if is_session and current["cancel_requested"] and cancellation_started is None:
                        broker_cancelled.set()
                        (work / "cancel.request").touch(exist_ok=True)
                        cancellation_started = tick
                    cancel_now = current["cancel_requested"] and (
                        not is_session or tick - cancellation_started >= 2)
                    if self._shutdown.is_set() or cancel_now or tick - start > wall_limit:
                        worker.terminate()
                        try:
                            worker.wait(timeout=2)
                        except subprocess.TimeoutExpired:
                            worker.kill()
                        if current["cancel_requested"]:
                            state, reason = "cancelled", None
                        elif self._shutdown.is_set():
                            reason = "terminal_stopped"
                        else:
                            reason = "runtime_limit_exceeded" if is_session else "worker_timeout"
                        break
                    try:
                        stage = safe_file(work, "stage", limit=64).read_text()
                    except (OSError, ValueError):
                        stage = ""
                    allowed = STAGES
                    if is_session:
                        from azworxquant.v6.orchestrator import ALL_STAGES
                        allowed = ALL_STAGES
                    if stage in allowed and stage != current["stage"]:
                        self.db("UPDATE jobs SET stage=? WHERE id=?", (stage, job_id))
                        self.log(job_id, stage)
                    if (is_session and job["spec"]["session"]["mode"] == "configured-external"
                            and self.external_broker is not None and tick < deadline
                            and not broker_cancelled.is_set()
                            and (self._broker_future is None or self._broker_future.done())
                            and (work / f"broker_req_{generation}.json").exists()):
                        self._broker_future = self._broker_executor.submit(
                            self._handle_broker_request, work, job["spec"], generation, deadline,
                            broker_cancelled, self.external_broker,
                        )
                    self._shutdown.wait(0.08)
                else:
                    if worker.returncode == 0:
                        safe_file(work, "result.json", limit=65536)
                        state, reason = "completed", None
        except (OSError, ValueError):
            reason = "worker_failed"
        finally:
            broker_cancelled.set()
        with self._lock:
            if state == "completed" and self.get(job_id)["cancel_requested"]:
                state = "cancelled"
            self.log(job_id, state, reason)
            self.db("UPDATE jobs SET state=?,stage=?,ended=?,duration=?,error=? WHERE id=?",
                    (state, state, now(), round(monotonic() - start, 3), reason, job_id))

    def _handle_broker_request(self, work, job_spec, generation, deadline, broker_cancelled, broker):
        import base64
        from azworxquant.v6.ai_gateway import ATTEMPT_FAILURE, AttemptError
        from azworxquant.v6.runtime import _atomic_write_derived

        req_path = work / f"broker_req_{generation}.json"
        request_id = None
        accounting = None

        def cancelled():
            return broker_cancelled.is_set() or self._shutdown.is_set()

        try:
            if (job_spec.get("kind") != "orchestrator"
                    or job_spec.get("session", {}).get("mode") != "configured-external"
                    or not job_spec.get("session", {}).get("external_authorized")):
                raise AttemptError("external_not_authorized")
            req = json.loads(safe_file(work, f"broker_req_{generation}.json", limit=2 * 1024 * 1024).read_bytes())
            if not isinstance(req, dict) or set(req) != {"id", "cycle", "deadline", "provider", "path", "body_b64"}:
                raise AttemptError("invalid_broker_request")
            if (not all(isinstance(req[key], str) for key in ("id", "provider", "path", "body_b64"))
                    or not re.fullmatch(r"[a-f0-9]{32}", req["id"])
                    or type(req["deadline"]) not in (int, float) or not isfinite(req["deadline"])
                    or type(req["cycle"]) is not int
                    or not 1 <= req["cycle"] <= job_spec["session"]["max_cycles"]):
                raise AttemptError("invalid_broker_request")
            request_id = req["id"]
            deadline = min(req["deadline"], deadline)
            req_path.unlink(missing_ok=True)
            body = base64.b64decode(req["body_b64"], validate=True)
            raw_resp = broker(req["provider"], req["path"], body, session_cfg=job_spec["session"],
                              work=work, cycle=req["cycle"], deadline=deadline, cancelled=cancelled)
            if cancelled() or monotonic() >= deadline:
                return
            _atomic_write_derived(
                work / f"broker_resp_{generation}.json",
                json.dumps({"id": request_id, "body_b64": base64.b64encode(raw_resp).decode("ascii")}, allow_nan=False).encode(),
            )
            return
        except AttemptError as exc:
            label = str(exc)
            reason = label if ATTEMPT_FAILURE.fullmatch(label) else "provider_unavailable"
            if exc.metadata and "usage_state" in exc.metadata:
                accounting = exc.metadata
        except (ValueError, TypeError):
            reason = "invalid_broker_request"
        except Exception:
            reason = "provider_unavailable"
        req_path.unlink(missing_ok=True)
        self.log(work.name, "broker-error", reason)
        if cancelled() or monotonic() >= deadline:
            return
        _atomic_write_derived(work / f"broker_err_{generation}.json",
                              json.dumps({"id": request_id, "error": reason, "accounting": accounting}).encode())

    def close(self):
        self._shutdown.set()
        self._executor.shutdown(wait=True, cancel_futures=True)
        self._broker_executor.shutdown(wait=True, cancel_futures=True)
        self.db("""UPDATE jobs SET state='failed',stage='failed',ended=?,error='terminal_stopped'
                   WHERE state='queued'""", (now(),))
        if os.name == "nt":
            import msvcrt
            try:
                self._owner.seek(0)
                msvcrt.locking(self._owner.fileno(), msvcrt.LK_UNLCK, 1)
            except OSError:
                pass
        self._owner.close()
