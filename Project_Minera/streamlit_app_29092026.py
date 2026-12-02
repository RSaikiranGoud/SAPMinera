"""
streamlit_app.py — Client-facing UI for the Contract Documents downloader.

Place this file at the project ROOT, alongside main.py, so the existing
relative imports (contract_workspace.contract_workspace, utils.*, etc.)
resolve exactly the way they already do for main.py.

Run with:
    python -m streamlit run streamlit_app.py

WHAT THIS DOES
---------------
- Wraps the existing ContractDocuments class (unchanged core logic —
  checkpointing, adaptive rate limiting, line-item background thread,
  circuit breaker all still apply exactly as before).
- Two modes: download everything, or a user-supplied list of contract IDs.
- Runs the actual download on a background thread so the UI stays
  responsive and can poll live progress.
- Top-line counters + raw log, driven by the progress_callback hook added
  to ContractDocuments — no log-scraping involved.
- SQL loading to dbo.contract_documents is automatic (hardcoded PROD
  credentials — see SQL_* constants below), firing every DB_FLUSH_EVERY
  completed contracts (default 5, see DB_FLUSH_EVERY below), and once more
  forced at the end of the run — so a short run of 1-4 contracts still gets
  its rows loaded instead of waiting for a fifth contract. No table-wide
  truncation is performed. Instead, each batch is made idempotent using
  (contract_id, document_id): matching rows are replaced inside one SQL
  transaction, then a post-insert row-count verification query confirms
  that the load is visible in dbo.contract_documents.

NOT YET VALIDATED AGAINST LIVE ARIBA — this hasn't run against the real
API from this environment. Test with a small contract ID list first.
"""

import threading
import time
import os
import json
import queue
import traceback
from pathlib import Path
from collections import deque
from datetime import datetime
from dotenv import load_dotenv

import pandas as pd
import streamlit as st

from contract_workspace.contract_documents.contract_documents import ContractDocuments

try:
    from contract_workspace.contract_workspace import ContractWorkspace
    HAS_CONTRACT_WORKSPACE = True
except Exception:
    HAS_CONTRACT_WORKSPACE = False

load_dotenv(dotenv_path="./.env.database")

LOG_DIR = Path("./streamlit_run_logs")
LOG_DIR.mkdir(parents=True, exist_ok=True)


# ----------------------------------------------------------------------
# Minimal PhaseLogger-compatible adapter.
# ContractDocuments calls: header, meta, start_phase, item, info,
# warning, error. This satisfies that interface and ALSO pushes every
# line into a bounded deque that the UI can render as a raw log if
# needed, without depending on the real PhaseLogger implementation.
# ----------------------------------------------------------------------
class StreamlitLogger:
    def __init__(self, raw_log: deque, log_file_path: str | None = None):
        self._raw_log = raw_log
        self._log_file_path = log_file_path
        if self._log_file_path:
            # Truncate/create fresh at the start of each run so old runs
            # never bleed into a new run's log file.
            with open(self._log_file_path, "w", encoding="utf-8") as f:
                f.write(f"=== Run started {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} ===\n")

    def _push(self, level: str, msg: str):
        ts = datetime.now().strftime("%H:%M:%S")
        line = f"[{ts}] [{level}] {msg}"
        self._raw_log.append(line)
        if self._log_file_path:
            try:
                with open(self._log_file_path, "a", encoding="utf-8") as f:
                    f.write(line + "\n")
            except Exception:
                pass  # never let disk logging break the actual pipeline

    def header(self, msg): self._push("HEADER", msg)
    def meta(self, msg): self._push("META", msg)
    def start_phase(self, msg): self._push("PHASE", msg)
    def item(self, label, msg): self._push("ITEM", f"{label} — {msg}")
    def info(self, msg): self._push("INFO", msg)
    def success(self, msg): self._push("SUCCESS", msg)
    def debug(self, msg): self._push("DEBUG", msg)
    def warning(self, msg): self._push("WARN", msg)
    def error(self, msg): self._push("ERROR", msg)
    def close(self): pass

    def __getattr__(self, name):
        # Safety net: the real PhaseLogger's full method list isn't
        # available here (this UI wraps ContractDocuments/ContractWorkspace
        # without their actual logger source), so any method call we didn't
        # explicitly guess (like the .success() this crashed on) would
        # otherwise be an AttributeError that kills the whole run. Instead,
        # log it generically under the method name so nothing is silently
        # lost, and note it here so a real method can be added above later.
        def _fallback(*args, **kwargs):
            msg = args[0] if args else kwargs.get("msg", "")
            self._push(name.upper(), str(msg))
        return _fallback


# ----------------------------------------------------------------------
# Shared run state. A plain dict + lock, NOT st.session_state fields
# accessed from the background thread (Streamlit's session_state is not
# thread-safe to mutate from a non-Streamlit thread in all versions —
# this wrapper dict pattern avoids that ambiguity entirely).
# ----------------------------------------------------------------------
def new_run_state():
    return {
        "running": False,
        "finished": False,
        "cancelled": False,
        "cancel_requested": False,
        "error": None,
        "started_at": None,
        "finished_at": None,
        "log_file_path": None,

        # Contract-level counters
        "contract_total": 0,
        "contract_done": 0,
        "contract_success": 0,
        "contract_partial": 0,
        "contract_permanent_error": 0,
        "contract_transient_error": 0,

        # Line-item counters
        "li_queued": 0,
        "li_success": 0,
        "li_error": 0,

        # Top-line counters
        "total_docs_processed": 0,
        "total_docs_errored": 0,
        "pacing_doc": None,
        "pacing_line_item": None,

        # Rolling-window throughput: list of (timestamp, doc_count) entries,
        # one per contract's batch of standard docs and one per successful
        # line item. Filtered to the trailing 60 minutes when displayed, to
        # answer "are we actually hitting ~160 docs/hour". Pruned
        # periodically (see _prune_doc_log) so a multi-hour run doesn't
        # grow this unboundedly.
        "doc_completion_log": deque(),

        "raw_log": deque(maxlen=500),
    }


def _prune_doc_log(log: deque, max_age_seconds: int = 7200):
    """Drops entries older than max_age_seconds (default 2h) so a
    multi-hour run doesn't grow this list unboundedly. We only ever need
    the trailing 60 minutes for the displayed rate, 2h is just headroom."""
    cutoff = time.time() - max_age_seconds
    while log and log[0][0] < cutoff:
        log.popleft()


def make_progress_callback(state: dict, lock: threading.Lock, mode: str):
    _last_write = {"t": 0.0}

    def _maybe_write_snapshot():
        # Throttled to ~once/2s — cheap enough to call on every event
        # without hammering disk on a fast run.
        now = time.time()
        if now - _last_write["t"] >= 2.0:
            _last_write["t"] = now
            write_live_snapshot(state, lock, mode)

    def _cb(event_type: str, payload: dict):
        with lock:
            if event_type == "run_started":
                state["contract_total"] = payload["total_contracts"]

            elif event_type == "contract_done":
                state["contract_done"] = payload["index"]
                status = payload["status"]
                if status == "Success":
                    state["contract_success"] += 1
                elif status == "PartialError":
                    state["contract_partial"] += 1
                elif status == "PermanentError":
                    state["contract_permanent_error"] += 1
                elif status == "TransientError":
                    state["contract_transient_error"] += 1
                # Standard (non-line-item) docs for this contract, logged as
                # one batch entry at completion time — good enough
                # granularity for an hourly rate without needing
                # per-document timestamps from the fetch layer.
                success_docs = payload.get("success_count", 0)
                if success_docs:
                    state["doc_completion_log"].append((time.time(), success_docs))
                    _prune_doc_log(state["doc_completion_log"])

            elif event_type == "progress_tick":
                state["total_docs_processed"] = payload["total_docs_processed"]
                state["total_docs_errored"] = payload["total_docs_errored"]
                state["pacing_doc"] = payload["pacing_doc"]
                state["pacing_line_item"] = payload["pacing_line_item"]
                # NOTE: intentionally NOT overwriting li_queued here anymore —
                # line_item_queued / line_item_done already keep it exact in
                # real time (via the live queue_size), and progress_tick only
                # fires every PROGRESS_LOG_EVERY contracts, so using its
                # (staler) li_queued value here would occasionally jump the
                # displayed count backward.
                state["li_success"] = payload["li_success"]
                state["li_error"] = payload["li_error"]

            elif event_type == "line_item_queued":
                state["li_queued"] = payload["queue_size"]

            elif event_type == "line_item_done":
                if payload["status"] == "Success":
                    state["li_success"] += 1
                    state["doc_completion_log"].append((time.time(), 1))
                    _prune_doc_log(state["doc_completion_log"])
                else:
                    state["li_error"] += 1
                # queue_size reflects the queue immediately after this job
                # was dequeued — exact, not incremental, so it can't drift.
                if "queue_size" in payload:
                    state["li_queued"] = payload["queue_size"]

            elif event_type == "circuit_breaker_tripped":
                state["error"] = (f"Circuit breaker tripped after "
                                   f"{payload['consecutive_failures']} consecutive failures.")

            elif event_type == "run_cancelled":
                state["cancelled"] = True

            elif event_type == "run_finished":
                state["total_docs_processed"] = payload["total_docs_processed"]
                state["total_docs_errored"] = payload["total_docs_errored"]
                state["li_success"] = payload["li_success"]
                state["li_error"] = payload["li_error"]

        _maybe_write_snapshot()

    return _cb


def _live_state_path(mode: str) -> Path:
    return Path("./contract_workspace/data") / f"live_state_{mode.lower()}.json"


def _cancel_flag_path(mode: str) -> Path:
    return Path("./contract_workspace/data") / f"cancel_{mode.lower()}.flag"


def write_live_snapshot(state: dict, lock: threading.Lock, mode: str):
    """
    Dumps a small JSON snapshot of the run state to disk. This is what lets
    the UI recover after the browser tab reloads (Edge/Chrome will silently
    reload a background/discarded tab after it's been idle a while, which
    creates a brand-new Streamlit session with a blank st.session_state —
    the download itself keeps running fine server-side on its daemon
    thread, but without this file the new session would have no way to
    show that). Safe to call frequently; failures are swallowed so a
    disk hiccup never interrupts the actual download.
    """
    try:
        with lock:
            snapshot = {
                "running": state["running"],
                "finished": state["finished"],
                "cancelled": state["cancelled"],
                "error": state["error"],
                "started_at": state["started_at"],
                "contract_total": state["contract_total"],
                "contract_done": state["contract_done"],
                "contract_success": state["contract_success"],
                "contract_partial": state["contract_partial"],
                "contract_permanent_error": state["contract_permanent_error"],
                "contract_transient_error": state["contract_transient_error"],
                "li_queued": state["li_queued"],
                "li_success": state["li_success"],
                "li_error": state["li_error"],
                "total_docs_processed": state["total_docs_processed"],
                "total_docs_errored": state["total_docs_errored"],
                "log_file_path": state["log_file_path"],
                "heartbeat": time.time(),
            }
        path = _live_state_path(mode)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(snapshot))
    except Exception:
        pass  # never let snapshot persistence break the actual pipeline


def read_live_snapshot(mode: str, max_age_seconds: float = 180.0):
    """Returns the on-disk snapshot if it exists and is fresh (a heartbeat
    within max_age_seconds ago means a run is genuinely still active right
    now, in THIS or any other browser session/tab), else None."""
    path = _live_state_path(mode)
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text())
        if time.time() - data.get("heartbeat", 0) > max_age_seconds:
            return None
        return data
    except Exception:
        return None


# ----------------------------------------------------------------------
# SQL target for the automatic document-metadata sync. One-time client
# run, so per client instruction these are hardcoded here rather than
# pulled from an env file (mirrors DB credentials already hardcoded the
# same way in ContractWorkspace's own PROD branch).
# ----------------------------------------------------------------------
SQL_SERVER = os.getenv("SQL_SERVER", "DCSQLPRODB01")
SQL_PORT = int(os.getenv("SQL_PORT", "1733"))
SQL_DATABASE = os.getenv("SQL_DATABASE", "AribaProduction")
SQL_USERNAME = os.getenv("SQL_USERNAME", "User_AribaH")
SQL_PASSWORD = os.getenv("SQL_PASSWORD")
SQL_DRIVER = os.getenv("SQL_DRIVER", "ODBC Driver 17 for SQL Server")
SQL_TABLE = "contract_documents"
SQL_KEY_COLUMNS = ("contract_id", "document_id")

# How many COMPLETED CONTRACTS trigger a SQL load. The requirement is
# deliberately contract-based (not document-row-based): after contracts
# 5, 10, 15, ... the accumulated metadata is loaded to SQL. A run that
# finishes with fewer than 5 contracts is force-flushed at the end.
DB_FLUSH_EVERY = int(os.getenv("DB_FLUSH_EVERY", "5"))

# Same rename map fetch_documents() uses for the Excel export — applied
# here too so the DB load lands in the same column names as
# ContractWorkspace's own contract_documents table (e.g. lastModifiedDate
# -> file_last_modified_date), rather than the raw Ariba field names.
SQL_FIELD_MAPPING = {
    "id": "document_id", "name": "file_desc", "version": "file_version",
    "parentFolderId": "parent_folderid", "projectId": "project_id",
    "owner": "owner_name", "lastModifiedDate": "file_last_modified_date",
    "creationDate": "file_creation_date", "active": "active_ind",
    "documentType": "document_type", "signedDocumentId": "signed_doc_id",
}


def _build_sql_engine():
    import urllib.parse
    from sqlalchemy import create_engine

    safe_usr = urllib.parse.quote_plus(SQL_USERNAME)
    safe_pwd = urllib.parse.quote_plus(SQL_PASSWORD)
    server = f"{SQL_SERVER},{SQL_PORT}" if SQL_PORT else SQL_SERVER
    driver = SQL_DRIVER.replace(" ", "+")
    connection_url = f"mssql+pyodbc://{safe_usr}:{safe_pwd}@{server}/{SQL_DATABASE}?driver={driver}"
    return create_engine(connection_url)


def check_db_connection(logger) -> bool:
    """
    Tests the DB connection once, up front, and logs the result explicitly
    to the run's raw log/log file — so a bad connection string, blocked
    port, or wrong password shows up immediately as a visible line in the
    UI instead of silently never loading any rows. The download itself
    still proceeds either way — DB sync just won't happen if this fails.
    """
    try:
        from sqlalchemy import text
        engine = _build_sql_engine()
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
        logger.info(f"===== DB SYNC: connected to {SQL_SERVER}/{SQL_DATABASE} OK. "
                    f"Will load to dbo.{SQL_TABLE} every {DB_FLUSH_EVERY} completed contract(s), "
                    f"plus a forced final load at end of run. Existing rows with the same "
                    f"(contract_id, document_id) will be replaced transactionally; "
                    f"there is no table-wide truncate. =====")
        return True
    except Exception as e:
        logger.error(f"===== DB SYNC: CONNECTION FAILED ({e}). Continuing download with Excel/SharePoint "
                      f"only — no rows will be loaded to dbo.{SQL_TABLE} this run. =====")
        return False


def make_db_flush_callback(logger, db_ok: bool):
    """
    Returns a callback that loads a batch of metadata rows to
    dbo.contract_documents, or None if the up-front connectivity check
    failed — ContractDocuments treats None as "no DB hook" automatically.

    IMPORTANT RESTART / DUPLICATE-SAFETY BEHAVIOUR
    ------------------------------------------------
    ContractDocuments uses contract_progress_<mode>.csv as the download
    checkpoint. A contract can therefore legitimately be retried after an
    interrupted run, a forced re-download, or a recovery operation.

    A blind pandas.to_sql(..., if_exists="append") is unsafe in that situation:
    if SQL had already received a document row before the process stopped,
    retrying the same contract would insert the same document again.

    This callback therefore treats (contract_id, document_id) as the
    document-metadata business key:
      1. Rename/normalise the incoming rows.
      2. Remove duplicate keys inside the current batch, keeping the latest.
      3. Start ONE SQL transaction.
      4. Delete only target rows whose keys occur in this batch.
      5. Append the fresh version of those rows using the SAME transaction.
      6. Commit only if both delete and insert succeed.

    If anything fails after the transaction begins, SQLAlchemy rolls the
    transaction back, so we do not leave dbo.contract_documents in the
    dangerous "old rows deleted but new rows not inserted" state.

    This is intentionally NOT a TRUNCATE and does not touch unrelated
    contracts/documents already in the table.

    Explicitly targets the 'dbo' schema on every call — pandas' to_sql()
    otherwise falls back to whatever the connecting login's DEFAULT
    SCHEMA is, which for a SQL login isn't guaranteed to be 'dbo'. If it
    isn't, to_sql can auto-create a same-named table under that other
    schema and write there with zero errors — which looks identical to
    "nothing happened" when you're checking dbo.contract_documents.

    Mirrors ContractWorkspace's own datetime handling for
    file_last_modified_date / file_creation_date so those values land as
    real SQL datetimes rather than timezone-aware/raw strings.
    """
    if not db_ok:
        return None

    import json as _json
    from sqlalchemy import text as _text

    engine = _build_sql_engine()

    def _delete_existing_document_keys(connection, key_df: pd.DataFrame) -> int:
        """
        Delete only rows already present in dbo.contract_documents whose
        (contract_id, document_id) appears in the incoming batch.

        SQL Server has a 2100-parameter limit. Each key consumes two
        parameters, so batches of 500 keys stay comfortably below that
        limit (1000 parameters per DELETE statement).
        """
        deleted_total = 0
        key_rows = list(key_df.itertuples(index=False, name=None))
        key_batch_size = 500

        for start_idx in range(0, len(key_rows), key_batch_size):
            batch = key_rows[start_idx:start_idx + key_batch_size]
            values_sql = []
            params = {}

            for idx, (contract_id, document_id) in enumerate(batch):
                cid_param = f"cid_{idx}"
                did_param = f"did_{idx}"
                values_sql.append(f"(:{cid_param}, :{did_param})")
                params[cid_param] = contract_id
                params[did_param] = document_id

            delete_sql = _text(
                f"""
                DELETE target
                FROM dbo.{SQL_TABLE} AS target
                INNER JOIN (
                    VALUES {", ".join(values_sql)}
                ) AS incoming(contract_id, document_id)
                    ON target.contract_id = incoming.contract_id
                   AND target.document_id = incoming.document_id;
                """
            )

            result = connection.execute(delete_sql, params)
            if result.rowcount and result.rowcount > 0:
                deleted_total += result.rowcount

        return deleted_total

    def _flush(rows: list):
        logger.info(
            f"DB SYNC: preparing {len(rows)} buffered row(s) for dbo.{SQL_TABLE}..."
        )

        if not rows:
            logger.info("DB SYNC: nothing to flush.")
            return

        # Apply the same field names used by ContractDocuments' metadata
        # Excel, so SQL and the exported workbook stay aligned.
        renamed = [
            {
                SQL_FIELD_MAPPING.get(k, k): (
                    _json.dumps(v, ensure_ascii=False)
                    if isinstance(v, (list, dict)) and v
                    else (None if isinstance(v, (list, dict)) else v)
                )
                for k, v in row.items()
            }
            for row in rows
        ]

        df = pd.DataFrame(renamed)

        # These fields are useful operational telemetry/UI context but are
        # not columns in dbo.contract_documents.
        db_excluded_fields = {
            "file_category",
            "api_duration_sec",
            "upload_duration_sec",
            "total_duration_sec",
            "childrenDocument",
        }
        df = df.drop(columns=db_excluded_fields, errors="ignore")

        # Idempotent loading depends on these two fields. If either column is
        # missing, do NOT silently append: raising here makes
        # ContractDocuments retain its DB buffer for a later retry instead
        # of risking duplicates or losing rows.
        missing_key_columns = [
            col for col in SQL_KEY_COLUMNS if col not in df.columns
        ]
        if missing_key_columns:
            raise ValueError(
                "DB SYNC cannot safely load rows because required key column(s) "
                f"are missing: {missing_key_columns}"
            )

        # A metadata row without either part of the key cannot be safely
        # upserted. Fail the whole callback so ContractDocuments retains the
        # buffered rows rather than clearing them after a partial load.
        null_key_mask = df[list(SQL_KEY_COLUMNS)].isna().any(axis=1)
        if null_key_mask.any():
            bad_count = int(null_key_mask.sum())
            sample = df.loc[null_key_mask, list(SQL_KEY_COLUMNS)].head(5).to_dict("records")
            raise ValueError(
                f"DB SYNC found {bad_count} row(s) with null contract_id/document_id. "
                f"Sample: {sample}"
            )

        # Normalise the key fields so values such as numeric-looking document
        # IDs do not compare differently merely because pandas inferred a
        # different dtype in one run.
        for key_col in SQL_KEY_COLUMNS:
            df[key_col] = df[key_col].astype(str).str.strip()

        empty_key_mask = (
            (df["contract_id"] == "")
            | (df["document_id"] == "")
            | (df["contract_id"].str.lower() == "nan")
            | (df["document_id"].str.lower() == "nan")
        )
        if empty_key_mask.any():
            bad_count = int(empty_key_mask.sum())
            sample = df.loc[empty_key_mask, list(SQL_KEY_COLUMNS)].head(5).to_dict("records")
            raise ValueError(
                f"DB SYNC found {bad_count} row(s) with blank/invalid "
                f"contract_id/document_id. Sample: {sample}"
            )

        # The same document can occur more than once in the in-memory buffer
        # after a force re-download or recovery path. Keep only the latest
        # representation before touching SQL.
        before_dedupe = len(df)
        df = df.drop_duplicates(
            subset=list(SQL_KEY_COLUMNS),
            keep="last",
        ).reset_index(drop=True)
        removed_in_batch = before_dedupe - len(df)

        if removed_in_batch:
            logger.warning(
                f"DB SYNC: removed {removed_in_batch} duplicate "
                f"(contract_id, document_id) row(s) from the current batch "
                f"before loading."
            )

        for col in ("file_last_modified_date", "file_creation_date"):
            if col in df.columns:
                df[col] = (
                    pd.to_datetime(df[col], errors="coerce", utc=True)
                    .dt.tz_localize(None)
                )

        # load_ts is refreshed whenever this metadata row is inserted/replaced.
        df["load_ts"] = pd.Timestamp.now()

        # IMPORTANT: delete + insert occur on the SAME connection and inside
        # ONE transaction. If the insert fails, the deletes roll back too.
        with engine.begin() as connection:
            key_df = df.loc[:, list(SQL_KEY_COLUMNS)]
            deleted_existing = _delete_existing_document_keys(connection, key_df)

            if deleted_existing:
                logger.info(
                    f"DB SYNC: replacing {deleted_existing} existing row(s) "
                    f"with matching (contract_id, document_id) keys."
                )

            df.to_sql(
                SQL_TABLE,
                con=connection,
                schema="dbo",
                index=False,
                if_exists="append",
                chunksize=500,
            )

        # Verification query — proves the transaction committed and the rows
        # are visible in dbo.contract_documents right now, rather than
        # trusting to_sql's silence as a success signal.
        try:
            with engine.connect() as connection:
                total = connection.execute(
                    _text(f"SELECT COUNT(*) FROM dbo.{SQL_TABLE}")
                ).scalar()

            logger.info(
                f"===== DB SYNC: transaction committed successfully. "
                f"Loaded/replaced {len(df)} row(s) in dbo.{SQL_TABLE}. "
                f"Table now has {total} row(s) total. ====="
            )
        except Exception as e:
            logger.warning(
                f"DB SYNC: the transactional insert of {len(df)} row(s) "
                f"completed without error, but the post-insert verification "
                f"COUNT(*) failed: {e}"
            )

    return _flush


def run_pipeline(contract_ids: list, mode: str, state: dict, lock: threading.Lock,
                  cancel_event: threading.Event, log_file_path: str,
                  force_redownload: bool = False, scope_line_item_backlog: bool = False,
                  ariba_user: str | None = None):
    # Keep the on-disk heartbeat alive even while the worker is inside a
    # long HTTP request or a rate-limit sleep.  Without this, the UI could
    # decide that a healthy multi-hour run had stopped simply because no
    # progress callback arrived for >12 seconds.
    heartbeat_stop = threading.Event()
    heartbeat_thread = None

    try:
        with lock:
            state["running"] = True
            state["finished"] = False
            state["cancelled"] = False
            state["error"] = None
            state["started_at"] = time.time()
            state["log_file_path"] = log_file_path

        logger = StreamlitLogger(state["raw_log"], log_file_path=log_file_path)
        progress_cb = make_progress_callback(state, lock, mode)

        def _heartbeat_loop():
            while not heartbeat_stop.wait(5.0):
                with lock:
                    if not state.get("running"):
                        break
                write_live_snapshot(state, lock, mode)

        heartbeat_thread = threading.Thread(
            target=_heartbeat_loop,
            name=f"streamlit-heartbeat-{mode.lower()}",
            daemon=True,
        )
        heartbeat_thread.start()
        write_live_snapshot(state, lock, mode)

        db_ok = check_db_connection(logger)
        db_cb = make_db_flush_callback(logger, db_ok)

        # Clear any stale cancel flag left over from a previous run before
        # this one starts, then check EITHER the in-memory Event (works for
        # the session that started the run) OR the on-disk flag (works even
        # from a brand-new session that reconnected after a tab reload and
        # has no reference to the original cancel_event).
        cancel_flag_path = _cancel_flag_path(mode)
        try:
            cancel_flag_path.unlink(missing_ok=True)
        except Exception:
            pass

        def _cancel_check():
            return cancel_event.is_set() or cancel_flag_path.exists()

        cd = ContractDocuments(
            mode, False, logger,
            progress_callback=progress_cb,
            db_flush_callback=db_cb,
            db_flush_every=DB_FLUSH_EVERY,
            cancel_check=_cancel_check,
            ariba_user=ariba_user,
        )
        cd.fetch_documents(contract_ids, force_redownload=force_redownload,
                            scope_line_item_backlog=scope_line_item_backlog)

    except Exception as e:
        error_text = f"{type(e).__name__}: {e}"
        try:
            logger.error(f"Pipeline terminated unexpectedly: {error_text}")
            logger.error(traceback.format_exc())
        except Exception:
            pass
        with lock:
            state["error"] = error_text
    finally:
        heartbeat_stop.set()
        if heartbeat_thread is not None and heartbeat_thread.is_alive():
            heartbeat_thread.join(timeout=2.0)
        with lock:
            state["running"] = False
            state["finished"] = True
            state["finished_at"] = time.time()
        write_live_snapshot(state, lock, mode)


# ----------------------------------------------------------------------
# Streamlit UI
# ----------------------------------------------------------------------
DATA_FOLDER = Path("./contract_workspace/data")

# Statuses that count as a contract genuinely being "done" for this progress
# count — mirrors ContractDocuments.get_completed_contract_ids()'s own
# skip_statuses exactly, so this number always agrees with what a resumed
# run would actually skip.
_DONE_STATUSES = {"Success", "PartialError", "NoDocuments", "PermanentError"}


def read_historical_totals(mode: str) -> dict:
    """
    Reads whatever's already on disk from prior runs — the contract-level
    checkpoint CSV and the accumulated metadata Excel — so the page can show
    real all-time totals the moment it loads, independent of whether a run
    is currently active. Safe if the files don't exist yet (fresh install).
    """
    totals = {
        "contracts_done": 0,
        "contracts_success": 0,
        "contracts_partial": 0,
        "contracts_permanent_error": 0,
        "documents_downloaded": 0,
        "documents_errored": 0,
        "li_success": 0,
        "li_error": 0,
    }

    progress_csv = DATA_FOLDER / f"contract_progress_{mode.lower()}.csv"
    if progress_csv.exists():
        try:
            df = pd.read_csv(progress_csv)
            # DEDUP: contract_documents.py's _append_progress() is append-only
            # (fast, safe under concurrent writes — never rewrites the whole
            # file). That means if a contract_id is ever reprocessed (e.g.
            # you deliberately re-ran a specific contract ID to refresh it),
            # it gets a SECOND row, not an updated one. We dedupe here on
            # read, keeping the LAST row per contract_id (its most recent
            # status), so totals reflect current reality rather than
            # double-counting a contract that was legitimately processed
            # twice.
            df = df.drop_duplicates(subset="contract_id", keep="last")
            done_mask = df["status"].isin(_DONE_STATUSES)
            totals["contracts_done"] = int(done_mask.sum())
            totals["contracts_success"] = int((df["status"] == "Success").sum())
            totals["contracts_partial"] = int((df["status"] == "PartialError").sum())
            totals["contracts_permanent_error"] = int((df["status"] == "PermanentError").sum())
            if "success_count" in df.columns:
                totals["documents_downloaded"] = int(df["success_count"].fillna(0).sum())
            if "error_count" in df.columns:
                totals["documents_errored"] = int(df["error_count"].fillna(0).sum())
        except Exception:
            pass  # corrupt/partially-written CSV shouldn't crash the page

    li_progress_csv = DATA_FOLDER / f"line_item_progress_{mode.lower()}.csv"
    if li_progress_csv.exists():
        try:
            df = pd.read_csv(li_progress_csv)
            # Same dedup logic, keyed on document_id instead of contract_id.
            df = df.drop_duplicates(subset="document_id", keep="last")
            totals["li_success"] = int((df["status"] == "Success").sum())
            totals["li_error"] = int(df["status"].isin({"PermanentError", "TransientError"}).sum())
        except Exception:
            pass

    return totals


st.set_page_config(page_title="Ariba Contract Documents Downloader", layout="wide")
st.title("📄 Ariba Contract Documents Downloader")

if "run_state" not in st.session_state:
    st.session_state.run_state = new_run_state()
if "run_lock" not in st.session_state:
    st.session_state.run_lock = threading.Lock()
if "run_thread" not in st.session_state:
    st.session_state.run_thread = None
if "cancel_event" not in st.session_state:
    st.session_state.cancel_event = threading.Event()

state = st.session_state.run_state
lock = st.session_state.run_lock

# --- Reconnect to a background run this session doesn't know about -------
# If a fresh browser tab/session loads while a run is genuinely still
# active (fresh heartbeat on disk), don't show a blank "nothing running"
# page just because THIS session's thread reference is gone — the
# download itself is unaffected by a browser-tab reload (the worker is
# server-side, not tied to the browser tab). Rehydrate this session's state from the
# snapshot so the counters show real numbers immediately, and keep polling.
if "reconnected_run" not in st.session_state:
    st.session_state.reconnected_run = False

_mode_for_reconnect = st.session_state.get("_last_mode", "PROD")
_live_snap = read_live_snapshot(_mode_for_reconnect)
_this_session_owns_thread = st.session_state.run_thread is not None

if _live_snap and not _this_session_owns_thread:
    # Either the first reconnect (state never ran here) or a rerun of an
    # already-reconnected session — in both cases, resync from disk every
    # time so the counters keep moving. Once the snapshot goes stale/absent
    # or reports finished, this stops and the session shows its own
    # (accurate) idle state instead.
    if _live_snap.get("running"):
        if not st.session_state.reconnected_run:
            st.session_state.reconnected_run = True
        st.info("🔄 Reconnected to a download that's still running in the background "
                "(this browser tab reloaded, but the download itself never stopped).")
        with lock:
            for k, v in _live_snap.items():
                if k in state and k != "heartbeat":
                    state[k] = v
            state["running"] = True
    elif st.session_state.reconnected_run:
        # The run this session was following just finished.
        with lock:
            for k, v in _live_snap.items():
                if k in state and k != "heartbeat":
                    state[k] = v
        st.session_state.reconnected_run = False

# --- Configuration -----------------------------------------------------
with st.sidebar:
    st.header("Configuration")
    mode = st.selectbox("Environment", ["PROD", "TEST"], index=0)
    st.session_state["_last_mode"] = mode

    ariba_user = st.text_input(
        "Ariba user (document visibility scope)",
        value="914222",
        help="Different Ariba users can see different contract sets — confirmed user 914222 sees "
             "~10.3K contracts, user 554842 sees ~26K. A persistent 401 on a specific contract "
             "often means it isn't visible to whichever user is set here, not a real error. "
             "Switch this if you're chasing contracts that keep failing with a permission-looking 401.",
    )

    download_mode = st.radio(
        "What to download",
        ["All contracts", "Specific contract IDs"],
    )

    specific_ids_raw = ""
    force_redownload = False
    if download_mode == "Specific contract IDs":
        specific_ids_raw = st.text_area(
            "Contract IDs (comma or newline separated)",
            placeholder="CW2312277, CRW2228066, CW2221210",
            height=120,
        )
        force_redownload = st.checkbox(
            "Re-download even if already downloaded before",
            value=False,
            help="By default, a contract already marked complete from a prior run is skipped. "
                 "Check this if the contract changed in Ariba and you want fresh copies of its "
                 "documents (including line items) regardless of prior completion status.",
        )
        st.caption("Line-item backlog from unrelated past runs won't be pulled into this run — "
                   "only line items belonging to the contract IDs above.")

    st.divider()
    is_running = state["running"]
    start_disabled = is_running
    if download_mode == "Specific contract IDs" and not specific_ids_raw.strip():
        start_disabled = True

    col_start, col_stop = st.columns(2)
    start_clicked = col_start.button("▶ Start", disabled=start_disabled, type="primary", use_container_width=True)
    stop_clicked = col_stop.button("⏹ Stop", disabled=not is_running, use_container_width=True)

    if is_running:
        st.info("Download running...")
    elif state["cancelled"]:
        st.warning("Stopped by user. Already-completed contracts are checkpointed — "
                    "starting again will resume, not restart from zero.")
    elif state["finished"] and state["error"]:
        st.error(f"Run ended with an error: {state['error']}")
    elif state["finished"]:
        st.success("Last run completed.")

    if state["log_file_path"] and os.path.exists(state["log_file_path"]):
        with open(state["log_file_path"], "rb") as f:
            st.download_button("⬇ Download log file", f.read(),
                                file_name=os.path.basename(state["log_file_path"]),
                                mime="text/plain", use_container_width=True)
        st.caption(f"Log file: `{state['log_file_path']}`")

if stop_clicked:
    st.session_state.cancel_event.set()
    try:
        _cancel_flag_path(mode).parent.mkdir(parents=True, exist_ok=True)
        _cancel_flag_path(mode).touch()
    except Exception:
        pass
    with lock:
        state["raw_log"].append(f"[{datetime.now().strftime('%H:%M:%S')}] [UI] "
                                 f"Stop requested by user — will halt after the current contract finishes.")
    st.rerun()

if start_clicked:
    if download_mode == "Specific contract IDs":
        contract_ids_arg = [c.strip().upper() for c in specific_ids_raw.replace("\n", ",").split(",") if c.strip()]
        if not contract_ids_arg:
            st.error("No contract IDs to process.")
            st.stop()
    else:
        if not HAS_CONTRACT_WORKSPACE:
            st.error("ContractWorkspace module not found — cannot fetch the full contract list. "
                      "Make sure this file sits at the project root next to main.py.")
            st.stop()
        contract_ids_arg = None  # signal "fetch full list inside the thread"

    st.session_state.run_state = new_run_state()
    state = st.session_state.run_state
    st.session_state.cancel_event = threading.Event()
    run_label = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    log_file_path = str(LOG_DIR / f"run_{run_label}.log")

    with lock:
        state["running"] = True  # so the poll loop kicks in on the very next render


    def run_pipeline_with_fetch(contract_ids_or_none, mode, state, lock,
                                cancel_event, log_file_path, **kwargs):
        if contract_ids_or_none is None:
            try:
                logger_tmp = StreamlitLogger(state["raw_log"], log_file_path=log_file_path)
                with lock:
                    state["raw_log"].append(f"[{datetime.now().strftime('%H:%M:%S')}] [UI] "
                                            f"Fetching full contract list...")
                cw = ContractWorkspace(mode, False, logger_tmp, ariba_user=kwargs.get("ariba_user") or "554842")
                contract_workspaces = cw.fetch_contract_workspaces(
                    path="/contractWorkspaces", additional_params={"$top": "500"}
                )
                contract_ids = sorted({str(c.get("contractId")).strip()
                                       for c in (contract_workspaces or []) if c.get("contractId")})
                if not contract_ids:
                    with lock:
                        state["error"] = "No contract IDs returned from ContractWorkspace fetch."
                        state["running"] = False
                        state["finished"] = True
                    return
            except Exception as e:
                with lock:
                    state["error"] = f"Failed fetching contract list: {e}"
                    state["running"] = False
                    state["finished"] = True
                return
        else:
            contract_ids = contract_ids_or_none

        run_pipeline(contract_ids, mode, state, lock,
                     cancel_event, log_file_path, **kwargs)

    thread = threading.Thread(
        target=run_pipeline_with_fetch,
        args=(contract_ids_arg, mode, state, lock, st.session_state.cancel_event, log_file_path),
        kwargs={
            "force_redownload": force_redownload if download_mode == "Specific contract IDs" else False,
            "scope_line_item_backlog": download_mode == "Specific contract IDs",
            "ariba_user": ariba_user.strip() or None,
        },
        # Deliberately non-daemon: a normal Streamlit/session disconnect must
        # not make the worker eligible for automatic termination. The worker
        # still ends normally when the pipeline completes. An OS logoff,
        # server restart, or process termination will of course stop it.
        daemon=False,
    )
    st.session_state.run_thread = thread
    thread.start()
    st.rerun()

# --- All-time totals (read from disk, independent of live run state) -----
# These reflect everything ever downloaded for this mode/environment across
# every past run — not just the current session — since they're read
# straight from the same checkpoint CSV / line-item progress CSV that
# ContractDocuments itself writes and resumes from.
hist = read_historical_totals(mode)
hist_total_docs = hist["documents_downloaded"] + hist["li_success"]

st.subheader("📊 All-Time Totals (from disk)")
h1, h2, h3, h4 = st.columns(4)
h1.metric("Contracts completed", hist["contracts_done"])
h2.metric("Documents downloaded", hist_total_docs,
           help="Standard documents + line-item documents combined.")
# h3.metric("Document errors", hist["documents_errored"] + hist["li_error"])
# h4.metric("Contracts w/ permanent errors", hist["contracts_permanent_error"])
st.caption(f"Source: contract_progress_{mode.lower()}.csv and line_item_progress_{mode.lower()}.csv "
           f"in {DATA_FOLDER}/")
st.divider()

# --- Top-line counters (this session's live run, if any) -----------------
with lock:
    snapshot = {k: (list(v) if isinstance(v, deque) else v) for k, v in state.items()}

st.subheader("▶️ This Session")
c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Contracts", f"{snapshot['contract_done']}/{snapshot['contract_total'] or '?'}")
c2.metric("Documents downloaded", snapshot["total_docs_processed"] - snapshot["total_docs_errored"])
# c3.metric("Document errors", snapshot["total_docs_errored"])
c4.metric("Line items done", snapshot["li_success"] + snapshot["li_error"])
c5.metric("Line items queued", snapshot["li_queued"])

# Rolling last-60-minutes throughput — the number to watch against a
# target rate (e.g. "can we sustain 160 docs/hour").
now = time.time()
docs_last_hour = sum(count for ts, count in snapshot["doc_completion_log"] if ts >= now - 3600)
st.metric("Documents downloaded (trailing 60 min)", docs_last_hour,
          delta=f"{docs_last_hour - 160:+d} vs. 160/hr target",
          delta_color="normal" if docs_last_hour >= 160 else "inverse",
          help="Standard + line-item documents completed in the last 60 minutes. "
               "Rolling window, updates live.")

if snapshot["started_at"]:
    elapsed = (snapshot["finished_at"] or time.time()) - snapshot["started_at"]
    st.caption(f"Elapsed: {elapsed/60:.1f} min"
               + (f" · Pacing — doc: {snapshot['pacing_doc']:.1f}s, line-item: {snapshot['pacing_line_item']:.1f}s"
                  if snapshot["pacing_doc"] else "")
               + (" · **RUNNING**" if snapshot["running"] else " · Finished" if snapshot["finished"] else ""))

if snapshot["error"]:
    st.error(f"Run stopped: {snapshot['error']}")

st.divider()

with st.expander("Raw log"):
    st.text("\n".join(snapshot["raw_log"][-100:]))

# --- Poll loop: rerun periodically while a download is active ------------
# Works the same whether this session owns the background thread or it's
# a reconnected session — either way "running" reflects reality (the
# reconnect block above re-checks the on-disk heartbeat every rerun, so a
# reconnected session will correctly flip to "finished" once the real
# owning session's thread actually completes and stops writing the file).
if snapshot["running"]:
    time.sleep(2)
    st.rerun()

