"""Independent long-running worker for the Ariba Contract Documents extraction.

Run manually:
    python contract_worker.py --mode PROD --all-contracts --ariba-user 914222

This process is intentionally independent of Streamlit. It can be started by
Windows Task Scheduler and will resume from ContractDocuments' existing
checkpoint files after a reboot/restart.
"""

import argparse
import json
import os
import sys
import threading
import time
import traceback
from pathlib import Path
from collections import deque
from datetime import datetime

import pandas as pd
from dotenv import load_dotenv

from contract_workspace.contract_documents.contract_documents import ContractDocuments

try:
    from contract_workspace.contract_workspace import ContractWorkspace
    HAS_CONTRACT_WORKSPACE = True
except Exception:
    HAS_CONTRACT_WORKSPACE = False

load_dotenv(dotenv_path="./.env.database")

LOG_DIR = Path("./streamlit_run_logs")
LOG_DIR.mkdir(parents=True, exist_ok=True)
DATA_FOLDER = Path("./contract_workspace/data")
DATA_FOLDER.mkdir(parents=True, exist_ok=True)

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

    def _maybe_write_snapshot(force: bool = False):
        """
        Persist the live worker state.

        Normal events are written at most every 0.5 seconds.
        Important lifecycle events are written immediately.
        """
        now = time.time()

        if force or (now - _last_write["t"] >= 0.5):
            _last_write["t"] = now
            write_live_snapshot(state, lock, mode)

    def _cb(event_type: str, payload: dict):

        with lock:

            # ----------------------------------------------------------
            # RUN STARTED
            # ----------------------------------------------------------
            if event_type == "run_started":

                state["contract_total"] = payload["total_contracts"]

                # Reset run counters explicitly.
                state["contract_done"] = 0
                state["contract_success"] = 0
                state["contract_partial"] = 0
                state["contract_permanent_error"] = 0
                state["contract_transient_error"] = 0

                state["li_queued"] = 0
                state["li_success"] = 0
                state["li_error"] = 0

                state["total_docs_processed"] = 0
                state["total_docs_errored"] = 0

                state["doc_completion_log"].clear()

                _force_snapshot = True

            # ----------------------------------------------------------
            # CONTRACT COMPLETED
            # ----------------------------------------------------------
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

                # ------------------------------------------------------
                # IMPORTANT FIX
                #
                # Every completed contract already tells us how many
                # documents succeeded and failed.
                #
                # Previously these values were only copied during
                # progress_tick, which happens every N contracts.
                #
                # This now keeps the UI counters live.
                # ------------------------------------------------------

                success_docs = int(payload.get("success_count", 0) or 0)
                error_docs = int(payload.get("error_count", 0) or 0)

                state["total_docs_processed"] += (
                    success_docs + error_docs
                )

                state["total_docs_errored"] += error_docs

                # Keep the rolling throughput log.
                if success_docs:
                    state["doc_completion_log"].append(
                        (time.time(), success_docs)
                    )
                    _prune_doc_log(
                        state["doc_completion_log"]
                    )

                _force_snapshot = True

            # ----------------------------------------------------------
            # PERIODIC PROGRESS
            # ----------------------------------------------------------
            elif event_type == "progress_tick":

                # These are cumulative values calculated by the extraction
                # engine. Keep them in sync with the event-based counters.
                state["total_docs_processed"] = int(
                    payload.get("total_docs_processed", 0) or 0
                )

                state["total_docs_errored"] = int(
                    payload.get("total_docs_errored", 0) or 0
                )

                state["pacing_doc"] = payload.get("pacing_doc")
                state["pacing_line_item"] = payload.get(
                    "pacing_line_item"
                )

                # Do NOT overwrite li_queued here.
                # line_item_queued / line_item_done provide the
                # real-time queue size.

                state["li_success"] = int(
                    payload.get("li_success", 0) or 0
                )

                state["li_error"] = int(
                    payload.get("li_error", 0) or 0
                )

                _force_snapshot = False

            # ----------------------------------------------------------
            # LINE ITEM QUEUED
            # ----------------------------------------------------------
            elif event_type == "line_item_queued":

                state["li_queued"] = int(
                    payload.get("queue_size", 0) or 0
                )

                _force_snapshot = False

            # ----------------------------------------------------------
            # LINE ITEM COMPLETED
            # ----------------------------------------------------------
            elif event_type == "line_item_done":

                if payload.get("status") == "Success":

                    state["li_success"] += 1

                    state["doc_completion_log"].append(
                        (time.time(), 1)
                    )

                    _prune_doc_log(
                        state["doc_completion_log"]
                    )

                else:

                    state["li_error"] += 1

                # Queue size after the job was removed from the queue.
                if "queue_size" in payload:

                    state["li_queued"] = int(
                        payload.get("queue_size", 0) or 0
                    )

                _force_snapshot = False

            # ----------------------------------------------------------
            # CIRCUIT BREAKER
            # ----------------------------------------------------------
            elif event_type == "circuit_breaker_tripped":

                state["error"] = (
                    f"Circuit breaker tripped after "
                    f"{payload['consecutive_failures']} "
                    f"consecutive failures."
                )

                _force_snapshot = True

            # ----------------------------------------------------------
            # RUN CANCELLED
            # ----------------------------------------------------------
            elif event_type == "run_cancelled":

                state["cancelled"] = True

                _force_snapshot = True

            # ----------------------------------------------------------
            # RUN FINISHED
            # ----------------------------------------------------------
            elif event_type == "run_finished":

                state["total_docs_processed"] = int(
                    payload.get("total_docs_processed", 0) or 0
                )

                state["total_docs_errored"] = int(
                    payload.get("total_docs_errored", 0) or 0
                )

                state["li_success"] = int(
                    payload.get("li_success", 0) or 0
                )

                state["li_error"] = int(
                    payload.get("li_error", 0) or 0
                )

                _force_snapshot = True

            else:
                _force_snapshot = False

        # Write outside the state lock.
        _maybe_write_snapshot(force=_force_snapshot)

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





def write_live_snapshot(state: dict, lock: threading.Lock, mode: str):
    """Persist worker state so Streamlit/other sessions can monitor it."""
    try:
        with lock:
            raw = list(state.get("raw_log", []))
            snapshot = {
                "running": bool(state.get("running")),
                "finished": bool(state.get("finished")),
                "cancelled": bool(state.get("cancelled")),
                "cancel_requested": bool(state.get("cancel_requested")),
                "error": state.get("error"),
                "started_at": state.get("started_at"),
                "finished_at": state.get("finished_at"),
                "log_file_path": state.get("log_file_path"),
                "contract_total": state.get("contract_total", 0),
                "contract_done": state.get("contract_done", 0),
                "contract_success": state.get("contract_success", 0),
                "contract_partial": state.get("contract_partial", 0),
                "contract_permanent_error": state.get("contract_permanent_error", 0),
                "contract_transient_error": state.get("contract_transient_error", 0),
                "li_queued": state.get("li_queued", 0),
                "li_success": state.get("li_success", 0),
                "li_error": state.get("li_error", 0),
                "total_docs_processed": state.get("total_docs_processed", 0),
                "total_docs_errored": state.get("total_docs_errored", 0),
                "pacing_doc": state.get("pacing_doc"),
                "pacing_line_item": state.get("pacing_line_item"),
                "heartbeat": time.time(),
                "worker_pid": os.getpid(),
                "mode": mode,
                "raw_log": raw[-100:],
            }
        path = _live_state_path(mode)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(snapshot, default=str), encoding="utf-8")
        tmp.replace(path)
    except Exception:
        pass


def read_live_snapshot(mode: str, max_age_seconds: float = 180.0):
    path = _live_state_path(mode)
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if time.time() - float(data.get("heartbeat", 0)) > max_age_seconds:
            return None
        return data
    except Exception:
        return None


def _fetch_contract_ids(mode: str, ariba_user: str, logger):
    if not HAS_CONTRACT_WORKSPACE:
        raise RuntimeError("ContractWorkspace module not found.")
    logger.info("Fetching full contract list from ContractWorkspace...")
    cw = ContractWorkspace(mode, False, logger, ariba_user=ariba_user or "554842")
    workspaces = cw.fetch_contract_workspaces(
        path="/contractWorkspaces",
        additional_params={"$top": "500"},
    )
    ids = sorted({
        str(c.get("contractId")).strip()
        for c in (workspaces or [])
        if c.get("contractId")
    })
    if not ids:
        raise RuntimeError("No contract IDs returned from ContractWorkspace fetch.")
    logger.info(f"Fetched {len(ids):,} contract IDs.")
    return ids


def _pid_file(mode: str) -> Path:
    return DATA_FOLDER / f"contract_worker_{mode.lower()}.pid"


def _write_pid(mode: str):
    DATA_FOLDER.mkdir(parents=True, exist_ok=True)
    _pid_file(mode).write_text(str(os.getpid()), encoding="utf-8")


def _remove_pid(mode: str):
    try:
        p = _pid_file(mode)
        if p.exists() and p.read_text(encoding="utf-8").strip() == str(os.getpid()):
            p.unlink()
    except Exception:
        pass


def _is_worker_already_running(mode: str) -> bool:
    snap = read_live_snapshot(mode, max_age_seconds=180.0)
    return bool(snap and snap.get("running"))


def main():
    parser = argparse.ArgumentParser(description="Independent Ariba Contract Documents worker")
    parser.add_argument("--mode", choices=["PROD", "TEST"], default="PROD")
    parser.add_argument("--all-contracts", action="store_true")
    parser.add_argument("--contract-ids", default="")
    parser.add_argument("--ariba-user", default="914222")
    parser.add_argument("--force-redownload", action="store_true")
    parser.add_argument("--scope-line-item-backlog", action="store_true")
    args = parser.parse_args()

    mode = args.mode.upper()

    if _is_worker_already_running(mode):
        print(f"A worker for {mode} is already running. Exiting.")
        return 2

    if args.contract_ids.strip():
        contract_ids = [
            c.strip().upper()
            for c in args.contract_ids.replace("\n", ",").split(",")
            if c.strip()
        ]
    elif args.all_contracts or not args.contract_ids.strip():
        contract_ids = None
    else:
        contract_ids = []

    state = new_run_state()
    lock = threading.Lock()
    cancel_event = threading.Event()

    run_label = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    log_file_path = str(LOG_DIR / f"worker_{mode.lower()}_{run_label}.log")

    with lock:
        state["running"] = True
        state["finished"] = False
        state["cancelled"] = False
        state["error"] = None
        state["started_at"] = time.time()
        state["log_file_path"] = log_file_path

    logger = StreamlitLogger(state["raw_log"], log_file_path=log_file_path)
    _write_pid(mode)

    try:
        # The full ContractWorkspace list can itself take time. Keep a
        # persistent heartbeat during that phase too, so the UI never mistakes
        # a slow API call for a dead worker.
        prefetch_stop = threading.Event()

        def _prefetch_heartbeat():
            while not prefetch_stop.wait(5.0):
                write_live_snapshot(state, lock, mode)

        prefetch_thread = threading.Thread(
            target=_prefetch_heartbeat,
            name=f"worker-prefetch-heartbeat-{mode.lower()}",
            daemon=True,
        )
        prefetch_thread.start()
        write_live_snapshot(state, lock, mode)

        try:
            if contract_ids is None:
                contract_ids = _fetch_contract_ids(
                    mode,
                    args.ariba_user.strip() or "554842",
                    logger,
                )
        finally:
            prefetch_stop.set()
            prefetch_thread.join(timeout=2.0)

        logger.info(
            f"Worker started. mode={mode}, contracts_requested={len(contract_ids):,}, "
            f"pid={os.getpid()}"
        )

        # Keep the heartbeat alive before and during contract-list/download work.
        write_live_snapshot(state, lock, mode)

        run_pipeline(
            contract_ids,
            mode,
            state,
            lock,
            cancel_event,
            log_file_path,
            force_redownload=args.force_redownload,
            scope_line_item_backlog=args.scope_line_item_backlog,
            ariba_user=args.ariba_user.strip() or None,
        )

        return 0 if not state.get("error") else 1

    except KeyboardInterrupt:
        logger.warning("Worker interrupted from console.")
        cancel_event.set()
        try:
            _cancel_flag_path(mode).touch()
        except Exception:
            pass
        with lock:
            state["cancelled"] = True
            state["cancel_requested"] = True
            state["running"] = False
            state["finished"] = True
            state["finished_at"] = time.time()
        write_live_snapshot(state, lock, mode)
        return 130

    except Exception as e:
        logger.error(f"Worker terminated unexpectedly: {type(e).__name__}: {e}")
        logger.error(traceback.format_exc())
        with lock:
            state["error"] = f"{type(e).__name__}: {e}"
            state["running"] = False
            state["finished"] = True
            state["finished_at"] = time.time()
        write_live_snapshot(state, lock, mode)
        return 1

    finally:
        _remove_pid(mode)


if __name__ == "__main__":
    raise SystemExit(main())
