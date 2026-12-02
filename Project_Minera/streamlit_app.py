"""
Streamlit control/monitoring UI for the independent Ariba Contract Documents worker.

The actual extraction is performed by contract_worker.py, not by a Streamlit
background thread. This means the extraction can continue after the browser,
Streamlit session, or RDP session is disconnected.

Manual UI launch:
    python -m streamlit run streamlit_app.py

Independent worker:
    python contract_worker.py --mode PROD --all-contracts --ariba-user 914222

For the one-time client extraction, Windows Task Scheduler should normally
launch contract_worker.py at system startup and restart it if it exits.
"""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pandas as pd
import streamlit as st


DATA_FOLDER = Path("./contract_workspace/data")
LOG_DIR = Path("./streamlit_run_logs")
DATA_FOLDER.mkdir(parents=True, exist_ok=True)
LOG_DIR.mkdir(parents=True, exist_ok=True)

# Partial/permanent failures are not considered complete for resume purposes.
DONE_STATUSES = {"Success", "NoDocuments"}
WORKER_SCRIPT = Path(__file__).resolve().with_name("contract_worker.py")


def live_state_path(mode: str) -> Path:
    return DATA_FOLDER / f"live_state_{mode.lower()}.json"


def cancel_flag_path(mode: str) -> Path:
    return DATA_FOLDER / f"cancel_{mode.lower()}.flag"


def pid_file_path(mode: str) -> Path:
    return DATA_FOLDER / f"contract_worker_{mode.lower()}.pid"


def read_worker_snapshot(mode: str, max_age_seconds: float = 180.0):
    """Read the worker's persistent heartbeat/state."""
    path = live_state_path(mode)
    if not path.exists():
        return None

    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        heartbeat = float(data.get("heartbeat", 0))
        age = time.time() - heartbeat

        data["_heartbeat_age"] = max(0.0, age)
        data["_heartbeat_fresh"] = age <= max_age_seconds
        return data
    except Exception:
        return None


def worker_is_running(mode: str) -> bool:
    snap = read_worker_snapshot(mode, max_age_seconds=180.0)
    return bool(snap and snap.get("running") and snap.get("_heartbeat_fresh"))


def request_worker_stop(mode: str):
    """Persistent stop request. The worker checks this during extraction."""
    path = cancel_flag_path(mode)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()


def clear_cancel_flag(mode: str):
    try:
        cancel_flag_path(mode).unlink(missing_ok=True)
    except Exception:
        pass


def start_worker(
    mode: str,
    ariba_user: str,
    all_contracts: bool,
    contract_ids: str = "",
    force_redownload: bool = False,
    scope_line_item_backlog: bool = False,
):
    if not WORKER_SCRIPT.exists():
        raise FileNotFoundError(f"Worker script not found: {WORKER_SCRIPT}")

    if worker_is_running(mode):
        raise RuntimeError(f"A {mode} worker is already running.")

    clear_cancel_flag(mode)

    cmd = [
        sys.executable,
        str(WORKER_SCRIPT),
        "--mode",
        mode,
        "--ariba-user",
        ariba_user.strip() or "914222",
    ]

    if all_contracts:
        cmd.append("--all-contracts")
    elif contract_ids.strip():
        cmd.extend(["--contract-ids", contract_ids])
    else:
        raise ValueError("No contracts were supplied.")

    if force_redownload:
        cmd.append("--force-redownload")

    if scope_line_item_backlog:
        cmd.append("--scope-line-item-backlog")

    # On Windows, detach the worker from the Streamlit process so closing
    # the browser, stopping Streamlit, or disconnecting RDP does not terminate
    # the extraction process.
    if os.name == "nt":
        creationflags = (
            getattr(subprocess, "DETACHED_PROCESS", 0x00000008)
            | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200)
            | getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
        )

        return subprocess.Popen(
            cmd,
            cwd=str(WORKER_SCRIPT.parent),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            close_fds=True,
            creationflags=creationflags,
        )

    return subprocess.Popen(
        cmd,
        cwd=str(WORKER_SCRIPT.parent),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
        close_fds=True,
    )


def read_historical_totals(mode: str) -> dict:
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

            if "contract_id" in df.columns:
                df = df.drop_duplicates(subset="contract_id", keep="last")

            if "status" in df.columns:
                done_mask = df["status"].isin(DONE_STATUSES)
                totals["contracts_done"] = int(done_mask.sum())
                totals["contracts_success"] = int((df["status"] == "Success").sum())
                totals["contracts_partial"] = int((df["status"] == "PartialError").sum())
                totals["contracts_permanent_error"] = int(
                    (df["status"] == "PermanentError").sum()
                )

            if "success_count" in df.columns:
                totals["documents_downloaded"] = int(
                    df["success_count"].fillna(0).sum()
                )

            if "error_count" in df.columns:
                totals["documents_errored"] = int(
                    df["error_count"].fillna(0).sum()
                )
        except Exception:
            pass

    li_progress_csv = DATA_FOLDER / f"line_item_progress_{mode.lower()}.csv"
    if li_progress_csv.exists():
        try:
            df = pd.read_csv(li_progress_csv)

            if "document_id" in df.columns:
                df = df.drop_duplicates(subset="document_id", keep="last")

            if "status" in df.columns:
                totals["li_success"] = int((df["status"] == "Success").sum())
                totals["li_error"] = int(
                    df["status"].isin({"PermanentError", "TransientError"}).sum()
                )
        except Exception:
            pass

    return totals


def read_log_tail(log_file_path: str | None, lines: int = 100) -> str:
    if not log_file_path:
        return ""

    path = Path(log_file_path)
    if not path.exists():
        return ""

    try:
        content = path.read_text(encoding="utf-8", errors="replace")
        return "\n".join(content.splitlines()[-lines:])
    except Exception:
        return ""


st.set_page_config(
    page_title="Ariba Contract Documents Downloader",
    layout="wide",
)

st.title("Ariba Contract Documents Downloader")
st.caption(
    "The extraction runs as an independent Python worker. "
    "This page is only the control and monitoring interface."
)

# ----------------------------------------------------------------------
# Sidebar
# ----------------------------------------------------------------------
with st.sidebar:
    st.header("Configuration")

    mode = st.selectbox(
        "Environment",
        ["PROD", "TEST"],
        index=0,
    )

    ariba_user = st.text_input(
        "Ariba user (document visibility scope)",
        value="914222",
        help=(
            "Different Ariba users can see different contract sets. "
            "Use the same user that was validated for this extraction."
        ),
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
        )

        st.caption(
            "Only line items belonging to the supplied contract IDs are "
            "included in this run."
        )

    st.divider()

    snapshot = read_worker_snapshot(mode)
    is_running = bool(
        snapshot
        and snapshot.get("running")
        and snapshot.get("_heartbeat_fresh")
    )

    start_disabled = is_running

    if download_mode == "Specific contract IDs" and not specific_ids_raw.strip():
        start_disabled = True

    col_start, col_stop = st.columns(2)

    start_clicked = col_start.button(
        "Start",
        disabled=start_disabled,
        type="primary",
        use_container_width=True,
    )

    stop_clicked = col_stop.button(
        "Stop",
        disabled=not is_running,
        use_container_width=True,
    )

    stop_requested = is_running and cancel_flag_path(mode).exists()
    if stop_requested:
        st.warning(
            "Stop requested. The worker will finish the current safe operation, "
            "then stop. No new contract will be started, and the checkpoint remains on disk."
        )
    elif is_running:
        st.info("Worker is running independently of this browser session.")
    elif snapshot and snapshot.get("finished") and snapshot.get("cancelled"):
        st.warning(
            "Last worker run was stopped. Existing checkpoints are preserved; "
            "starting again resumes from the checkpoint."
        )
    elif snapshot and snapshot.get("finished") and snapshot.get("error"):
        st.error(f"Last worker run ended with an error: {snapshot['error']}")
    elif snapshot and snapshot.get("finished"):
        st.success("Last worker run completed.")

# ----------------------------------------------------------------------
# Start / Stop
# ----------------------------------------------------------------------
if stop_clicked:
    request_worker_stop(mode)
    st.warning(
        "Stop requested. The worker will finish the current safe operation "
        "and then stop. The checkpoint remains on disk."
    )
    time.sleep(0.5)
    st.rerun()

if start_clicked:
    try:
        if download_mode == "Specific contract IDs":
            contract_ids = [
                c.strip().upper()
                for c in specific_ids_raw.replace("\n", ",").split(",")
                if c.strip()
            ]

            if not contract_ids:
                st.error("No contract IDs were supplied.")
                st.stop()

            proc = start_worker(
                mode=mode,
                ariba_user=ariba_user,
                all_contracts=False,
                contract_ids=",".join(contract_ids),
                force_redownload=force_redownload,
                scope_line_item_backlog=True,
            )
        else:
            proc = start_worker(
                mode=mode,
                ariba_user=ariba_user,
                all_contracts=True,
            )

        st.success(
            f"Worker started successfully (PID {proc.pid}). "
            "You can close this browser tab and the extraction will continue."
        )
        time.sleep(0.8)
        st.rerun()

    except Exception as exc:
        st.error(f"Could not start worker: {type(exc).__name__}: {exc}")

# Re-read after any start/stop action.
snapshot = read_worker_snapshot(mode)

# ----------------------------------------------------------------------
# Worker status
# ----------------------------------------------------------------------
st.subheader("Worker Status")

if snapshot:
    running = bool(snapshot.get("running") and snapshot.get("_heartbeat_fresh"))

    if running:
        if cancel_flag_path(mode).exists():
            st.warning(
                f"STOP REQUESTED — worker PID {snapshot.get('worker_pid', 'unknown')} "
                "will stop after the current safe operation."
            )
        else:
            st.success(
                f"RUNNING — worker PID {snapshot.get('worker_pid', 'unknown')}"
            )

        age = snapshot.get("_heartbeat_age")
        if age is not None:
            st.caption(f"Last heartbeat: {age:.1f} seconds ago")

    elif snapshot.get("finished"):
        if snapshot.get("cancelled"):
            st.warning("STOPPED BY USER")
        elif snapshot.get("error"):
            st.error(f"WORKER ERROR: {snapshot.get('error')}")
        else:
            st.success("COMPLETED")

        if snapshot.get("finished_at"):
            finished_at = time.strftime(
                "%Y-%m-%d %H:%M:%S",
                time.localtime(snapshot["finished_at"]),
            )
            st.caption(f"Finished: {finished_at}")

    else:
        st.info("Worker state exists, but it is not currently running.")
else:
    st.info(
        "No worker state has been recorded yet. "
        "The first Task Scheduler/manual run will create it."
    )

# ----------------------------------------------------------------------
# Current run metrics
# ----------------------------------------------------------------------
if snapshot:
    st.subheader("Current / Last Worker Run")

    contract_done = int(snapshot.get("contract_done", 0) or 0)
    contract_total = int(snapshot.get("contract_total", 0) or 0)

    c1, c2, c3, c4, c5 = st.columns(5)

    c1.metric(
        "Contracts",
        f"{contract_done}/{contract_total or '?'}",
    )

    c2.metric(
        "Documents downloaded",
        int(snapshot.get("total_docs_processed", 0) or 0)
        - int(snapshot.get("total_docs_errored", 0) or 0),
    )

    c3.metric(
        "Line items done",
        int(snapshot.get("li_success", 0) or 0)
        + int(snapshot.get("li_error", 0) or 0),
    )

    c4.metric(
        "Line items queued",
        int(snapshot.get("li_queued", 0) or 0),
    )

    # Worker stores the last 100 raw log lines. Calculate a simple trailing
    # hour rate from persisted completion events if available.
    st.caption(
        f"Contract success: {snapshot.get('contract_success', 0)} · "
        f"Partial: {snapshot.get('contract_partial', 0)} · "
        f"Permanent errors: {snapshot.get('contract_permanent_error', 0)} · "
        f"Transient errors: {snapshot.get('contract_transient_error', 0)}"
    )

    if snapshot.get("started_at"):
        elapsed_end = snapshot.get("finished_at") or time.time()
        elapsed = max(0, elapsed_end - snapshot["started_at"])

        pacing = ""
        if snapshot.get("pacing_doc") is not None:
            pacing = (
                f" · Pacing — doc: {float(snapshot['pacing_doc']):.1f}s"
                f", line-item: {float(snapshot['pacing_line_item']):.1f}s"
                if snapshot.get("pacing_line_item") is not None
                else f" · Pacing — doc: {float(snapshot['pacing_doc']):.1f}s"
            )

        status_text = (
            " · RUNNING"
            if snapshot.get("running")
            else " · Finished"
        )

        st.caption(
            f"Elapsed: {elapsed / 60:.1f} min{pacing}{status_text}"
        )

# ----------------------------------------------------------------------
# All-time totals
# ----------------------------------------------------------------------
hist = read_historical_totals(mode)
hist_total_docs = hist["documents_downloaded"] + hist["li_success"]

st.divider()
st.subheader("All-Time Totals (from disk)")

h1, h2, h3, h4 = st.columns(4)

h1.metric("Contracts completed", hist["contracts_done"])
h2.metric("Documents downloaded", hist_total_docs)
# h3.metric(
#     "Document errors",
#     hist["documents_errored"] + hist["li_error"],
# )
# h4.metric(
#     "Permanent contract errors",
#     hist["contracts_permanent_error"],
# )

st.caption(
    f"Source: contract_progress_{mode.lower()}.csv and "
    f"line_item_progress_{mode.lower()}.csv in {DATA_FOLDER}/"
)

# ----------------------------------------------------------------------
# Log
# ----------------------------------------------------------------------
st.divider()
st.subheader("Worker Log")

log_path = snapshot.get("log_file_path") if snapshot else None
raw_log = ""

if snapshot and snapshot.get("raw_log"):
    raw_log = "\n".join(snapshot["raw_log"][-100:])

if not raw_log:
    raw_log = read_log_tail(log_path, lines=100)

with st.expander("Raw log", expanded=False):
    st.text(raw_log or "No worker log entries available yet.")

if log_path and Path(log_path).exists():
    try:
        log_bytes = Path(log_path).read_bytes()
        st.download_button(
            "Download worker log",
            log_bytes,
            file_name=Path(log_path).name,
            mime="text/plain",
            use_container_width=True,
        )
        st.caption(f"Log file: `{log_path}`")
    except Exception:
        pass

# ----------------------------------------------------------------------
# Poll while the worker is active.
# ----------------------------------------------------------------------
if snapshot and snapshot.get("running") and snapshot.get("_heartbeat_fresh"):
    time.sleep(2)
    st.rerun()
