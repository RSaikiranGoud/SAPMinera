import requests
import os
import time
import re
import json
import csv
import random
import threading
import queue
import pandas as pd
from dotenv import load_dotenv
from pathlib import Path
from zipfile import BadZipFile
from openpyxl import Workbook, load_workbook

from utils.get_access_token import get_access_token
from utils.phase_logger import PhaseLogger
from utils.sharepoint import SharePointClient

load_dotenv(dotenv_path="./contract_workspace/contract_documents/.env.contractdocuments")


class PermanentError(Exception):
    """Raised for errors that will never succeed on retry (404, malformed
    payloads, exhausted 401 retries, etc). Callers should log and move on,
    not retry."""
    pass


class ContractDocuments:

    def __init__(self, mode: str, test_run: bool, logger: PhaseLogger,
                 progress_callback=None, db_flush_callback=None, db_flush_every: int = 5,
                 cancel_check=None, ariba_user: str | None = None):
        self.__test_run = test_run
        self.__mode = mode
        self.logger = logger

        # Which Ariba user's document-visibility scope these requests run
        # under — this matters a lot: different Ariba users can see
        # different contract sets (confirmed: user 914222 sees ~10.3K
        # contracts, user 554842 sees ~26K). A persistent 401 on a specific
        # contract is often not a bug — it can mean this contract simply
        # isn't visible to whichever user is set here. Falls back to the
        # ARIBA_USER env var, then a hardcoded default, if not passed in.
        self.__ariba_user = ariba_user or os.getenv("ARIBA_USER", "914222")
        self.logger.meta(f"Ariba user scope: {self.__ariba_user}")

        # Cooperative cancellation: a zero-arg callable returning True once a
        # stop has been requested (e.g. threading.Event().is_set). Checked at
        # contract boundaries in fetch_documents — NOT instant (the current
        # contract's in-flight request/retries still finish first, and any
        # line items already queued still drain via _li_queue.join()), but
        # reliable, since Streamlit's own "Stop" control cannot kill a
        # background thread — only cooperative checks inside that thread can.
        self._cancel_check = cancel_check or (lambda: False)

        # --- UI/integration hooks (additive; safe no-ops if not provided) ---
        # progress_callback(event_type: str, payload: dict) is invoked at key
        # milestones (contract done, line-item done, batch flushed, etc.) so a
        # caller like a Streamlit UI can drive live counters/status panels
        # without scraping log text.
        self._progress_callback = progress_callback
        # db_flush_callback(rows: list[dict]) is invoked after every
        # DB_FLUSH_EVERY completed contracts. The DB cadence is deliberately
        # based on CONTRACTS, not document rows, so both "Specific contract IDs"
        # and "All contracts" runs behave consistently.
        self._db_flush_callback = db_flush_callback
        self.DB_FLUSH_EVERY = max(1, int(db_flush_every))
        self._contracts_since_db_flush = 0
        self._db_flush_lock = threading.Lock()
        # Rows accumulate here across multiple _flush_excel_buffers() calls
        # until DB_FLUSH_EVERY is reached (or a force-flush happens). This is
        # separate from _meta_buffer/EXCEL_FLUSH_EVERY on purpose — the two
        # cadences are independent, and previously this list didn't exist at
        # all, which meant every batch that didn't happen to cross the
        # threshold was written to Excel and then silently discarded instead
        # of ever reaching SQL.
        self._db_buffer = []

        self.sharepoint = SharePointClient(logger)
        self.__remote_target_folder = "Contracts/"
        self.__data_folder = "./contract_workspace/data/"
        self.__state_file = Path(self.__data_folder) / "rate_limit_state.json"
        self.__progress_csv = Path(self.__data_folder) / f"contract_progress_{mode.lower()}.csv"

        self.__li_pending_csv = Path(self.__data_folder) / f"line_item_pending_{mode.lower()}.csv"
        self.__li_progress_csv = Path(self.__data_folder) / f"line_item_progress_{mode.lower()}.csv"
        self._li_queue = queue.Queue()
        self._li_thread = None
        self._li_known_ids = set()
        self._buffer_lock = threading.Lock()
        self._progress_lock = threading.Lock()
        self._li_pending_lock = threading.Lock()
        self._li_progress_lock = threading.Lock()
        self._li_stats_lock = threading.Lock()
        self._li_success_count = 0
        self._li_error_count = 0

        self._meta_buffer = []
        self._error_buffer = []
        self.EXCEL_FLUSH_EVERY = int(os.getenv("EXCEL_FLUSH_EVERY", "100"))
        self.PROGRESS_LOG_EVERY = int(os.getenv("PROGRESS_LOG_EVERY", "50"))

        self.MIN_DOC_CALL_INTERVAL = float(os.getenv("MIN_DOC_CALL_INTERVAL", "5.0"))
        self.MIN_LINE_ITEM_CALL_INTERVAL = float(os.getenv("MIN_LINE_ITEM_CALL_INTERVAL", "5.0"))

        self.MAX_RETRIES_TRANSIENT = int(os.getenv("MAX_RETRIES_TRANSIENT", "5"))
        self.MAX_RETRIES_401 = int(os.getenv("MAX_RETRIES_401", "2"))
        # Rate-limit retries are separate from network/5xx retries. A service
        # can legitimately return several consecutive 429s while the client
        # is still healthy. Keep a high safety ceiling, configurable through
        # the environment, instead of counting every 429 against the small
        # transient-attempt budget.
        self.MAX_RETRIES_429 = int(os.getenv("MAX_RETRIES_429", "100"))
        # Retry-After is authoritative when the server supplies it. This is
        # only the cap for locally generated backoff when the header is absent.
        self.MAX_WAIT_SECONDS_429 = int(os.getenv("MAX_WAIT_SECONDS_429", "300"))
        self.RATE_LIMIT_FALLBACK_BASE_SECONDS = float(
            os.getenv("RATE_LIMIT_FALLBACK_BASE_SECONDS", "5")
        )

        self.CONSECUTIVE_FAILURE_LIMIT = int(os.getenv("CONSECUTIVE_FAILURE_LIMIT", "5"))

        self.UNSUPPORTED_DOC_TYPES = {
            "fuerza laboral", "dictamen", "control de garantias",
            "event", "reporte de inspecciones",
        }

        self.logger.header("Contract Document Object Created")
        self.logger.meta(f"Run Mode: {self.__mode}")
        self.logger.meta(f"Test Run: {self.__test_run}")

        if self.__mode == "TEST":
            self.__base_URL = "https://openapi.ariba.com/api/retrieve-project-document/v1/prod"
            self.__api_key = os.getenv("CD_API_KEY_T")
            self.__client_id = os.getenv("CD_CLIENT_ID_T")
            self.__client_secret = os.getenv("CD_CLIENT_SECRET_T")
            self.__base_folder = os.getenv("BASE_FOLDER", "downloads")

            self.__line_item_base_url = "https://openapi.ariba.com/api"
            self.__line_item_client_id = os.getenv("LI_CD_CLIENT_ID_T")
            self.__line_item_client_secret = os.getenv("LI_CD_CLIENT_SECRET_T")
            self.__line_item_api_key = os.getenv("LI_CD_API_KEY_T")

            self.__params = {
                "realm": os.getenv("REALM_T"),
                "user": self.__ariba_user,
                "passwordAdapter": os.getenv("ARIBA_PASSWORD_ADAPTER", "PasswordAdapter1"),
            }
        elif self.__mode == "PROD":
            self.__base_URL = "https://openapi.ariba.com/api/retrieve-project-document/v1/prod"
            self.__api_key = "AJKV790tUOWVF7kCnw5vXw2H9vxtdx2L"
            self.__client_id = "f34b9097-b8b7-457f-ae1d-72324966f880"
            self.__client_secret = "4pcmnk7LrohUSkrn1hnWFFFFg99W3kNE"

            self.__line_item_base_url = "https://openapi.ariba.com/api"
            self.__line_item_client_id = "722da0cd-1d86-470f-9ab5-a00b312eed71"
            self.__line_item_client_secret = "7JcjSbpcPSqqaxfSCGlWcuwrVjX9LDJG"
            self.__line_item_api_key = "mlcxtedzhZ6IassFQwhvrD7igvI2OKgY"

            self.__params = {
                "realm": "amc",
                "user": self.__ariba_user,
                "passwordAdapter": os.getenv("ARIBA_PASSWORD_ADAPTER", "PasswordAdapter1"),
            }
        else:
            raise ValueError(f"Invalid Run Mode: {mode}")

        self.__get_new_token()
        self.__line_item_token = None
        self.__line_item_token_expires = 0

        self.__next_allowed_doc_call = 0.0
        self.__next_allowed_line_item_call = 0.0
        self._load_rate_limit_state()

    # ------------------------------------------------------------------
    # UI/integration hook helper
    # ------------------------------------------------------------------
    def _emit(self, event_type: str, **payload):
        """Safe no-op if no progress_callback was supplied. Never lets a
        callback exception break the actual download pipeline."""
        if self._progress_callback is None:
            return
        try:
            self._progress_callback(event_type, payload)
        except Exception as e:
            self.logger.warning(f"progress_callback raised (ignored): {e}")

    def _load_rate_limit_state(self):
        if not self.__state_file.exists():
            return
        try:
            state = json.loads(self.__state_file.read_text())
            now = time.time()
            self.__next_allowed_doc_call = max(now, state.get("next_allowed_doc_call", 0))
            self.__next_allowed_line_item_call = max(now, state.get("next_allowed_line_item_call", 0))
            learned_doc = state.get("min_doc_call_interval")
            learned_li = state.get("min_line_item_call_interval")
            if learned_doc is not None:
                self.MIN_DOC_CALL_INTERVAL = max(self.MIN_DOC_CALL_INTERVAL, learned_doc)
            if learned_li is not None:
                self.MIN_LINE_ITEM_CALL_INTERVAL = max(self.MIN_LINE_ITEM_CALL_INTERVAL, learned_li)
        except Exception:
            pass

    def _save_rate_limit_state(self):
        self.__state_file.parent.mkdir(parents=True, exist_ok=True)
        self.__state_file.write_text(json.dumps({
            "next_allowed_doc_call": self.__next_allowed_doc_call,
            "next_allowed_line_item_call": self.__next_allowed_line_item_call,
            "min_doc_call_interval": self.MIN_DOC_CALL_INTERVAL,
            "min_line_item_call_interval": self.MIN_LINE_ITEM_CALL_INTERVAL,
        }))

    def _pace(self, which: str):
        attr = "_ContractDocuments__next_allowed_doc_call" if which == "doc" \
            else "_ContractDocuments__next_allowed_line_item_call"
        next_allowed = getattr(self, attr)
        wait = next_allowed - time.time()
        if wait > 0:
            self.logger.info(f"Pacing: waiting {wait:.1f}s before next {which} call...")
            time.sleep(wait)

    def _report_429(self, which: str, wait_seconds: float):
        floor = self.MIN_DOC_CALL_INTERVAL if which == "doc" else self.MIN_LINE_ITEM_CALL_INTERVAL
        next_allowed = time.time() + max(wait_seconds, floor)

        learned_interval = min(wait_seconds * 0.9, self.MAX_WAIT_SECONDS_429)
        if which == "doc":
            if learned_interval > self.MIN_DOC_CALL_INTERVAL:
                self.logger.info(
                    f"Raising doc-call pacing floor from {self.MIN_DOC_CALL_INTERVAL:.1f}s "
                    f"to {learned_interval:.1f}s based on observed Retry-After."
                )
                self.MIN_DOC_CALL_INTERVAL = learned_interval
            self.__next_allowed_doc_call = next_allowed
        else:
            if learned_interval > self.MIN_LINE_ITEM_CALL_INTERVAL:
                self.logger.info(
                    f"Raising line-item-call pacing floor from {self.MIN_LINE_ITEM_CALL_INTERVAL:.1f}s "
                    f"to {learned_interval:.1f}s based on observed Retry-After."
                )
                self.MIN_LINE_ITEM_CALL_INTERVAL = learned_interval
            self.__next_allowed_line_item_call = next_allowed

        self._save_rate_limit_state()

    def _mark_call(self, which: str):
        floor = self.MIN_DOC_CALL_INTERVAL if which == "doc" else self.MIN_LINE_ITEM_CALL_INTERVAL
        next_allowed = time.time() + floor
        if which == "doc":
            self.__next_allowed_doc_call = max(self.__next_allowed_doc_call, next_allowed)
        else:
            self.__next_allowed_line_item_call = max(self.__next_allowed_line_item_call, next_allowed)

    def __fetch_token_safely(self, client_id, client_secret, max_retries=3):
        last_exc = None
        for attempt in range(1, max_retries + 1):
            try:
                token_data = get_access_token(client_id, client_secret)
                if not isinstance(token_data, dict) or "token" not in token_data \
                        or "expire_time" not in token_data:
                    raise ValueError(
                        f"get_access_token() returned an unexpected shape "
                        f"({type(token_data).__name__}): {token_data!r}"
                    )
                return token_data
            except Exception as e:
                last_exc = e
                self.logger.warning(f"Token fetch failed (attempt {attempt}/{max_retries}): {e}")
                if attempt < max_retries:
                    time.sleep(min(5 * attempt, 30))
        self.logger.error(f"Giving up on token fetch after {max_retries} attempts: {last_exc}")
        raise PermanentError(f"Unable to obtain a valid access token: {last_exc}")

    def __get_new_token(self):
        self.__access_token = self.__fetch_token_safely(self.__client_id, self.__client_secret)
        self.__headers = {
            "Authorization": f"Bearer {self.__access_token['token']}",
            "apiKey": self.__api_key,
        }

    def __get_line_item_token(self, force: bool = False):
        now = time.time() * 1000
        if not force and self.__line_item_token and now < self.__line_item_token_expires:
            return self.__line_item_token

        self.logger.info("Refreshing authentication context for Contract Line Items API...")
        token_data = self.__fetch_token_safely(self.__line_item_client_id, self.__line_item_client_secret)
        self.__line_item_token = token_data["token"]
        self.__line_item_token_expires = token_data["expire_time"]
        return self.__line_item_token

    def _sharepoint_call_with_retry(self, func, *args, max_retries=4, **kwargs):
        """Retry SharePoint operations that fail transiently.

        This wrapper is intentionally kept around the complete operation
        (including the Ariba download + SharePoint upload path), so a broken
        network stream can be restarted from the beginning safely.
        """
        last_exc = None
        for attempt in range(1, max_retries + 1):
            try:
                return func(*args, **kwargs)
            except Exception as e:
                last_exc = e
                msg = str(e)
                is_transient = (
                    any(code in msg for code in (" 408", " 429", " 500", " 502", " 503", " 504"))
                    or "Connection aborted" in msg
                    or "RemoteDisconnected" in msg
                    or "Connection reset" in msg
                    or "Broken pipe" in msg
                    or isinstance(e, (requests.exceptions.ConnectionError,
                                       requests.exceptions.Timeout,
                                       requests.exceptions.ChunkedEncodingError,
                                       requests.exceptions.ContentDecodingError))
                )
                if not is_transient or attempt >= max_retries:
                    raise
                backoff = min(2 ** attempt, 60) + random.uniform(0, 1)
                self.logger.info(
                    f"SharePoint call failed transiently ({type(e).__name__}: {msg[:160]}). "
                    f"Retrying in {backoff:.1f}s (attempt {attempt}/{max_retries})..."
                )
                time.sleep(backoff)
        raise last_exc

    @staticmethod
    def _retry_after_seconds(response, fallback_attempt=1, base_seconds=5.0, cap_seconds=300.0):
        """Return Retry-After seconds, or exponential fallback if absent/invalid."""
        header = response.headers.get("Retry-After")
        if header is not None:
            try:
                return max(0.0, float(header))
            except (TypeError, ValueError):
                pass
        return min(base_seconds * (2 ** max(0, fallback_attempt - 1)), cap_seconds)

    def _request_with_retry(self, method, url, headers_fn, rate_key, stream=False,
                              timeout=20, on_401_refresh=None, token_getter=None):
        last_exc = None
        auth_attempts = 0
        transient_attempts = 0
        rate_limit_attempts = 0
        max_total_attempts = self.MAX_RETRIES_401 + self.MAX_RETRIES_TRANSIENT + self.MAX_RETRIES_429

        for attempt in range(1, max_total_attempts + 1):
            self._pace(rate_key)

            try:
                response = requests.request(
                    method,
                    url=url,
                    headers=headers_fn(),
                    params=self.__params,
                    stream=stream,
                    timeout=timeout,
                )
                self._mark_call(rate_key)
            except (requests.exceptions.ConnectionError,
                    requests.exceptions.Timeout,
                    requests.exceptions.ChunkedEncodingError,
                    requests.exceptions.ContentDecodingError) as e:
                transient_attempts += 1
                last_exc = e
                if transient_attempts > self.MAX_RETRIES_TRANSIENT:
                    raise
                backoff = min(2 ** transient_attempts, 60) + random.uniform(0, 1)
                self.logger.info(
                    f"Network error ({type(e).__name__}: {str(e)[:160]}). "
                    f"Retrying in {backoff:.1f}s (transient attempt "
                    f"{transient_attempts}/{self.MAX_RETRIES_TRANSIENT})..."
                )
                time.sleep(backoff)
                continue

            if response.status_code == 401:
                auth_attempts += 1
                if auth_attempts > self.MAX_RETRIES_401:
                    raise PermanentError(
                        f"Persistent 401 after {auth_attempts - 1} token refreshes — "
                        f"likely a permission issue, not token expiry: {url}"
                    )

                token_before = token_getter() if token_getter else None
                if on_401_refresh:
                    on_401_refresh(force=True)
                else:
                    self.__get_new_token()
                token_after = token_getter() if token_getter else None

                if token_getter and token_before == token_after:
                    self.logger.warning(
                        f"401 received but refreshed token is identical to the previous one "
                        f"for {url} — refresh endpoint may be returning a cached token."
                    )

                self.logger.info(
                    f"Got 401. Refreshed token, retrying "
                    f"(auth attempt {auth_attempts}/{self.MAX_RETRIES_401})..."
                )
                time.sleep(1)
                continue

            if response.status_code == 429:
                rate_limit_attempts += 1
                if rate_limit_attempts > self.MAX_RETRIES_429:
                    raise PermanentError(
                        f"Exceeded the configured 429 retry limit ({self.MAX_RETRIES_429}) for {url}"
                    )
                wait_time = self._retry_after_seconds(
                    response,
                    fallback_attempt=rate_limit_attempts,
                    base_seconds=self.RATE_LIMIT_FALLBACK_BASE_SECONDS,
                    cap_seconds=self.MAX_WAIT_SECONDS_429,
                )
                has_retry_after = response.headers.get("Retry-After") is not None
                source = "Retry-After" if has_retry_after else "exponential fallback"

                # Never convert a server-supplied cooldown into a permanent
                # failure merely because it is long. The server explicitly
                # told us when to retry; honour it.
                self.logger.warning(
                    f"429 rate limited. Waiting {wait_time:.1f}s "
                    f"({source}, rate-limit attempt {rate_limit_attempts})."
                )
                self._report_429(rate_key, wait_time)
                time.sleep(wait_time)
                continue

            if response.status_code == 404:
                raise PermanentError(f"404 Not Found: {url}")

            if response.status_code in (408, 500, 502, 503, 504):
                transient_attempts += 1
                if transient_attempts > self.MAX_RETRIES_TRANSIENT:
                    response.raise_for_status()
                backoff = min(2 ** transient_attempts, 60) + random.uniform(0, 1)
                self.logger.info(
                    f"Server error {response.status_code}. Retrying in {backoff:.1f}s "
                    f"(transient attempt {transient_attempts}/{self.MAX_RETRIES_TRANSIENT})..."
                )
                time.sleep(backoff)
                continue

            response.raise_for_status()
            return response

        if last_exc:
            raise last_exc
        raise PermanentError(f"Exhausted retries for {url}")

    @staticmethod
    def _count_documents(documents) -> int:
        if not isinstance(documents, list):
            return 0
        count = 0
        for doc in documents:
            if not isinstance(doc, dict):
                # Malformed entries still occupy one document slot in the API
                # response and will be recorded as an error by download_documents.
                count += 1
                continue
            doc_type = str(doc.get("documentType", ""))
            if doc_type.lower() == "folder":
                count += ContractDocuments._count_documents(doc.get("childrenDocument", []))
            elif doc_type == "Contract Workspace (Procurement)":
                count += ContractDocuments._count_documents(doc.get("childrenDocument", []))
            else:
                # Only leaf document entries count as documents. Container
                # nodes (folders / contract workspaces) are not themselves
                # downloadable documents.
                count += 1
        return count

    def get_completed_contract_ids(self) -> set:
        """
        Return contract IDs whose LATEST valid checkpoint status means the
        contract is complete.

        The progress CSV is append-only by design. A contract can therefore
        appear more than once when it is retried or force-redownloaded.
        Reading only "any historical success" is unsafe because an older
        Success could hide a newer TransientError. Conversely, a partially
        written row from an interrupted process should not erase an older
        valid checkpoint, so malformed/unknown status rows are ignored.
        """
        # Only genuinely complete contracts are skipped on a later run.
        # PartialError MUST remain retryable so documents that failed during
        # SharePoint/network processing get another chance on the next run.
        # PermanentError is also kept out of the skip set: a later run may
        # succeed if Ariba/SharePoint state has changed.
        completed_statuses = {
            "Success",
            "NoDocuments",
        }
        # Include retryable/error statuses when determining the LATEST row,
        # even though they are not part of the completed/skip set. This prevents
        # an older Success row from hiding a newer PartialError.
        valid_statuses = completed_statuses | {
            "PartialError", "PermanentError", "TransientError"
        }

        if not self.__progress_csv.exists():
            return set()

        latest_status = {}

        try:
            with self._progress_lock:
                with open(self.__progress_csv, newline="", encoding="utf-8") as f:
                    for row in csv.DictReader(f):
                        contract_id = str(row.get("contract_id") or "").strip()
                        status = str(row.get("status") or "").strip()

                        if not contract_id or status not in valid_statuses:
                            continue

                        # Append-only CSV: later valid rows replace earlier ones.
                        latest_status[contract_id] = status
        except Exception as e:
            # Do not silently discard checkpoint protection if the file cannot
            # be read. Failing closed here is safer than pretending there are
            # no completed contracts and reprocessing everything into SQL.
            self.logger.error(
                f"Unable to read contract checkpoint file "
                f"'{self.__progress_csv}': {e}"
            )
            raise

        return {
            contract_id
            for contract_id, status in latest_status.items()
            if status in completed_statuses
        }

    def _append_progress(self, contract_id: str, status: str, doc_count: int,
                         success_count: int, error_count: int, queued_count: int = 0,
                         skipped_count: int = 0):
        """
        Append one durable contract checkpoint row.

        This CSV is intentionally append-only. It is the resume checkpoint
        used to prevent already-processed contracts from being downloaded and
        inserted again after a stopped/restarted run.
        """
        self.__progress_csv.parent.mkdir(parents=True, exist_ok=True)

        with self._progress_lock:
            is_new = (
                not self.__progress_csv.exists()
                or self.__progress_csv.stat().st_size == 0
            )

            with open(
                self.__progress_csv,
                "a",
                newline="",
                encoding="utf-8",
            ) as f:
                writer = csv.writer(f)

                if is_new:
                    writer.writerow([
                        "contract_id",
                        "status",
                        "doc_count",
                        "success_count",
                        "error_count",
                        "queued_count",
                        "skipped_count",
                        "timestamp",
                    ])

                writer.writerow([
                    contract_id,
                    status,
                    doc_count,
                    success_count,
                    error_count,
                    queued_count,
                    skipped_count,
                    time.strftime("%Y-%m-%d %H:%M:%S"),
                ])

                # Make the checkpoint durable before moving to the next
                # contract. This is deliberately stronger than relying only
                # on Python's buffered file close.
                f.flush()
                try:
                    os.fsync(f.fileno())
                except OSError as e:
                    # Some network/virtual filesystems may not support fsync.
                    # The append itself has still completed, so keep running
                    # but make the reduced durability visible in the log.
                    self.logger.warning(
                        f"Checkpoint row for [{contract_id}] was written, but "
                        f"fsync was not supported/failed: {e}"
                    )

    def _flush_excel_buffers(self, rename_fields, force_db_flush: bool = False):
        """
        Flush accumulated metadata/error rows.

        SQL and Excel persistence are intentionally isolated from each other.
        In particular, an invalid/corrupted XLSX must NEVER prevent metadata
        from reaching the SQL callback.

        The in-memory DB buffer is cleared only after the callback returns
        successfully. If SQL fails, rows remain buffered for a later flush
        during the same process.
        """
        with self._buffer_lock:
            meta_rows = self._meta_buffer
            self._meta_buffer = []
            error_rows = self._error_buffer
            self._error_buffer = []

        # --------------------------------------------------------------
        # DB FIRST
        # --------------------------------------------------------------
        # Add the newly completed metadata to the independent DB buffer
        # before touching Excel. This is the key fix for the original
        # "file is not a zip file" failure: Excel corruption can no longer
        # stop the DB callback from being reached.
        if self._db_flush_callback is not None:
            with self._db_flush_lock:
                if meta_rows:
                    self._db_buffer.extend(meta_rows)

                if force_db_flush and self._db_buffer:
                    rows_to_send = list(self._db_buffer)

                    try:
                        self._db_flush_callback(rows_to_send)
                    except Exception as e:
                        # Keep the rows in memory for a later retry. Do not
                        # allow an Excel operation below to alter this buffer.
                        self.logger.error(
                            f"db_flush_callback raised; retaining "
                            f"{len(rows_to_send)} row(s) for a later retry: {e}"
                        )
                    else:
                        self._db_buffer = []
                        self._contracts_since_db_flush = 0
                        self._emit("db_flush", row_count=len(rows_to_send))

        # --------------------------------------------------------------
        # EXCEL SECOND — BEST EFFORT / ISOLATED
        # --------------------------------------------------------------
        if meta_rows:
            try:
                self.update_to_excel(
                    data=meta_rows,
                    excel_file="contract_documents_metadata",
                    field_mapping=rename_fields,
                )
            except Exception as e:
                self.logger.error(
                    f"Metadata Excel update failed: {e}. "
                    f"SharePoint/checkpoint/SQL processing is unaffected."
                )

        if error_rows:
            try:
                self.update_to_excel(
                    data=error_rows,
                    excel_file="contract_documents_error",
                    field_mapping=rename_fields,
                )
            except Exception as e:
                self.logger.error(
                    f"Error Excel update failed: {e}. "
                    f"SharePoint/checkpoint/SQL processing is unaffected."
                )

    def _load_line_item_backlog(self, contract_id_filter: set | None = None):
        """
        contract_id_filter: if given, only jobs belonging to these contract
        IDs are returned for re-queueing (used when the caller only asked
        for a handful of specific contracts — a client checking 2-3
        contracts shouldn't get stuck waiting hours for an unrelated
        backlog left over from someone else's earlier full run). Jobs for
        OTHER contracts stay in the pending CSV untouched, not lost — they
        get picked up whenever that contract is processed again (either a
        future full run, or a future specific-ID request naming it).

        self._li_known_ids is still populated from EVERYTHING regardless of
        the filter — that set only prevents re-queuing a duplicate job
        while walking documents THIS run, and this run only ever walks the
        contracts it was actually given, so this can't cause a conflict.
        """
        pending_jobs = {}
        if self.__li_pending_csv.exists():
            with open(self.__li_pending_csv, newline="", encoding="utf-8") as f:
                for row in csv.DictReader(f):
                    doc_id = row.get("document_id")
                    if doc_id:
                        pending_jobs[doc_id] = row

        completed_ids = set()
        if self.__li_progress_csv.exists():
            with open(self.__li_progress_csv, newline="", encoding="utf-8") as f:
                for row in csv.DictReader(f):
                    doc_id = row.get("document_id")
                    status = row.get("status")
                    if doc_id and status in {"Success", "PermanentError"}:
                        completed_ids.add(doc_id)

        self._li_known_ids = set(pending_jobs.keys()) | completed_ids

        still_pending = []
        skipped_out_of_scope = 0
        for doc_id, row in pending_jobs.items():
            if doc_id in completed_ids:
                continue
            if contract_id_filter is not None and row.get("contract_id") not in contract_id_filter:
                skipped_out_of_scope += 1
                continue
            try:
                job = {
                    "doc_id": doc_id,
                    "contract_id": row["contract_id"],
                    "folder": row["folder"],
                    "file_location": row["file_location"],
                    "doc": json.loads(row["doc_json"]),
                }
                still_pending.append(job)
            except Exception as e:
                self.logger.warning(f"Could not reload pending line-item job for {doc_id}: {e}")

        if skipped_out_of_scope:
            self.logger.info(
                f"{skipped_out_of_scope} pending line-item job(s) belong to contracts not "
                f"requested this run — left in the backlog for a future run, not re-queued now."
            )

        return still_pending

    def _append_pending_line_item(self, job: dict):
        self.__li_pending_csv.parent.mkdir(parents=True, exist_ok=True)
        with self._li_pending_lock:
            is_new = not self.__li_pending_csv.exists()
            with open(self.__li_pending_csv, "a", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                if is_new:
                    writer.writerow(["document_id", "contract_id", "folder",
                                      "file_location", "doc_json", "timestamp"])
                writer.writerow([job["doc_id"], job["contract_id"], job["folder"],
                                  job["file_location"], json.dumps(job["doc"], ensure_ascii=False),
                                  time.strftime("%Y-%m-%d %H:%M:%S")])

    def _append_line_item_progress(self, doc_id: str, contract_id: str, status: str):
        self.__li_progress_csv.parent.mkdir(parents=True, exist_ok=True)
        with self._li_progress_lock:
            is_new = not self.__li_progress_csv.exists()
            with open(self.__li_progress_csv, "a", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                if is_new:
                    writer.writerow(["document_id", "contract_id", "status", "timestamp"])
                writer.writerow([doc_id, contract_id, status, time.strftime("%Y-%m-%d %H:%M:%S")])

    def _line_item_worker(self):
        while True:
            job = self._li_queue.get()
            try:
                folder = job["folder"]
                doc_id = job["doc_id"]
                contract_id = job["contract_id"]
                try:
                    meta = self._run_with_permanent_retry(
                        lambda: self._download_line_item_doc(
                            job["doc"], folder, contract_id, job["file_location"]
                        ),
                        context=f"[Contract: {contract_id} | Line Item: {doc_id}]",
                        max_attempts=int(os.getenv("PERMANENT_DOCUMENT_RETRIES", "2")),
                    )
                    with self._buffer_lock:
                        self._meta_buffer.append(meta)
                    self._append_line_item_progress(doc_id, contract_id, "Success")
                    with self._li_stats_lock:
                        self._li_success_count += 1
                    self._emit("line_item_done", doc_id=doc_id, contract_id=contract_id, status="Success", queue_size=self._li_queue.qsize())

                except PermanentError as e:
                    self.logger.warning(
                        f"[Contract: {contract_id} | Line Item: {doc_id}] Permanent error: {e}"
                    )
                    with self._buffer_lock:
                        self._meta_buffer.append(self._error_meta(job["doc"], contract_id, folder))
                        self._error_buffer.append({
                            **self._safe_doc(job["doc"]), "contract_id": contract_id,
                            "document_id": doc_id, "error": str(e), "error_code": "PERMANENT",
                        })
                    self._append_line_item_progress(doc_id, contract_id, "PermanentError")
                    with self._li_stats_lock:
                        self._li_error_count += 1
                    self._emit("line_item_done", doc_id=doc_id, contract_id=contract_id, status="PermanentError", queue_size=self._li_queue.qsize())

                except Exception as e:
                    self.logger.error(
                        f"[Contract: {contract_id} | Line Item: {doc_id}] Error downloading: {e}"
                    )
                    with self._buffer_lock:
                        self._meta_buffer.append(self._error_meta(job["doc"], contract_id, folder))
                        self._error_buffer.append({
                            **self._safe_doc(job["doc"]), "contract_id": contract_id,
                            "document_id": doc_id, "error": str(e), "error_code": "UNEXPECTED",
                        })
                    self._append_line_item_progress(doc_id, contract_id, "TransientError")
                    with self._li_stats_lock:
                        self._li_error_count += 1
                    self._emit("line_item_done", doc_id=doc_id, contract_id=contract_id, status="TransientError", queue_size=self._li_queue.qsize())
            finally:
                self._li_queue.task_done()

    def _ensure_line_item_worker_started(self, contract_id_filter: set | None = None):
        if self._li_thread is None:
            backlog = self._load_line_item_backlog(contract_id_filter=contract_id_filter)
            if backlog:
                self.logger.info(f"Re-queueing {len(backlog)} line-item job(s) left pending "
                                  f"from a previous run.")
                for job in backlog:
                    self._li_queue.put(job)
            self._li_thread = threading.Thread(target=self._line_item_worker, daemon=True)
            self._li_thread.start()

    def fetch_documents(self, contract_ids, force_redownload: bool = False,
                        scope_line_item_backlog: bool = False):
        """
        force_redownload: if True, bypasses the checkpoint skip entirely —
        every contract_id given is (re)processed even if already marked
        done. For a client re-checking a specific contract they know
        changed in Ariba since the last download, rather than only ever
        being able to download new/unseen contracts. Note this does NOT
        delete anything already on SharePoint first — new files land
        alongside whatever's there already, per however SharePointClient's
        upload_stream_chunks() itself handles a same-name conflict.

        scope_line_item_backlog: if True, only re-queues pending line-item
        jobs that belong to these SAME contract_ids — prevents a small,
        specific-contract request from getting stuck waiting on an
        unrelated backlog left over from someone else's earlier full run.
        Leave False for "download everything" runs, where draining the
        full backlog alongside fresh work is exactly what you want.
        """
        self.logger.start_phase("Fetching Contract Documents...")

        if int(time.time() * 1000) >= self.__access_token["expire_time"]:
            self.__get_new_token()

        if self.__access_token["token"] == "":
            self.logger.error("Access token variable is empty!!")
            return None

        rename_fields = {
            "id": "document_id", "name": "file_desc", "version": "file_version",
            "parentFolderId": "parent_folderid", "projectId": "project_id",
            "owner": "owner_name", "lastModifiedDate": "file_last_modified_date",
            "creationDate": "file_creation_date", "active": "active_ind",
            "documentType": "document_type", "signedDocumentId": "signed_doc_id",
        }

        if force_redownload:
            pending = list(contract_ids)
            already_done = self.get_completed_contract_ids()
            already_done_count = sum(1 for cid in contract_ids if cid in already_done)
            if already_done_count:
                self.logger.info(
                    f"force_redownload active — reprocessing {already_done_count} contract(s) "
                    f"that were already checkpointed as done."
                )
        else:
            already_done = self.get_completed_contract_ids()
            pending = [cid for cid in contract_ids if cid not in already_done]
            if len(pending) < len(contract_ids):
                self.logger.info(f"Skipping {len(contract_ids) - len(pending)} already-checkpointed contracts.")

        self._emit("run_started", total_contracts=len(pending), already_done=len(already_done))
        backlog_filter = set(contract_ids) if scope_line_item_backlog else None
        self._ensure_line_item_worker_started(contract_id_filter=backlog_filter)

        total_docs_processed = 0
        total_docs_errored = 0
        contract_errors = []
        start_time = time.time()
        consecutive_transient_failures = 0

        try:
            for index, contract_id in enumerate(pending):
                if self._cancel_check():
                    self.logger.warning(
                        f"Stop requested — halting after {index}/{len(pending)} contracts this run. "
                        f"Already-completed contracts are checkpointed; rerun to resume the rest."
                    )
                    self._emit("run_cancelled", index=index, total=len(pending))
                    break

                doc_count = success_count = error_count = queued_count = skipped_count = 0
                status = "Success"

                try:
                    url = self.__base_URL + f"/projectDocuments/{contract_id}"
                    self.logger.item(f"Contract: {index + 1}/{len(pending)}",
                                      f"Fetching Documents for Contract [{contract_id}]")

                    index_api_start = time.perf_counter()
                    response = self._request_with_retry(
                        "GET", url, headers_fn=lambda: self.__headers, rate_key="doc",
                        timeout=20, on_401_refresh=lambda force: self.__get_new_token(),
                        token_getter=lambda: self.__access_token.get("token"),
                    )
                    index_api_duration = time.perf_counter() - index_api_start
                    self.logger.info(
                        f"[TIMING] [{contract_id}] Document index API call: {index_api_duration:.2f}s"
                    )

                    data = response.json()

                    if not isinstance(data, dict) or "childrenDocument" not in data:
                        self.logger.warning(
                            f"Contract [{contract_id}] returned an unexpected payload "
                            f"(no documents / malformed response). Skipping."
                        )
                        status = "NoDocuments"
                        consecutive_transient_failures = 0
                        # The finally block below writes the checkpoint once.
                        # Do not append a second row here.
                        continue

                    total_docs = self._count_documents(data["childrenDocument"])
                    self.logger.info(f"Contract [{contract_id}] has {total_docs} document(s) to process.")

                    doc_progress = {"seen": 0, "success": 0, "errors": 0, "queued": 0, "skipped": 0}
                    docs_meta, errors = self.download_documents(
                        data["childrenDocument"],
                        f"{self.__remote_target_folder.strip('/')}/{contract_id}",
                        contract_id=contract_id,
                        total_docs=total_docs,
                        progress=doc_progress,
                        force=force_redownload,
                    )

                    doc_count = doc_progress["seen"]
                    success_count = doc_progress["success"]
                    error_count = doc_progress["errors"]
                    queued_count = doc_progress["queued"]
                    skipped_count = doc_progress["skipped"]
                    status = "Success" if error_count == 0 else "PartialError"
                    consecutive_transient_failures = 0

                    with self._buffer_lock:
                        self._meta_buffer.extend(docs_meta)
                        if errors:
                            self._error_buffer.extend(errors)
                    total_docs_processed += success_count + error_count
                    if errors:
                        total_docs_errored += error_count

                    self.logger.info(
                        f"[Contract {contract_id}] Document accounting: "
                        f"{doc_count} discovered = {success_count} completed successfully + "
                        f"{error_count} errors + {queued_count} line-item document(s) queued + "
                        f"{skipped_count} already queued/completed. "
                        f"Background line-item results are tracked separately."
                    )

                except PermanentError as e:
                    self.logger.warning(f"[Contract: {contract_id}] Permanent error: {e}")
                    with self._buffer_lock:
                        self._error_buffer.append({"contract_id": contract_id, "document_id": None,
                                                    "error": str(e), "error_code": "PERMANENT"})
                    contract_errors.append({"contract_id": contract_id, "error": str(e)})
                    status = "PermanentError"
                    consecutive_transient_failures = 0
                except Exception as e:
                    self.logger.error(f"[Contract: {contract_id}] Error fetching document details: {e}")
                    with self._buffer_lock:
                        self._error_buffer.append({"contract_id": contract_id, "document_id": None,
                                                    "error": str(e), "error_code": "UNEXPECTED"})
                    contract_errors.append({"contract_id": contract_id, "error": str(e)})
                    status = "TransientError"
                    consecutive_transient_failures += 1

                    if consecutive_transient_failures >= self.CONSECUTIVE_FAILURE_LIMIT:
                        self._append_progress(contract_id, status, doc_count, success_count, error_count, queued_count, skipped_count)
                        self.logger.error(
                            f"{consecutive_transient_failures} consecutive contracts failed with "
                            f"unexpected errors — this looks like an environment-wide problem "
                            f"(auth, network, VPN), not {consecutive_transient_failures} unrelated bad "
                            f"contracts. Stopping the run here instead of mislabeling the rest. "
                            f"Fix connectivity/auth and rerun — already-completed contracts and this "
                            f"batch's flushed rows are safe; failed contracts were marked "
                            f"'TransientError' and will be retried automatically."
                        )
                        self._emit("circuit_breaker_tripped", consecutive_failures=consecutive_transient_failures)
                        raise RuntimeError(
                            f"Circuit breaker tripped after {consecutive_transient_failures} "
                            f"consecutive contract failures."
                        )
                finally:
                    if status != "TransientError" or consecutive_transient_failures < self.CONSECUTIVE_FAILURE_LIMIT:
                        self._append_progress(contract_id, status, doc_count, success_count, error_count, queued_count, skipped_count)

                self._emit("contract_done", contract_id=contract_id, status=status,
                            doc_count=doc_count, success_count=success_count, error_count=error_count,
                            queued_count=queued_count, index=index + 1, total=len(pending))

                # SQL is intentionally flushed every N COMPLETED CONTRACTS,
                # not every N document rows. This gives the same behaviour for
                # a one-contract run and a full-contract run:
                #   - after contract 5, 10, 15, ... -> SQL flush
                #   - if the run ends at 1, 2, 3 or 4 contracts -> final flush
                #   - a one-contract run therefore still loads its rows at run end
                self._contracts_since_db_flush += 1
                if self._contracts_since_db_flush >= self.DB_FLUSH_EVERY:
                    self._flush_excel_buffers(rename_fields, force_db_flush=True)
                    self.logger.info(
                        f"===== DB SYNC: flushed after {index + 1} completed contract(s) "
                        f"(batch size {self.DB_FLUSH_EVERY}). ====="
                    )

                if (index + 1) % self.EXCEL_FLUSH_EVERY == 0:
                    self._flush_excel_buffers(rename_fields)
                    self.logger.info(f"Flushed metadata/error Excel after {index + 1} contracts.")

                if (index + 1) % self.PROGRESS_LOG_EVERY == 0:
                    elapsed = time.time() - start_time
                    rate = elapsed / (index + 1)
                    remaining = len(pending) - (index + 1)
                    eta_min = (remaining * rate) / 60
                    with self._li_stats_lock:
                        li_success = self._li_success_count
                        li_error = self._li_error_count
                    li_queued = self._li_queue.qsize()
                    li_processed = li_success + li_error
                    self.logger.info(
                        f"Progress: {index + 1}/{len(pending)} contracts "
                        f"({elapsed/60:.1f} min elapsed, ~{eta_min:.1f} min remaining). "
                        f"Current pacing — doc: {self.MIN_DOC_CALL_INTERVAL:.1f}s, "
                        f"line-item: {self.MIN_LINE_ITEM_CALL_INTERVAL:.1f}s. "
                        f"Line items — queued (waiting): {li_queued}, processed so far: "
                        f"{li_processed} ({li_success} success / {li_error} error)."
                    )
                    self._emit("progress_tick", index=index + 1, total=len(pending),
                                elapsed_sec=elapsed, eta_min=eta_min,
                                pacing_doc=self.MIN_DOC_CALL_INTERVAL,
                                pacing_line_item=self.MIN_LINE_ITEM_CALL_INTERVAL,
                                li_queued=li_queued, li_success=li_success, li_error=li_error,
                                total_docs_processed=total_docs_processed,
                                total_docs_errored=total_docs_errored)

        finally:
            self.logger.info(
                f"Main document loop finished. Waiting for {self._li_queue.qsize()} "
                f"queued line-item download(s) to finish (background thread continues "
                f"at its own pace)..."
            )
            self._li_queue.join()
            self._flush_excel_buffers(rename_fields, force_db_flush=True)

        self.logger.info("Contract Document Extraction Completed!")
        with self._li_stats_lock:
            final_li_success = self._li_success_count
            final_li_error = self._li_error_count
        self.logger.info(
            f"Document totals (main documents): Processed={total_docs_processed}, "
            f"Successful={total_docs_processed - total_docs_errored}, Errors={total_docs_errored}. "
            f"Line-item documents are tracked separately: "
            f"Success={final_li_success}, Errors={final_li_error}."
        )
        self.logger.info(f"No. of Contract errors: {len(contract_errors)}")
        self.logger.info(f"No. of Document errors: {total_docs_errored} (line items tracked separately)")
        with self._li_stats_lock:
            self.logger.info(
                f"No. of Line Item documents — Success: {self._li_success_count}, "
                f"Errors: {self._li_error_count} (tracked separately: "
                f"{self.__li_progress_csv.name})"
            )
        self.logger.info("Check contract_documents_error excel file for more info on errors.")
        self.logger.info(
            f"Final learned pacing — doc endpoint: {self.MIN_DOC_CALL_INTERVAL:.1f}s, "
            f"line-item endpoint: {self.MIN_LINE_ITEM_CALL_INTERVAL:.1f}s. "
            f"Set MIN_DOC_CALL_INTERVAL / MIN_LINE_ITEM_CALL_INTERVAL to these values in "
            f".env.contractdocuments to skip the learning cost on future runs."
        )
        with self._li_stats_lock:
            li_success, li_error = self._li_success_count, self._li_error_count
        self._emit("run_finished", total_docs_processed=total_docs_processed,
                    total_docs_errored=total_docs_errored, contract_errors=len(contract_errors),
                    li_success=li_success, li_error=li_error)
        return None

    def _run_with_permanent_retry(self, operation, context: str, max_attempts: int = 2):
        """Retry a document even when the lower layer classified the error as permanent.

        A permanent classification means "not expected to succeed", not "never
        worth trying again". A few immediate retries protect against transient
        service state such as a recently-expired SharePoint upload session.
        """
        last_exc = None
        for attempt in range(1, max_attempts + 1):
            try:
                return operation()
            except PermanentError as e:
                last_exc = e
                if attempt >= max_attempts:
                    raise
                backoff = min(5 * (2 ** (attempt - 1)), 30) + random.uniform(0, 1)
                self.logger.warning(
                    f"{context}: permanent error on attempt {attempt}/{max_attempts}: {e}. "
                    f"Retrying in {backoff:.1f}s before finally classifying it as permanent..."
                )
                time.sleep(backoff)
        raise last_exc

    def download_documents(self, documents, folder: str, contract_id: str,
                             total_docs: int | None = None, progress: dict | None = None,
                             force: bool = False):
        if int(time.time() * 1000) >= self.__access_token["expire_time"]:
            self.__get_new_token()

        if self.__access_token["token"] == "":
            self.logger.error("Access token variable is empty!!")
            return [], []

        file_location = self._sharepoint_call_with_retry(
            self.sharepoint.create_folder, folder_name_or_path=folder
        )
        docs_meta, docs_errors = [], []

        if progress is None:
            progress = {"seen": 0, "success": 0, "errors": 0, "queued": 0, "skipped": 0}
        else:
            progress.setdefault("seen", 0)
            progress.setdefault("success", 0)
            progress.setdefault("errors", 0)
            progress.setdefault("queued", 0)
            progress.setdefault("skipped", 0)
        if total_docs is None:
            total_docs = self._count_documents(documents)

        if not isinstance(documents, list):
            self.logger.warning(f"[{contract_id}] Expected a list of documents for {folder}, "
                                 f"got {type(documents)}. Skipping.")
            return docs_meta, docs_errors

        for doc in documents:
            if not isinstance(doc, dict):
                self.logger.warning(f"[{contract_id}] Skipping malformed document entry in {folder}: {doc!r}")
                progress["seen"] += 1
                docs_errors.append({"contract_id": contract_id, "document_id": None, "folder": folder,
                                     "error": f"Malformed document entry: {doc!r}",
                                     "error_code": "MALFORMED"})
                progress["errors"] += 1
                continue

            doc_type = str(doc.get("documentType", "")).lower()
            doc_id = doc.get("id", "unknown")
            doc_name = doc.get("name", "unnamed")

            try:
                if doc_type == "folder":
                    rec_docs_meta, rec_docs_error = self.download_documents(
                        doc.get("childrenDocument", []), f"{folder}/{doc_name}", contract_id,
                        total_docs=total_docs, progress=progress, force=force,
                    )
                    docs_meta.extend(rec_docs_meta)
                    docs_errors.extend(rec_docs_error)
                    continue

                if doc_type == "Contract Workspace (Procurement)":
                    rec_docs_meta, rec_docs_error = self.download_documents(
                        doc.get("childrenDocument", []), f"{folder}/{doc_name}", contract_id,
                        total_docs=total_docs, progress=progress, force=force,
                    )
                    docs_meta.extend(rec_docs_meta)
                    docs_errors.extend(rec_docs_error)
                    continue

                progress["seen"] += 1
                self.logger.item(
                    f"[{contract_id}] Doc {progress['seen']}/{total_docs}",
                    f"Downloading [{doc_id}] {doc_name}",
                )

                if doc_type == "line items document":
                    # force=True (this contract was explicitly requested for
                    # re-download) bypasses the "already known" skip — without
                    # this, a force_redownload on the standard docs would
                    # silently leave line items stale, since they'd still be
                    # filtered out as "already completed" from the prior run.
                    if doc_id in self._li_known_ids and not force:
                        progress["skipped"] += 1
                        self.logger.info(
                            f"[{contract_id} | {doc_id}] Line item already queued/completed "
                            "in the existing backlog; skipping duplicate queue entry."
                        )
                        continue

                    job = {
                        "doc_id": doc_id, "contract_id": contract_id,
                        "folder": folder, "file_location": file_location, "doc": doc,
                    }
                    self._append_pending_line_item(job)
                    self._li_known_ids.add(doc_id)
                    self._li_queue.put(job)
                    progress["queued"] += 1
                    self._emit("line_item_queued", doc_id=doc_id, contract_id=contract_id,
                                queue_size=self._li_queue.qsize())
                    self.logger.info(
                        f"[{contract_id} | {doc_id}] Line item document queued for background "
                        f"download (separate pacing — won't block remaining documents)."
                    )
                    continue

                elif doc_type in self.UNSUPPORTED_DOC_TYPES:
                    self.logger.info(
                        f"[{contract_id} | {doc_id}] Skipping — documentType "
                        f"'{doc.get('documentType')}' is a known-unsupported type "
                        f"(status was '{doc.get('status')}')."
                    )
                    meta = {
                        **self._safe_doc(doc), "file_location": "Not Applicable",
                        "file_name": f"Unsupported documentType: {doc.get('documentType')}",
                        "contract_id": contract_id, "download_status": "Skipped - Unsupported Type",
                        "file_path": None, "file_category": folder.strip("/").split("/")[-1],
                    }
                else:
                    meta = self._run_with_permanent_retry(
                        lambda: self._download_standard_doc(doc, folder, contract_id, file_location),
                        context=f"[Contract: {contract_id} | Document: {doc_id}]",
                        max_attempts=int(os.getenv("PERMANENT_DOCUMENT_RETRIES", "2")),
                    )
                docs_meta.append(meta)
                progress["success"] += 1

            except PermanentError as e:
                self.logger.warning(
                    f"[Contract: {contract_id} | Document: {doc_id}] Permanent error in {folder}: {e}"
                )
                docs_meta.append(self._error_meta(doc, contract_id, folder))
                docs_errors.append({**self._safe_doc(doc), "contract_id": contract_id, "document_id": doc_id,
                                     "error": str(e), "error_code": "PERMANENT"})
                progress["errors"] += 1
            except Exception as e:
                self.logger.error(
                    f"[Contract: {contract_id} | Document: {doc_id}] Error downloading in {folder}: {e}"
                )
                docs_meta.append(self._error_meta(doc, contract_id, folder))
                docs_errors.append({**self._safe_doc(doc), "contract_id": contract_id, "document_id": doc_id,
                                     "error": str(e), "error_code": "UNEXPECTED"})
                progress["errors"] += 1

        return docs_meta, docs_errors

    def _download_standard_doc(self, doc, folder, contract_id, file_location):
        filename = f"{doc['id']}_{doc.get('name', 'file')}"
        doc_id = doc.get("id", "unknown")
        t_start = time.perf_counter()
        url = self.__base_URL + f"/projectDocuments/{doc['id']}/files"

        def fetch_and_upload():
            api_start = time.perf_counter()
            response = self._request_with_retry(
                "GET", url, headers_fn=lambda: self.__headers, rate_key="doc",
                stream=True, timeout=30, on_401_refresh=lambda force: self.__get_new_token(),
                token_getter=lambda: self.__access_token.get("token"),
            )
            api_duration = time.perf_counter() - api_start

            upload_start = time.perf_counter()
            file_path = self.sharepoint.upload_stream_chunks(response, file_location, filename)
            upload_duration = time.perf_counter() - upload_start
            return file_path, api_duration, upload_duration

        file_path, api_duration, upload_duration = self._sharepoint_call_with_retry(fetch_and_upload)

        total_duration = time.perf_counter() - t_start
        self.logger.info(
            f"[TIMING] [{contract_id} | {doc_id}] API: {api_duration:.2f}s | "
            f"Upload: {upload_duration:.2f}s | Total: {total_duration:.2f}s"
        )

        return {
            **self._safe_doc(doc), "file_location": file_location, "file_name": filename,
            "contract_id": contract_id, "download_status": "Success",
            "file_path": f'{file_path}', "file_category": folder.strip("/").split("/")[-1],
            "api_duration_sec": round(api_duration, 2),
            "upload_duration_sec": round(upload_duration, 2),
            "total_duration_sec": round(total_duration, 2),
        }

    def _download_line_item_doc(self, doc, folder, contract_id, file_location):
        doc_id = doc.get("id", "unknown")
        t_start = time.perf_counter()

        def li_headers():
            return {
                "Authorization": f"Bearer {self.__get_line_item_token()}",
                "APIKey": self.__line_item_api_key,
                "Accept": "*/*",
                "DataServiceVersion": "2.0",
            }

        li_url = (f"{self.__line_item_base_url}/download-contract-line-item-document/v1/prod/"
                  f"contractWorkspaces/{contract_id}/contractLineItemDocuments/{doc['id']}/files")

        def fetch_and_upload():
            api_start = time.perf_counter()
            response = self._request_with_retry(
                "GET", li_url, headers_fn=li_headers, rate_key="line_item",
                stream=True, timeout=120,
                on_401_refresh=lambda force: self.__get_line_item_token(force=force),
                token_getter=lambda: self.__line_item_token,
            )
            api_duration = time.perf_counter() - api_start

            cd_header = response.headers.get("Content-Disposition", "")
            match = re.search(r'filename="?([^";]+)"?', cd_header, re.I)
            raw_filename = match.group(1).strip() if match else f"{doc['id']}_{doc.get('name', 'file')}"
            clean_filename = re.sub(r"[^A-Za-z0-9._ -]+", "_", raw_filename)

            upload_start = time.perf_counter()
            file_path = self.sharepoint.upload_stream_chunks(response, file_location, clean_filename)
            upload_duration = time.perf_counter() - upload_start
            return file_path, clean_filename, api_duration, upload_duration

        file_path, clean_filename, api_duration, upload_duration = self._sharepoint_call_with_retry(fetch_and_upload)

        total_duration = time.perf_counter() - t_start
        self.logger.info(
            f"[TIMING] [{contract_id} | {doc_id}] API: {api_duration:.2f}s | "
            f"Upload: {upload_duration:.2f}s | Total: {total_duration:.2f}s"
        )

        return {
            **self._safe_doc(doc), "file_location": file_location, "file_name": clean_filename,
            "contract_id": contract_id, "download_status": "Success",
            "file_path": f'{file_path}', "file_category": folder.strip("/").split("/")[-1],
            "api_duration_sec": round(api_duration, 2),
            "upload_duration_sec": round(upload_duration, 2),
            "total_duration_sec": round(total_duration, 2),
        }

    @staticmethod
    def _error_meta(doc, contract_id, folder):
        return {
            **ContractDocuments._safe_doc(doc),
            "file_location": "File Not Downloaded",
            "file_name": "Error occurred while downloading",
            "contract_id": contract_id,
            "download_status": "Error",
            "file_path": None,
            "file_category": folder.strip("/").split("/")[-1],
        }

    @staticmethod
    def _safe_doc(doc: dict) -> dict:
        clean = {}
        for k, v in doc.items():
            if isinstance(v, (list, dict)):
                clean[k] = json.dumps(v, ensure_ascii=False) if v else None
            else:
                clean[k] = v
        return clean

    @staticmethod
    def _atomic_replace_path(temp_path: Path, target_path: Path):
        """
        Atomically replace target_path with temp_path on the same filesystem.
        If replacement fails, the caller still has the original target file.
        """
        os.replace(temp_path, target_path)

    def _quarantine_corrupt_workbook(self, excel_path: Path) -> Path:
        """
        Move a corrupted XLSX out of the active filename so a clean workbook
        can be created without destroying the corrupt file for later review.
        """
        timestamp = time.strftime("%Y%m%d_%H%M%S")
        corrupt_path = excel_path.with_name(
            f"{excel_path.stem}_corrupt_{timestamp}{excel_path.suffix}"
        )

        # Extremely unlikely, but avoid overwriting an earlier quarantine
        # created within the same second.
        counter = 1
        while corrupt_path.exists():
            corrupt_path = excel_path.with_name(
                f"{excel_path.stem}_corrupt_{timestamp}_{counter}"
                f"{excel_path.suffix}"
            )
            counter += 1

        os.replace(excel_path, corrupt_path)
        return corrupt_path

    def _atomic_save_workbook(self, wb, excel_path: Path):
        """
        Save an openpyxl workbook to a temporary XLSX and atomically replace
        the destination only after the temporary workbook was fully written.

        If Python/Streamlit is interrupted during wb.save(), the previous
        valid destination workbook remains untouched.
        """
        temp_path = excel_path.with_name(
            f".{excel_path.stem}.{os.getpid()}.{threading.get_ident()}.tmp.xlsx"
        )

        try:
            wb.save(temp_path)
            self._atomic_replace_path(temp_path, excel_path)
        finally:
            if temp_path.exists():
                try:
                    temp_path.unlink()
                except OSError:
                    pass

    def export_to_excel(self, data, name):
        """
        Export a complete workbook using an atomic file replacement.
        """
        excel_path = Path(self.__data_folder) / f"{name}.xlsx"
        excel_path.parent.mkdir(parents=True, exist_ok=True)

        temp_path = excel_path.with_name(
            f".{excel_path.stem}.{os.getpid()}.{threading.get_ident()}.tmp.xlsx"
        )

        try:
            if isinstance(data, pd.DataFrame):
                data.to_excel(temp_path, index=False)
            else:
                pd.json_normalize(data).to_excel(temp_path, index=False)

            self._atomic_replace_path(temp_path, excel_path)
        finally:
            if temp_path.exists():
                try:
                    temp_path.unlink()
                except OSError:
                    pass

    def update_to_excel(self, data: list, excel_file: str,
                        sheet_name: str = "Sheet1",
                        field_mapping: dict | None = None):
        """
        Append rows to the metadata/error workbook safely.

        - Detects the specific BadZipFile condition produced by a corrupted
          XLSX.
        - Preserves the corrupt workbook by renaming it.
        - Creates a fresh workbook automatically.
        - Saves through a temporary XLSX and os.replace(), preventing a
          partially-written target workbook if the process is interrupted.
        """
        if not data:
            return

        field_mapping = field_mapping or {}

        renamed_data = [
            {
                field_mapping.get(k, k): (
                    json.dumps(v, ensure_ascii=False)
                    if isinstance(v, (list, dict)) and v
                    else (None if isinstance(v, (list, dict)) else v)
                )
                for k, v in row.items()
            }
            for row in data
        ]

        excel_path = Path(self.__data_folder) / f"{excel_file}.xlsx"
        excel_path.parent.mkdir(parents=True, exist_ok=True)

        wb = None

        try:
            if excel_path.exists():
                try:
                    wb = load_workbook(excel_path)
                except BadZipFile:
                    corrupt_path = self._quarantine_corrupt_workbook(excel_path)
                    self.logger.error(
                        f"Corrupted Excel workbook detected: {excel_path}. "
                        f"Moved the invalid file to {corrupt_path}. "
                        f"Creating a fresh workbook."
                    )
                    wb = Workbook()
            else:
                wb = Workbook()

            if sheet_name in wb.sheetnames:
                ws = wb[sheet_name]
            else:
                # A new Workbook starts with a default active sheet. Reuse it
                # when it is still blank instead of creating an unnecessary
                # extra sheet.
                active = wb.active
                if (
                    len(wb.sheetnames) == 1
                    and active.max_row == 1
                    and active.max_column == 1
                    and active["A1"].value is None
                ):
                    active.title = sheet_name
                    ws = active
                else:
                    ws = wb.create_sheet(sheet_name)

            if ws.max_row == 1 and ws["A1"].value is None:
                headers = []
                for row in renamed_data:
                    for key in row.keys():
                        if key not in headers:
                            headers.append(key)

                for col, header in enumerate(headers, start=1):
                    ws.cell(row=1, column=col, value=header)

            headers = [cell.value for cell in ws[1]]

            new_fields = list(dict.fromkeys(
                key
                for row in renamed_data
                for key in row.keys()
                if key not in headers
            ))

            for field in new_fields:
                headers.append(field)
                ws.cell(row=1, column=len(headers), value=field)

            for row in renamed_data:
                ws.append([row.get(header) for header in headers])

            self._atomic_save_workbook(wb, excel_path)

        finally:
            if wb is not None:
                try:
                    wb.close()
                except Exception:
                    pass

    def read_from_excel(self, excel_file: str, fields: list,
                        sheet_name: str | None = None) -> dict:
        excel_path = Path(self.__data_folder) / f"{excel_file}.xlsx"

        if not excel_path.exists():
            self.logger.warning(
                f"Excel file '{excel_path}' does not exist."
            )
            return {}

        wb = None
        try:
            try:
                wb = load_workbook(excel_path, data_only=True)
            except BadZipFile as e:
                self.logger.error(
                    f"Cannot read '{excel_path}': workbook is corrupted "
                    f"or is not a valid XLSX file ({e})."
                )
                return {}

            ws = wb[sheet_name] if sheet_name else wb.active

            headers = [cell.value for cell in ws[1]]
            header_index = {
                header: idx
                for idx, header in enumerate(headers)
                if header is not None
            }
            result = {field: [] for field in fields}

            for row in ws.iter_rows(min_row=2, values_only=True):
                for field in fields:
                    if field in header_index:
                        result[field].append(row[header_index[field]])

            return result
        finally:
            if wb is not None:
                try:
                    wb.close()
                except Exception:
                    pass

    def export_from_excel(self, excel_file: str,
                          sheet_name: str | None = None):
        excel_path = Path(self.__data_folder) / f"{excel_file}.xlsx"

        if not excel_path.exists():
            self.logger.warning(
                f"{excel_file} file does not exist in the data folder"
            )
            return None

        try:
            if sheet_name is None:
                return pd.read_excel(excel_path)
            return pd.read_excel(excel_path, sheet_name=sheet_name)
        except BadZipFile as e:
            self.logger.error(
                f"Cannot read '{excel_path}': workbook is corrupted "
                f"or is not a valid XLSX file ({e})."
            )
            return None

