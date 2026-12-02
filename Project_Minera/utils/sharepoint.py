import io
import tempfile
import os
import time
from pathlib import Path
from urllib.parse import quote
from dotenv import load_dotenv
from utils.phase_logger import PhaseLogger

import requests
import random

load_dotenv(dotenv_path=f"./utils/.env.sharepoint")

GRAPH_ROOT = "https://graph.microsoft.com/v1.0"
CHUNK_SIZE = 10 * 1024 * 1024  # 10MB chunks for large files

def required_env(name):
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing required value in .env: {name}")
    
    return value


def graph_path(path):
    return quote(path.strip("/"), safe="/")


class SharePointClient:
    def __init__(self, logger:PhaseLogger):
        self.tenant_id = required_env("SHAREPOINT_TENANT_ID")
        self.client_id = required_env("SHAREPOINT_CLIENT_ID")
        self.client_secret = required_env("SHAREPOINT_CLIENT_SECRET")
        self.site_hostname = required_env("SHAREPOINT_SITE_HOSTNAME")
        self.site_path = required_env("SHAREPOINT_SITE_PATH")
        self.library_name = required_env("REMOTE_FOLDER").strip("/").split("/", 1)[0]
        self.base_folder = required_env("SHAREPOINT_BASE_FOLDER")
        self.logger = logger

        # Initialize authentication and IDs
        self.access_token = None
        self.refresh_access_token()
        
        self.site_id = self.get_site_id()
        self.drive_id = self.get_drive_id()

    def refresh_access_token(self):
        """Fetch a fresh access token, retrying transient auth-endpoint failures."""
        self.logger.info("Fetching SharePoint access token...")
        url = f"https://login.microsoftonline.com/{self.tenant_id}/oauth2/v2.0/token"
        data = {
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "scope": "https://graph.microsoft.com/.default",
            "grant_type": "client_credentials",
        }

        max_retries = int(os.getenv("SHAREPOINT_TOKEN_MAX_RETRIES", "5"))
        fallback_base = float(os.getenv("SHAREPOINT_RETRY_BASE_SECONDS", "5"))
        fallback_cap = float(os.getenv("SHAREPOINT_RETRY_MAX_SECONDS", "300"))

        for attempt in range(1, max_retries + 1):
            try:
                response = requests.post(url, data=data, timeout=120)
            except (requests.exceptions.ConnectionError,
                    requests.exceptions.Timeout,
                    requests.exceptions.ChunkedEncodingError) as e:
                if attempt >= max_retries:
                    raise
                wait = min(2 ** attempt, 60) + random.uniform(0, 1)
                self.logger.warning(
                    f"SharePoint token network error ({type(e).__name__}: {str(e)[:160]}). "
                    f"Retrying in {wait:.1f}s (attempt {attempt}/{max_retries})..."
                )
                time.sleep(wait)
                continue

            if response.status_code == 429:
                retry_after = response.headers.get("Retry-After")
                try:
                    wait = max(0.0, float(retry_after)) if retry_after is not None else min(
                        fallback_base * (2 ** (attempt - 1)), fallback_cap
                    )
                except (TypeError, ValueError):
                    wait = min(fallback_base * (2 ** (attempt - 1)), fallback_cap)
                self.logger.warning(
                    f"SharePoint token endpoint returned 429. Waiting {wait:.1f}s before retry "
                    f"({attempt}/{max_retries})..."
                )
                if attempt >= max_retries:
                    raise RuntimeError(
                        f"Token request rate limited after {max_retries} attempts: "
                        f"{response.text}"
                    )
                time.sleep(wait)
                continue

            if response.status_code in (408, 500, 502, 503, 504):
                if attempt >= max_retries:
                    response.raise_for_status()
                wait = min(2 ** attempt, 60) + random.uniform(0, 1)
                self.logger.warning(
                    f"SharePoint token endpoint returned HTTP {response.status_code}. "
                    f"Retrying in {wait:.1f}s (attempt {attempt}/{max_retries})..."
                )
                time.sleep(wait)
                continue

            if not response.ok:
                raise RuntimeError(f"Token request failed: {response.status_code}\n{response.text}")

            self.access_token = response.json()["access_token"]
            return

        raise RuntimeError("SharePoint access-token request exhausted its retry attempts.")

    def _execute_request(self, method, url, retry_on_401=True, **kwargs):
        """Execute a Microsoft Graph request with resilient transient retries.

        401 refreshes the client-credential token. 429 honours Retry-After
        when supplied; if it is absent/invalid, an exponential fallback is
        used. Network resets, timeouts and 5xx responses are retried too.
        """
        headers = kwargs.pop("headers", {})
        headers = dict(headers)
        headers["Authorization"] = f"Bearer {self.access_token}"

        max_transient_retries = int(os.getenv("SHAREPOINT_MAX_RETRIES", "5"))
        fallback_base = float(os.getenv("SHAREPOINT_RETRY_BASE_SECONDS", "5"))
        fallback_cap = float(os.getenv("SHAREPOINT_RETRY_MAX_SECONDS", "300"))
        transient_attempts = 0
        rate_limit_attempts = 0
        auth_attempts = 0

        while True:
            try:
                response = requests.request(method, url, headers=headers, **kwargs)
            except (requests.exceptions.ConnectionError,
                    requests.exceptions.Timeout,
                    requests.exceptions.ChunkedEncodingError,
                    requests.exceptions.ContentDecodingError) as e:
                transient_attempts += 1
                if transient_attempts > max_transient_retries:
                    raise
                backoff = min(2 ** transient_attempts, 60) + random.uniform(0, 1)
                self.logger.warning(
                    f"SharePoint network error ({type(e).__name__}: {str(e)[:160]}). "
                    f"Retrying in {backoff:.1f}s "
                    f"(attempt {transient_attempts}/{max_transient_retries})..."
                )
                time.sleep(backoff)
                continue

            if response.status_code == 401 and retry_on_401:
                auth_attempts += 1
                if auth_attempts > 1:
                    return response
                self.logger.info(
                    "Access token expired or unauthorized. Refreshing token and retrying..."
                )
                self.refresh_access_token()
                headers["Authorization"] = f"Bearer {self.access_token}"
                continue

            if response.status_code == 429:
                rate_limit_attempts += 1
                retry_after = response.headers.get("Retry-After")
                if retry_after is not None:
                    try:
                        wait_seconds = max(0.0, float(retry_after))
                        source = "Retry-After"
                    except (TypeError, ValueError):
                        wait_seconds = min(
                            fallback_base * (2 ** (rate_limit_attempts - 1)),
                            fallback_cap,
                        )
                        source = "exponential fallback (invalid Retry-After)"
                else:
                    wait_seconds = min(
                        fallback_base * (2 ** (rate_limit_attempts - 1)),
                        fallback_cap,
                    )
                    source = "exponential fallback (no Retry-After)"

                self.logger.warning(
                    f"SharePoint 429 rate limited. Waiting {wait_seconds:.1f}s "
                    f"using {source}; retry {rate_limit_attempts}."
                )
                time.sleep(wait_seconds)
                continue

            if response.status_code in (408, 500, 502, 503, 504):
                transient_attempts += 1
                if transient_attempts > max_transient_retries:
                    response.raise_for_status()
                backoff = min(2 ** transient_attempts, 60) + random.uniform(0, 1)
                self.logger.warning(
                    f"SharePoint HTTP {response.status_code}. Retrying in {backoff:.1f}s "
                    f"(attempt {transient_attempts}/{max_transient_retries})..."
                )
                time.sleep(backoff)
                continue

            return response

    def get_site_id(self):
        url = f"{GRAPH_ROOT}/sites/{self.site_hostname}:{self.site_path}"
        response = self._execute_request("GET", url)
        if not response.ok:
            raise RuntimeError(f"Site lookup failed: {response.status_code}\n{response.text}")
        return response.json()["id"]

    def get_drive_id(self):
        url = f"{GRAPH_ROOT}/sites/{self.site_id}/drives"
        response = self._execute_request("GET", url)
        if not response.ok:
            raise RuntimeError(f"Drive lookup failed: {response.status_code}\n{response.text}")

        drives = response.json().get("value", [])
        for drive in drives:
            if drive.get("name", "").lower() == self.library_name.lower():
                return drive["id"]
        
        raise RuntimeError(f"Could not find document library: {self.library_name}")

    def create_folder(self, folder_name_or_path:str) -> str:
        """
        Creates a folder under a given base location.
        Returns the clean, relative remote path of the newly created folder.
        """
        full_target_path = f"{self.base_folder.strip("/")}/{folder_name_or_path.strip("/")}"
        parts = full_target_path.rsplit("/", 1)
        graph_target_subfolder = parts[0] if len(parts) > 1 else ""
        
        if graph_target_subfolder:
            url = f"{GRAPH_ROOT}/drives/{self.drive_id}/root:/{graph_path(graph_target_subfolder)}:/children"
        else:
            url = f"{GRAPH_ROOT}/drives/{self.drive_id}/root/children"

        payload = {
            "name": Path(full_target_path).name,
            "folder": {},
            "@microsoft.graph.conflictBehavior": "replace" # Overwrites/re-uses if it already exists
        }

        response = self._execute_request("POST", url, json=payload, timeout=120)
        if not response.ok:
            raise RuntimeError(f"Failed to create folder '{folder_name_or_path}': {response.status_code}\n{response.text}")

        
        # self.logger.info(f"Folder ready at: {full_target_path}")
        return full_target_path

    def upload_stream_chunks(self, api_response: requests.Response, remote_folder_location: str, target_filename: str) -> str:
        """Upload an Ariba response to SharePoint using a stable local source.

        The Ariba response is first spooled to a temporary file. This is
        deliberate: a SharePoint retry must not depend on an already-consumed
        Ariba HTTP stream. Large uploads then use a resumable Graph upload
        session; smaller files use a retryable simple PUT from the stable local
        bytes.
        """
        if api_response.raw.closed:
            raise RuntimeError("The provided API response stream is already closed.")

        remote_folder_location = remote_folder_location.strip("/")
        remote_file_path = f"{remote_folder_location}/{target_filename}".strip("/")

        fd, temp_str_path = tempfile.mkstemp(prefix="ariba_sp_", suffix=".tmp")
        temp_file_path = Path(temp_str_path)

        try:
            with os.fdopen(fd, "wb") as temp_file:
                for chunk in api_response.iter_content(chunk_size=CHUNK_SIZE):
                    if chunk:
                        temp_file.write(chunk)

            file_size = temp_file_path.stat().st_size
            self.logger.info(
                f"SharePoint upload source spooled locally: {target_filename} "
                f"({file_size:,} bytes)."
            )

            if file_size <= 250 * 1024 * 1024:
                # Read from disk only after the Ariba stream is complete.
                # bytes are reusable by _execute_request's network retries.
                data = temp_file_path.read_bytes()
                url = f"{GRAPH_ROOT}/drives/{self.drive_id}/root:/{graph_path(remote_file_path)}:/content"
                response = self._execute_request("PUT", url, data=data, timeout=120)
                if not response.ok:
                    raise RuntimeError(
                        f"SharePoint upload failed: {response.status_code}\n{response.text}"
                    )
                return response.json().get(
                    "webUrl", f"https://sharepoint-item-created/{remote_file_path}"
                )

            return self._execute_large_upload(temp_file_path, remote_file_path, file_size)

        finally:
            if temp_file_path.exists():
                try:
                    temp_file_path.unlink()
                except Exception as e:
                    self.logger.error(
                        f"Warning: Could not remove temporary file {temp_file_path}: {e}"
                    )

    def _put_upload_chunk_with_retry(self, upload_url: str, headers: dict, data: bytes, start: int):
        """Upload one Graph upload-session chunk with retry/recovery.

        The current chunk remains in memory while retries happen, so a
        Connection aborted/reset does not lose the already-read chunk.
        """
        max_retries = int(os.getenv("SHAREPOINT_CHUNK_MAX_RETRIES", "5"))
        fallback_base = float(os.getenv("SHAREPOINT_RETRY_BASE_SECONDS", "5"))
        fallback_cap = float(os.getenv("SHAREPOINT_RETRY_MAX_SECONDS", "300"))
        rate_limit_attempts = 0
        transient_attempts = 0

        for attempt in range(1, max_retries + 1):
            try:
                response = requests.put(
                    upload_url,
                    headers=headers,
                    data=data,
                    timeout=120,
                )
            except (requests.exceptions.ConnectionError,
                    requests.exceptions.Timeout,
                    requests.exceptions.ChunkedEncodingError,
                    requests.exceptions.ContentDecodingError) as e:
                transient_attempts += 1
                if attempt >= max_retries:
                    raise
                backoff = min(2 ** transient_attempts, 60) + random.uniform(0, 1)
                self.logger.warning(
                    f"SharePoint chunk network error at byte {start} "
                    f"({type(e).__name__}: {str(e)[:140]}). Retrying in {backoff:.1f}s "
                    f"(attempt {attempt}/{max_retries})..."
                )
                time.sleep(backoff)
                continue

            if response.status_code in (200, 201, 202):
                return response

            if response.status_code == 429:
                rate_limit_attempts += 1
                retry_after = response.headers.get("Retry-After")
                if retry_after is not None:
                    try:
                        wait_seconds = max(0.0, float(retry_after))
                        source = "Retry-After"
                    except (TypeError, ValueError):
                        wait_seconds = min(
                            fallback_base * (2 ** (rate_limit_attempts - 1)),
                            fallback_cap,
                        )
                        source = "exponential fallback (invalid Retry-After)"
                else:
                    wait_seconds = min(
                        fallback_base * (2 ** (rate_limit_attempts - 1)),
                        fallback_cap,
                    )
                    source = "exponential fallback (no Retry-After)"
                self.logger.warning(
                    f"SharePoint chunk 429 at byte {start}. Waiting {wait_seconds:.1f}s "
                    f"using {source}; retry {rate_limit_attempts}."
                )
                time.sleep(wait_seconds)
                continue

            if response.status_code in (408, 500, 502, 503, 504):
                transient_attempts += 1
                if attempt >= max_retries:
                    raise RuntimeError(
                        f"Chunk upload failed at byte {start}: "
                        f"HTTP {response.status_code} after {max_retries} attempts\n{response.text}"
                    )
                backoff = min(2 ** transient_attempts, 60) + random.uniform(0, 1)
                self.logger.warning(
                    f"SharePoint chunk HTTP {response.status_code} at byte {start}. "
                    f"Retrying in {backoff:.1f}s (attempt {attempt}/{max_retries})..."
                )
                time.sleep(backoff)
                continue

            raise RuntimeError(
                f"Chunk upload failed at byte {start}: {response.status_code}\n{response.text}"
            )

        raise RuntimeError(f"Chunk upload failed at byte {start} after {max_retries} attempts.")

    def _create_upload_session(self, remote_file_path: str):
        """Create a Graph upload session, explicitly handling active-session 409s."""
        session_url = (
            f"{GRAPH_ROOT}/drives/{self.drive_id}/root:/{graph_path(remote_file_path)}:/createUploadSession"
        )
        payload = {"item": {"@microsoft.graph.conflictBehavior": "replace"}}
        max_attempts = int(os.getenv("SHAREPOINT_SESSION_MAX_RETRIES", "4"))
        active_wait = float(os.getenv("SHAREPOINT_ACTIVE_SESSION_WAIT_SECONDS", "15"))

        for attempt in range(1, max_attempts + 1):
            response = self._execute_request("POST", session_url, json=payload, timeout=120)
            if response.ok:
                body = response.json()
                upload_url = body.get("uploadUrl")
                if not upload_url:
                    raise RuntimeError("SharePoint upload session response did not contain uploadUrl.")
                return upload_url

            body_text = response.text or ""
            if response.status_code == 409 and (
                "nameAlreadyExists" in body_text
                or "currently being uploaded" in body_text
                or "already being uploaded" in body_text
            ):
                if attempt >= max_attempts:
                    raise RuntimeError(
                        "SharePoint upload session is still active for "
                        f"'{remote_file_path}' after {max_attempts} attempts. "
                        "The previous session must finish/expire before a new session can be created."
                    )
                wait = min(active_wait * (2 ** (attempt - 1)), 120)
                self.logger.warning(
                    f"SharePoint reports an active upload session for '{remote_file_path}' "
                    f"(HTTP 409). Waiting {wait:.1f}s before creating the session again "
                    f"(attempt {attempt}/{max_attempts})."
                )
                time.sleep(wait)
                continue

            raise RuntimeError(
                f"SharePoint session setup failed: {response.status_code}\n{body_text}"
            )

        raise RuntimeError(f"Unable to create SharePoint upload session for '{remote_file_path}'.")

    def _get_upload_session_status(self, upload_url: str):
        """Return the Graph upload-session status without adding Authorization."""
        max_retries = int(os.getenv("SHAREPOINT_SESSION_STATUS_RETRIES", "3"))
        for attempt in range(1, max_retries + 1):
            try:
                response = requests.get(upload_url, timeout=60)
            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
                if attempt >= max_retries:
                    raise
                wait = min(2 ** attempt, 30) + random.uniform(0, 1)
                self.logger.warning(
                    f"SharePoint upload-session status check failed ({type(e).__name__}). "
                    f"Retrying in {wait:.1f}s..."
                )
                time.sleep(wait)
                continue

            if response.status_code == 404:
                return None
            if response.status_code != 200:
                raise RuntimeError(
                    f"SharePoint upload-session status check failed: "
                    f"HTTP {response.status_code}\n{response.text}"
                )
            return response.json()
        return None

    @staticmethod
    def _next_expected_start(status_body, file_size: int):
        ranges = (status_body or {}).get("nextExpectedRanges") or []
        if not ranges:
            return None
        starts = []
        for value in ranges:
            try:
                starts.append(int(str(value).split("-", 1)[0]))
            except (TypeError, ValueError):
                continue
        if not starts:
            return None
        return min(max(0, start) for start in starts if start < file_size) if any(start < file_size for start in starts) else file_size

    def _execute_large_upload(self, local_path: Path, remote_file_path: str, file_size: int) -> str:
        """Upload a local file through a resumable Microsoft Graph session."""
        upload_url = self._create_upload_session(remote_file_path)
        start = 0
        last_response = None

        while start < file_size:
            with local_path.open("rb") as file_obj:
                file_obj.seek(start)
                chunk = file_obj.read(CHUNK_SIZE)

            if not chunk:
                raise RuntimeError(
                    f"Unable to read upload data at byte {start} for '{remote_file_path}'."
                )

            end = start + len(chunk) - 1
            headers = {
                "Content-Length": str(len(chunk)),
                "Content-Range": f"bytes {start}-{end}/{file_size}",
            }

            try:
                last_response = self._put_upload_chunk_with_retry(
                    upload_url, headers, chunk, start
                )
                start = end + 1
                continue
            except Exception as upload_error:
                # The connection may have failed after Microsoft Graph
                # accepted the bytes. Never blindly create a second session.
                # Ask the existing session what range is still missing.
                self.logger.warning(
                    f"SharePoint chunk upload at byte {start} failed after retries: "
                    f"{upload_error}. Checking the existing upload session before retrying."
                )
                status = self._get_upload_session_status(upload_url)
                if status is None:
                    # Graph returns 404 when the session no longer exists.
                    # Start over from a fresh session using the stable local file.
                    self.logger.warning(
                        f"SharePoint upload session for '{remote_file_path}' no longer exists. "
                        "Creating a new session and restarting the upload from byte 0."
                    )
                    upload_url = self._create_upload_session(remote_file_path)
                    start = 0
                    continue

                next_start = self._next_expected_start(status, file_size)
                if next_start is None:
                    raise

                if next_start > start:
                    self.logger.info(
                        f"SharePoint upload session already has bytes through {next_start - 1}; "
                        f"resuming at byte {next_start}."
                    )
                    start = next_start
                    continue

                # The server still expects the same chunk. Keep the existing
                # session and retry that exact range with the next outer loop.
                self.logger.info(
                    f"SharePoint upload session still expects byte {start}; "
                    "retrying the same chunk on the existing session."
                )

        if last_response is not None:
            try:
                return last_response.json().get(
                    "webUrl", f"https://sharepoint-item-created/{remote_file_path}"
                )
            except ValueError:
                pass

        # The final Graph response normally contains the created item. If the
        # response body is unexpectedly empty, return the same fallback used
        # by the previous implementation.
        return f"https://sharepoint-item-created/{remote_file_path}"

    def _execute_large_upload_from_stream(self, api_response: requests.Response, remote_file_path: str, file_size: int) -> str:
        """Backward-compatible stream entry point; spool then use resumable upload."""
        fd, temp_str_path = tempfile.mkstemp(prefix="ariba_sp_", suffix=".tmp")
        temp_file_path = Path(temp_str_path)
        try:
            with os.fdopen(fd, "wb") as temp_file:
                for chunk in api_response.iter_content(chunk_size=CHUNK_SIZE):
                    if chunk:
                        temp_file.write(chunk)
            actual_size = temp_file_path.stat().st_size
            if actual_size != file_size:
                raise RuntimeError(
                    f"SharePoint source size changed while spooling: expected {file_size}, "
                    f"received {actual_size}."
                )
            return self._execute_large_upload(temp_file_path, remote_file_path, actual_size)
        finally:
            if temp_file_path.exists():
                try:
                    temp_file_path.unlink()
                except OSError:
                    pass

