from typing import Literal
import tempfile
import os
from pathlib import Path
from urllib.parse import quote
from dotenv import load_dotenv
from utils.phase_logger import PhaseLogger

import requests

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
    def __init__(self, mode:Literal["PROD", "TEST"], logger:PhaseLogger):
        self.tenant_id = required_env("SHAREPOINT_TENANT_ID")
        self.client_id = required_env("SHAREPOINT_CLIENT_ID")
        self.client_secret = required_env("SHAREPOINT_CLIENT_SECRET")
        self.site_hostname = required_env("SHAREPOINT_SITE_HOSTNAME")
        self.site_path = required_env("SHAREPOINT_SITE_PATH")

        self.__mode = mode
        self.logger = logger

        if mode == "PROD":
            self.library_name = required_env("REMOTE_FOLDER").strip("/").split("/", 1)[0]
            self.base_folder = required_env("SHAREPOINT_BASE_FOLDER")
        elif mode == "TEST":
            self.library_name = required_env("REMOTE_FOLDER_T").strip("/").split("/", 1)[0]
            self.base_folder = required_env("SHAREPOINT_BASE_FOLDER_T")
        else:
            self.logger.error(f"Invalid Run Mode: {mode}")

        # Initialize authentication and IDs
        self.access_token = None
        self.refresh_access_token()
        
        self.site_id = self.get_site_id()
        self.drive_id = self.get_drive_id()

    def refresh_access_token(self):
        """Fetches a fresh access token using client credentials."""
        self.logger.info("Fetching SharePoint access token...")
        url = f"https://login.microsoftonline.com/{self.tenant_id}/oauth2/v2.0/token"
        data = {
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "scope": "https://graph.microsoft.com/.default",
            "grant_type": "client_credentials",
        }
        response = requests.post(url, data=data, timeout=120)
        if not response.ok:
            raise RuntimeError(f"Token request failed: {response.status_code}\n{response.text}")
        
        self.access_token = response.json()["access_token"]

    def _execute_request(self, method, url, retry_on_401=True, **kwargs):
        """
        Wrapper around requests to handle API calls and automatically 
        refresh tokens on 401 Unauthorized errors.
        """
        headers = kwargs.pop("headers", {})
        headers["Authorization"] = f"Bearer {self.access_token}"
        
        response = requests.request(method, url, headers=headers, **kwargs)
        
        # Handle Token Expiration
        if response.status_code == 401 and retry_on_401:
            self.logger.info("Access token expired or unauthorized. Refreshing token and retrying...")
            self.refresh_access_token()
            # Retry the exact request once more with the new token
            return self._execute_request(method, url, retry_on_401=False, **kwargs)
            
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
        """
        Takes an active, streaming API response object and uploads its content safely to SharePoint.
        If Content-Length is missing, it dynamically spools the data to a temporary disk file 
        to calculate the size and handles files over 250MB seamlessly.
        """
        if api_response.raw.closed:
            raise RuntimeError("The provided API response stream is already closed.")

        remote_folder_location = remote_folder_location.strip("/")
        remote_file_path = f"{remote_folder_location}/{target_filename}".strip("/")
        content_length = api_response.headers.get("Content-Length")

        # -----------------------------------------------------------------
        # CASE 1: MISSING CONTENT-LENGTH (SPOOL TO TEMP FILE ON DISK)
        # -----------------------------------------------------------------
        if not content_length:
            # self.logger.info("No Content-Length found. Spooling API stream safely to disk...")
            
            # 1. Generate a secure, unique temporary filepath string
            fd, temp_str_path = tempfile.mkstemp()
            temp_file_path = Path(temp_str_path)
            
            try:
                # 2. Use os.fdopen to consume the file descriptor and write incoming blocks
                with os.fdopen(fd, "wb") as temp_file:
                    for chunk in api_response.iter_content(chunk_size=CHUNK_SIZE):
                        if chunk:
                            temp_file.write(chunk)
                
                # ---> AT THIS POINT: The 'with' context finishes and CLOSES the file,
                # completely releasing the Windows OS file lock.
                
                file_size = temp_file_path.stat().st_size
                # self.logger.info(f"Stream fully spooled and file lock released. Total size: {file_size} bytes.")

                # 3. Now this can be safely opened for reading on Windows with zero conflicts
                return self._execute_large_upload(temp_file_path, remote_file_path, file_size)

            finally:
                # Guaranteed cleanup of the local file from your system
                if temp_file_path.exists():
                    try:
                        os.unlink(temp_file_path)
                        # self.logger.info("Temporary spool file cleaned up successfully.")
                    except Exception as e:
                        self.logger.error(f"Warning: Could not remove temporary file {temp_file_path}: {e}")
        # -----------------------------------------------------------------
        # CASE 2: CONTENT-LENGTH EXISTS (DIRECT PASS-THROUGH)
        # -----------------------------------------------------------------
        else:
            file_size = int(content_length)
            
            # If the file size is known and under the 250MB threshold, do a fast direct PUT
            if file_size <= 250 * 1024 * 1024:
                # self.logger.info(f"Content-Length found ({file_size} bytes) under 250MB. Uploading via simple PUT...")
                url = f"{GRAPH_ROOT}/drives/{self.drive_id}/root:/{graph_path(remote_file_path)}:/content"
                
                response = self._execute_request("PUT", url, data=api_response.content, timeout=120)
                if not response.ok:
                    raise RuntimeError(f"SharePoint upload failed: {response.status_code}\n{response.text}")
                return response.json().get("webUrl", f"https://sharepoint-item-created/{remote_file_path}")
            
            # Otherwise, execute large block upload session directly from the network stream
            else:
                return self._execute_large_upload_from_stream(api_response, remote_file_path, file_size)

    def _execute_large_upload(self, local_path: Path, remote_file_path: str, file_size: int) -> str:
        """Helper method to execute an upload session from a spooled temporary file."""
        session_url = f"{GRAPH_ROOT}/drives/{self.drive_id}/root:/{graph_path(remote_file_path)}:/createUploadSession"
        session_payload = {"item": {"@microsoft.graph.conflictBehavior": "replace"}}
        
        session_resp = self._execute_request("POST", session_url, json=session_payload, timeout=120)
        if not session_resp.ok:
            raise RuntimeError(f"SharePoint session setup failed: {session_resp.status_code}\n{session_resp.text}")

        upload_url = session_resp.json()["uploadUrl"]
        start = 0

        with local_path.open("rb") as file_obj:
            while start < file_size:
                chunk = file_obj.read(CHUNK_SIZE)
                end = start + len(chunk) - 1

                headers = {
                    "Content-Length": str(len(chunk)),
                    "Content-Range": f"bytes {start}-{end}/{file_size}",
                }

                chunk_response = requests.put(upload_url, headers=headers, data=chunk, timeout=120)
                if chunk_response.status_code not in (200, 201, 202):
                    raise RuntimeError(f"Chunk upload failed at byte {start}: {chunk_response.status_code}")

                start = end + 1

        # self.logger.info(f"Large chunk upload completed successfully.")
        return chunk_response.json().get("webUrl", f"https://sharepoint-item-created/{remote_file_path}")

    def _execute_large_upload_from_stream(self, api_response: requests.Response, remote_file_path: str, file_size: int) -> str:
        """Helper method to execute an upload session directly from a network stream."""
        session_url = f"{GRAPH_ROOT}/drives/{self.drive_id}/root:/{graph_path(remote_file_path)}:/createUploadSession"
        session_payload = {"item": {"@microsoft.graph.conflictBehavior": "replace"}}
        
        session_resp = self._execute_request("POST", session_url, json=session_payload, timeout=120)
        if not session_resp.ok:
            raise RuntimeError(f"SharePoint session setup failed: {session_resp.status_code}\n{session_resp.text}")

        upload_url = session_resp.json()["uploadUrl"]
        start = 0

        for chunk in api_response.iter_content(chunk_size=CHUNK_SIZE):
            if not chunk:
                continue
            end = start + len(chunk) - 1
            headers = {
                "Content-Length": str(len(chunk)),
                "Content-Range": f"bytes {start}-{end}/{file_size}",
            }
            chunk_response = requests.put(upload_url, headers=headers, data=chunk, timeout=120)
            if chunk_response.status_code not in (200, 201, 202):
                raise RuntimeError(f"Chunk upload failed at byte {start}: {chunk_response.status_code}")
            start = end + 1

        return chunk_response.json().get("webUrl", f"https://sharepoint-item-created/{remote_file_path}")