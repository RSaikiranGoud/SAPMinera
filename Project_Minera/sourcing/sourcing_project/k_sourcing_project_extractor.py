import os
import sys
import time
import requests
from dotenv import load_dotenv
import pandas as pd
from datetime import datetime, timedelta
from utils.sharepoint import SharePointClient
from utils.phase_logger import PhaseLogger
from typing import Literal
import json

load_dotenv(dotenv_path=f"./sourcing/sourcing_project/.env.sourcingproject")

# ==============================================================================
# 🎛️ CONFIGURATION SWITCHBOARD (PROD vs TEST)
# ==============================================================================

ENV_CONFIGS = {
    "TEST": {
        "REALM":         os.getenv("REALM_T"),
        "API_KEY":       os.getenv("SP_API_KEY_T"),
        "CLIENT_ID":     os.getenv("SP_CLIENT_ID_T"),
        "CLIENT_SECRET": os.getenv("SP_CLIENT_SECRET_T"),
        "BASE_URL":      "https://openapi.ariba.com/api",
        "USER":          os.getenv("ARIBA_USER"),
        "PW_ADAPTER":    os.getenv("ARIBA_PASSWORD")
    },
    "PROD": {
        "REALM":         os.getenv("REALM"),
        "API_KEY":       os.getenv("SP_API_KEY"),
        "CLIENT_ID":     os.getenv("SP_CLIENT_ID"),
        "CLIENT_SECRET": os.getenv("SP_CLIENT_SECRET"),
        "BASE_URL":      "https://openapi.ariba.com/api",
        "USER":          os.getenv("ARIBA_USER"),
        "PW_ADAPTER":    os.getenv("ARIBA_PASSWORD")
    }
}

BASE_OUTPUT_DIR = "./sourcing/sourcing_project/sourcing_project_downloads"

# ==============================================================================
# 📋 LOGGING UTILITY
# ==============================================================================
DATA_FOLDER = "./sourcing/sourcing_project/data/"

# ==============================================================================
# 🚀 ARIBA SOURCING DATA EXTRACTOR
# ==============================================================================
class AribaSourcingExtractor:

    def __init__(self, mode:Literal["TEST", "PROD"], test_run:bool, logger: PhaseLogger):
        self.cfg = ENV_CONFIGS[mode]
        self.__mode = mode
        self.__test_run = test_run
        self.logger = logger
        self._token = None
        self._token_expires_at = 0

        self.logger.header("Sourcing Project Class Object Created")
        self.logger.meta(f"Run Mode: {self.__mode}")
        self.logger.meta(f"Test Run: {self.__test_run}")

    def get_access_token(self) -> str:
        now = time.time()
        if self._token and now < (self._token_expires_at - 60):
            return self._token
        
        self.logger.log("AUTH", f"Requesting Sourcing OAuth token for Environment: {self.__mode}...")
        resp = requests.post(
            f"https://api.ariba.com/v2/oauth/token",
            auth=(self.cfg['CLIENT_ID'], self.cfg['CLIENT_SECRET']),
            data={"grant_type": "client_credentials"},
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=15,
        )
        resp.raise_for_status()
        td = resp.json()
        self._token = td["access_token"]
        self._token_expires_at = now + td.get("expires_in", 1440)
        self.logger.log("AUTH", f"Sourcing OAuth Token Cache Refreshed (TTL={td.get('expires_in', 1440)}s)")
        return self._token

    def clean_folder_name(self, name: str) -> str:
        """Removes illegal OS directory characters like \, /, :, *, ?, <, >, |"""
        return "".join(c for c in name if c not in r'\/:*?"<>|').strip()

    def build_local_path(self, doc_item: dict, base_download_dir: str) -> str:
        """
        Parses parentIdsTitlesMap hierarchy to compute deep structural folder layouts dynamically.
        Bypasses project tracking identifiers to match target workspace UI layouts cleanly.
        """
        path_segments = []
        parent_map = doc_item.get("parentIdsTitlesMap", [])
        
        for segment in reversed(parent_map):
            folder_name = segment.get("value")
            
            # Skip systemic root Ariba project structure markers
            if folder_name and (folder_name.startswith("60000006") or "Enmienda" in folder_name):
                continue
                
            if folder_name:
                cleaned_segment = self.clean_folder_name(folder_name)
                if cleaned_segment and cleaned_segment not in path_segments:
                    path_segments.append(cleaned_segment)
                    
        return os.path.join(base_download_dir, *path_segments)

    def _execute_api_call_with_retry(self, url: str, params: dict, context_tag: str) -> dict:
        """Defensive wrapper loop that manages throttling rules (429) and network drops."""
        max_retries = 4
        retry_count = 0
        backoff_delay = 4
        
        while retry_count < max_retries:
            try:
                token = self.get_access_token()
                headers = {
                    "Authorization": f"Bearer {token}",
                    "apikey":        self.cfg["API_KEY"],
                    "Accept":        "application/json",
                    "Content-Type":  "application/json"
                }
                
                response = requests.get(url, headers=headers, params=params, timeout=90)

                if response.status_code == 200:
                    return response.json()
                elif response.status_code == 400:
                    self.logger.log(context_tag, "   -> Received HTTP 400 (Resource unconfigured/empty payload skipped).")
                    return {}
                elif response.status_code == 429:
                    retry_count += 1
                    self.logger.log("RATE_LIMIT", f"   -> ⚠️ 429 Rate Limit for {context_tag}. Retry {retry_count}/{max_retries}. Pausing {backoff_delay}s...")
                    time.sleep(backoff_delay)
                    backoff_delay *= 2
                elif response.status_code == 401:
                    self.logger.log("AUTH", "   -> Stale token (HTTP 401). Invalidating cache window...")
                    self._token = None
                    retry_count += 1
                    time.sleep(1)
                else:
                    self.logger.log("ERROR", f"   -> Failed with unexpected HTTP {response.status_code} for {context_tag}")
                    return None

            except (requests.exceptions.ConnectionError, ConnectionResetError) as ce:
                retry_count += 1
                self.logger.log("CONN_DROP", f"   -> 🔌 Connection dropped for {context_tag} ({retry_count}/{max_retries}). Retrying in {backoff_delay}s...")
                time.sleep(backoff_delay)
                backoff_delay *= 2
            except requests.exceptions.Timeout:
                retry_count += 1
                self.logger.log("TIMEOUT", f"   -> ⏱️ Timeout for {context_tag} ({retry_count}/{max_retries}). Retrying...")
                time.sleep(5)
            except Exception as e:
                self.logger.log("CRITICAL", f"   -> Unhandled failure mapping {context_tag}: {e}")
                return None

        self.logger.log("ERROR", f"   -> ❌ Max retries completely exhausted for {context_tag}")
        return None

    def fetch_project_list(self) -> list:
        url = f"{self.cfg['BASE_URL']}/sourcing-project-management/v2/prod/projects"
        all_projects = []
        current_skip = 0
        page_size = 400
        has_more = True
        page_idx = 0

        base_params = {
            "realm":           self.cfg["REALM"],
            "user":            self.cfg["USER"],
            "passwordAdapter": self.cfg["PW_ADAPTER"],
            "$count":          "True",
            "$filter":         "createDateFrom gt 0 and createDateTo lt 1893456000000",
            "$top":            page_size
        }

        while has_more:
            page_idx += 1
            self.logger.log("LIST_FETCH", f"Fetching Sourcing Projects Page {page_idx} (Skip={current_skip})...")
            
            params = base_params.copy()
            params["$skip"] = current_skip
            
            data = self._execute_api_call_with_retry(url, params, f"ProjectPage_{page_idx}")
            if not data or "payload" not in data:
                self.logger.log("LIST_FETCH", "No payload returned or terminal endpoint iteration achieved.")
                break
                
            payload_slice = data.get("payload", [])
            if not payload_slice:
                self.logger.log("LIST_FETCH", "No payload returned or terminal endpoint iteration achieved.")
                break
                
            all_projects.extend(payload_slice)
            self.logger.log("LIST_FETCH", f"   -> Appended {len(payload_slice)} records (Total Master Count = {len(all_projects)})")
            
            current_skip += page_size
            time.sleep(0.5)
            
        return all_projects

    def download_file_content(self, project_id: str, document_id: str, file_title:str, folder_path: str, sharepoint:SharePointClient) -> bool:
        """Hits binary payload stream endpoint sequentially with chunk preservation strategies."""
        url = f"{self.cfg['BASE_URL']}/sourcing-project-management/v2/prod/projects/{project_id}/documents/{document_id}/content"
        params = {
            "realm":           self.cfg["REALM"],
            "user":            self.cfg["USER"],
            "passwordAdapter": self.cfg["PW_ADAPTER"]
        }

        max_retries = 3
        retry_count = 0
        backoff_delay = 4

        while retry_count < max_retries:
            try:
                token = self.get_access_token()
                headers = {
                    "Authorization": f"Bearer {token}",
                    "apikey":        self.cfg["API_KEY"],
                    "Accept":        "*/*"
                }
                
                response = requests.get(url, headers=headers, params=params, timeout=120, stream=True)

                if response.status_code == 200:
                    # with open(target_full_path, "wb") as f:
                    #     for chunk in response.iter_content(chunk_size=8192):
                    #         if chunk:
                    #             f.write(chunk)
                    full_fill_destination = sharepoint.upload_stream_chunks(response, folder_path, file_title)
                    return True, full_fill_destination
                elif response.status_code == 429:
                    retry_count += 1
                    self.logger.log("RATE_LIMIT", f"   -> 429 limit on file download. Retrying in {backoff_delay}s...")
                    time.sleep(backoff_delay)
                    backoff_delay *= 2
                else:
                    self.logger.log("ERROR", f"   -> Content API download failed for document {document_id}: HTTP {response.status_code}")
                    return False, ""
            except (requests.exceptions.ConnectionError, ConnectionResetError):
                retry_count += 1
                self.logger.log("CONN_DROP", f"   -> Stream connection drop. Retry {retry_count} in {backoff_delay}s...")
                time.sleep(backoff_delay)
                backoff_delay *= 2
            except Exception as e:
                self.logger.log("CRITICAL", f"   -> Content API exception processing document {document_id}: {e}")
                return False, ""
        return False, ""

    def fetch_all_deep_metadata(self, project_ids: list, required_data:list[str] = ["metadata", "tasks", "teams", "history", "documents"]):
        meta_list, task_list, team_list, history_list, doc_list = [], [], [], [], []
        file_registry_records = []  # For our file summary metrics file
        failed_ids = []
        required_data = [item.lower().strip() for item in required_data]
        sharepoint = SharePointClient(self.__mode, self.logger)
        
        total_runs = len(project_ids)
        base_url = f"{self.cfg['BASE_URL']}/sourcing-project-management/v2/prod/projects"
        
        base_params = {
            "realm":           self.cfg["REALM"],
            "user":            self.cfg["USER"],
            "passwordAdapter": self.cfg["PW_ADAPTER"]
        }

        for idx, pid in enumerate(project_ids, start=1):
            self.logger.log("METADATA", f"[{idx}/{total_runs}] Processing Dependent Profiles for: {pid}")
            sub_failed = False

            # --- SUB-CALL 1: PROJECT DETAILS (SOURCING METADATA) ---
            if "metadata" in required_data:
                det_url = f"{base_url}/{pid}"
                det_data = self._execute_api_call_with_retry(det_url, base_params, f"Details_{pid}")
                if det_data:
                    meta_list.append(det_data)
                elif det_data is None:
                    sub_failed = True

            # --- SUB-CALL 2: TASKS ---
            if "tasks" in required_data:
                task_url = f"{base_url}/{pid}/tasks"
                task_data = self._execute_api_call_with_retry(task_url, base_params, f"Tasks_{pid}")
                if task_data and "payload" in task_data:
                    for t in task_data["payload"]:
                        t["parent_project_id"] = pid
                        task_list.append(t)

            # --- SUB-CALL 3: TEAMS ---
            if "teams" in required_data:
                team_params = base_params.copy()
                team_params["$top"] = 100
                team_url = f"{base_url}/{pid}/teams"
                team_data = self._execute_api_call_with_retry(team_url, team_params, f"Teams_{pid}")
                if team_data and "payload" in team_data:
                    for t in team_data["payload"]:
                        t["parent_project_id"] = pid
                        team_list.append(t)

            # --- SUB-CALL 4: HISTORY RECORDS ---
            if "history" in required_data:
                hist_params = base_params.copy()
                hist_params["$top"] = 100
                hist_url = f"{base_url}/{pid}/historyRecords"
                hist_data = self._execute_api_call_with_retry(hist_url, hist_params, f"History_{pid}")
                if hist_data and "payload" in hist_data:
                    for h in hist_data["payload"]:
                        h["parent_project_id"] = pid
                        history_list.append(h)

            # --- SUB-CALL 5: DOCUMENTS HEADER & EMBEDDED DOWNLOAD TREE ---
            if "documents" in required_data:
                doc_url = f"{base_url}/{pid}/documents"
                doc_data = self._execute_api_call_with_retry(doc_url, base_params, f"Docs_{pid}")

                if doc_data and "payload" in doc_data:
                    for d in doc_data["payload"]:
                        d["parent_project_id"] = pid
                        doc_list.append(d)


                        # Trigger download engine only if entry points to a physical document object
                        if d.get("docType") == "Document":
                            doc_id = d.get("internalId")
                            file_title = self.clean_folder_name(d.get("title", f"File_{doc_id}"))
                            parent_proj_id = d.get("parentProjectId", pid)
                            parent_folders = d.get("parentIdsTitlesMap")
                            doc_category = None
                            
                            folder_path = sharepoint.create_folder(f"Sourcing/{parent_proj_id}")

                            if parent_folders and len(parent_folders) > 0:
                                doc_category = parent_folders[0].get("value")
                                for folder in reversed(parent_folders):
                                    folder_name = folder.get("value")
                                    if folder_name: folder_path = f"{folder_path}/{folder_name}"   
                            
                            self.logger.log("DOWNLOAD", f"   -> Extracting Binary Stream: '{file_title}' into {folder_path}")
                            success, full_file_destination = self.download_file_content(
                                project_id=parent_proj_id,
                                document_id=doc_id,
                                file_title = file_title,
                                folder_path=folder_path,
                                sharepoint=sharepoint
                            )
                            
                            if success:
                                self.logger.log("SUCCESS", f"   -> Saved: {file_title}")
                                # Append metadata file tracking logs
                                file_registry_records.append({
                                    "projectid": parent_proj_id,
                                    "document_id": doc_id,
                                    "filename": file_title,
                                    "file_path": full_file_destination,
                                    "doc_category": doc_category
                                })
                            else:
                                self.logger.log("FAILED", f"   -> File extraction halted for: {file_title}")

            if sub_failed:
                failed_ids.append({"project_id": pid})

            time.sleep(0.5)

        sourcing_data = {
            "sourcing_metadata_details": meta_list, 
            "sourcing_tasks": task_list, 
            "sourcing_teams": team_list, 
            "sourcing_history": history_list, 
            "sourcing_documents_headers": doc_list, 
            "sourcing_document_file_registry": file_registry_records, 
            "sourcing_metadata_failed_ids": failed_ids
        }
        return sourcing_data