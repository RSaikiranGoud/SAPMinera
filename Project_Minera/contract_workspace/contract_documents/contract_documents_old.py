import requests
import os
import time
import re
import pandas as pd
from dotenv import load_dotenv
from utils.get_access_token import get_access_token
from utils.phase_logger import PhaseLogger
from utils.sharepoint import SharePointClient
from pathlib import Path
from openpyxl import Workbook, load_workbook

load_dotenv(dotenv_path=f"./contract_workspace/contract_documents/.env.contractdocuments")

class ContractDocuments:

    def __init__(self, mode:str, test_run:bool, logger:PhaseLogger):
        self.__test_run = test_run
        self.__mode = mode
        self.logger = logger
        self.wait_seconds_429 = 30
        self.sharepoint = SharePointClient(logger)
        self.__remote_target_folder = "Contracts/"
        self.__data_folder = "./contract_workspace/data/"

        self.logger.header("Contract Document Object Created")
        self.logger.meta(f"Run Mode: {self.__mode}")
        self.logger.meta(f"Test Run: {self.__test_run}")
        
        ## API Credentials
        if self.__mode == "TEST":
            self.__base_URL = "https://openapi.ariba.com/api/retrieve-project-document/v1/prod"
            self.__api_key = os.getenv("CD_API_KEY_T")
            self.__client_id = os.getenv("CD_CLIENT_ID_T")
            self.__client_secret = os.getenv("CD_CLIENT_SECRET_T")
            self.__base_folder = os.getenv("BASE_FOLDER", "downloads")
            
            # Line Item Endpoint Configurations
            self.__line_item_base_url = "https://openapi.ariba.com/api"
            self.__line_item_client_id = os.getenv("LI_CD_CLIENT_ID_T")
            self.__line_item_client_secret = os.getenv("LI_CD_CLIENT_SECRET_T")
            self.__line_item_api_key = os.getenv("LI_CD_API_KEY_T")
            
            self.__params = {
                "realm": os.getenv("REALM_T"),
                "user": os.getenv("ARIBA_USER", "914222"),
                "passwordAdapter": os.getenv("ARIBA_PASSWORD_ADAPTER", "PasswordAdapter1"),
            }
        elif self.__mode == "PROD":
            self.__base_URL = "https://openapi.ariba.com/api/retrieve-project-document/v1/prod"
            self.__api_key = os.getenv("CD_API_KEY")
            self.__client_id = os.getenv("CD_CLIENT_ID")
            self.__client_secret = os.getenv("CD_CLIENT_SECRET")
            self.__base_folder = os.getenv("BASE_FOLDER", "downloads")
            
            # Line Item Endpoint Configurations
            self.__line_item_base_url = "https://openapi.ariba.com/api"
            self.__line_item_client_id = os.getenv("LI_CD_CLIENT_ID")
            self.__line_item_client_secret = os.getenv("LI_CD_CLIENT_SECRET")
            self.__line_item_api_key = os.getenv("LI_CD_API_KEY")
            
            self.__params = {
                "realm": os.getenv("REALM"),
                "user": os.getenv("ARIBA_USER", "914222"),
                "passwordAdapter": os.getenv("ARIBA_PASSWORD_ADAPTER", "PasswordAdapter1"),
            }
        else:
            self.logger.error(f"Invalid Run Mode: {mode}")

        self.__get_new_token() # getting a new token at time of object creation
        self.__line_item_token = None
        self.__line_item_token_expires = 0

    ## Fetch access token for Standard Project Documents
    def __get_new_token(self):
        self.__access_token = get_access_token(self.__client_id, self.__client_secret)
        
        self.__headers = {
            "Authorization": f"Bearer {self.__access_token['token']}",
            "apiKey": self.__api_key,
        }

    ## Fetch explicit separate token context for Line Item Downloading Endpoint
    def __get_line_item_token(self):
        now = time.time() * 1000
        if self.__line_item_token and now < self.__line_item_token_expires:
            return self.__line_item_token
            
        self.logger.info("Refreshing authentication context for Contract Line Items API...")
        token_data = get_access_token(self.__line_item_client_id, self.__line_item_client_secret)
        self.__line_item_token = token_data["token"]
        self.__line_item_token_expires = token_data["expire_time"]
        return self.__line_item_token

    ## Fetch contract's documents metadata
    def fetch_documents(self, contract_ids):
        self.logger.start_phase("Fetching Contract Documents...")

        # Fetch new token if the old one expires
        if int(time.time() * 1000) >= self.__access_token["expire_time"]:
            self.__get_new_token()

        # Exit if couldn't get the access token
        if self.__access_token["token"] == "":
            self.logger.error("Access token variable is empty!!")
            return None

        rename_fields = { 
            "id": "document_id",
            "name": "file_desc",
            "version": "file_version",
            "parentFolderId": "parent_folderid",
            "projectId": "project_id",
            "owner": "owner_name",
            "lastModifiedDate": "file_last_modified_date",
            "creationDate": "file_creation_date",
            "active": "active_ind",
            "documentType": "document_type",
            "signedDocumentId": "signed_doc_id"
        }
        docs_data = []
        contract_errors = []
        docs_errors = []
        
        for index, id in enumerate(contract_ids):
            try:
                url = self.__base_URL + f"/projectDocuments/{id}"
                response = requests.get(
                    url=url,
                    headers=self.__headers,
                    params=self.__params,
                    timeout=20
                )
              
                if response.status_code == 401: ## handling 401 - Access Token Expired
                    self.logger.info(f"Got Error Code: 401, Retrying with new token")

                    self.__get_new_token()

                    response = requests.get(
                        url=url,
                        headers=self.__headers,
                        params=self.__params,
                        timeout=20)
                    
                if response.status_code == 429: ## handling 429 - Too many requests error
                    self.wait_seconds_429 = int(response.headers.get("Retry-After", 60))
                    self.logger.info(f"API Call Rate limited. Waiting {self.wait_seconds_429} seconds...")
                    time.sleep(self.wait_seconds_429)

                    response = requests.get(
                        url=url,
                        headers=self.__headers,
                        params=self.__params,
                        timeout=20)

                response.raise_for_status()

                folder = id
                data = response.json()
                self.logger.item(f"Contract: {index+1}/{len(contract_ids)}", f"Fetching Documnets for Contract [{folder}]")
                docs_meta, errors = self.download_documents(data["childrenDocument"], f"{self.__remote_target_folder.strip("/")}/{folder}", contract_id=folder) ## download the documents inside the contract
                                
                self.update_to_excel(data=docs_meta, excel_file="contract_documents_metadata", field_mapping=rename_fields)
                docs_data.extend(docs_meta)

                self.update_to_excel(data=errors, excel_file="contract_documents_error", field_mapping=rename_fields)
                docs_errors.extend(errors)
            except Exception as e:
                self.logger.error(f"Error fetching Contract Document details of {id} : {e}")
                self.update_to_excel(data=[{"contract_id": id, "error": str(e)}], excel_file="contract_documents_error", field_mapping=rename_fields)
                contract_errors.append({"contract_id": id, "error": str(e)})
                continue
        
        if not docs_data:
            self.logger.alert("No document entities mapped across targeted workspaces.")
            return pd.DataFrame()
            
        master_data = pd.DataFrame(docs_data)
        master_data.rename(columns=rename_fields, inplace=True)

        self.logger.info("Contract Document Extraction Completed!")
        self.logger.info(f"No. of Documents Processed: {len(docs_data)} for total {len(contract_ids)} Contracts")
        self.logger.info(f"No. of Documents Downloaded: {len(docs_data) - len(docs_errors)} for total {len(contract_ids) - len(contract_errors)} Contracts")
        self.logger.info(f"No. of Contract error: {len(contract_errors)}")
        self.logger.info(f"No. of Document error: {len(docs_errors)}" )
        self.logger.info("Check contract_documents_error excel file for more info on errors.")
        self.logger.info(f"Documents available in SharePoint")
        return master_data

    ## Extract the documents and stored into its respective contract folder
    def download_documents(self, documents, folder:str, contract_id:str):
        # Fetch new token if the old one expires
        if int(time.time() * 1000) >= self.__access_token["expire_time"]:
            self.__get_new_token()

        # Exit if couldn't get the access token
        if self.__access_token["token"] == "":
            self.logger.error("Access token variable is empty!!")
            return None
        
        # os.makedirs(os.path.join(self.__base_folder, folder), exist_ok=True) # Create the contract directory before filling the docs
        file_location = self.sharepoint.create_folder(folder_name_or_path= folder)

        docs_meta = []
        docs_errors = []
        for index, doc in enumerate(documents):
            # self.logger.item(f"{contract_id}: {index+1}/{len(documents)}", f"Downloading Document: [{doc['id']}] [{folder}]")
            try:
                if doc["documentType"].lower() == "folder": ## if its a folder extract the documents inside it
                    rec_docs_meta, rec_docs_error = self.download_documents(doc["childrenDocument"], f"{folder}/{doc['name']}", contract_id)

                    docs_meta.extend(rec_docs_meta)
                    docs_errors.extend(rec_docs_error)
                    
                elif doc["documentType"].lower() == "line items document": 
                    # ==================================================================
                    # INTERCEPT LAYER: Download Line Items via the Dedicated API Endpoint
                    # ==================================================================
                    # self.logger.info(f"Processing Line Item File Context -> ID: {doc['id']} for Contract Workspace: {contract_id}")
                    
                    li_token = self.__get_line_item_token()
                    li_headers = {
                        "Authorization": f"Bearer {li_token}",
                        "APIKey":        self.__line_item_api_key,
                        "Accept":        "*/*",
                        "DataServiceVersion": "2.0",
                    }
                    
                    li_url = f"{self.__line_item_base_url}/download-contract-line-item-document/v1/prod/contractWorkspaces/{contract_id}/contractLineItemDocuments/{doc['id']}/files"
                    
                    li_response = requests.get(
                        url=li_url,
                        headers=li_headers,
                        params=self.__params,
                        stream=True,
                        timeout=120
                    )
                    
                    if li_response.status_code == 401:
                        self.logger.info(f"Got Error Code: 401, Retrying with new token")

                        li_token = self.__get_line_item_token()
                        li_headers = {
                            "Authorization": f"Bearer {li_token}",
                            "APIKey":        self.__line_item_api_key,
                            "Accept":        "*/*",
                            "DataServiceVersion": "2.0",
                        }
                        
                        li_url = f"{self.__line_item_base_url}/download-contract-line-item-document/v1/prod/contractWorkspaces/{contract_id}/contractLineItemDocuments/{doc['id']}/files"
                        
                        li_response = requests.get(
                            url=li_url,
                            headers=li_headers,
                            params=self.__params,
                            stream=True,
                            timeout=120
                        )

                    if li_response.status_code == 429:
                        wait_li = int(li_response.headers.get("Retry-After", 45))
                        self.logger.info(f"Line Item Endpoint Rate limited. Waiting {wait_li} seconds...")
                        time.sleep(wait_li)
                        li_response = requests.get(url=li_url, headers=li_headers, params=self.__params, stream=True, timeout=120)
                        
                    li_response.raise_for_status()
                    
                    # Compute safe filename context
                    cd_header = li_response.headers.get("Content-Disposition", "")
                    match = re.search(r'filename="?([^";]+)"?', cd_header, re.I)
                    raw_filename = match.group(1).strip() if match else f"{doc['id']}_{doc['name']}"
                    clean_filename = re.sub(r"[^A-Za-z0-9._ -]+", "_", raw_filename)
                    
                    file_path = self.sharepoint.upload_stream_chunks(li_response, file_location, clean_filename)
                                
                    meta = {
                        **doc,
                        "file_location": file_location,
                        "file_name":  clean_filename,
                        "contract_id": contract_id,
                        "download_status": "Success",
                        "file_path": f'{file_path}',
                        "file_category": folder.strip("/").split("/")[-1]
                    }

                    docs_meta.append(meta)
                    # ==================================================================
                    
                else:
                    url = self.__base_URL + f"/projectDocuments/{doc['id']}/files"
                    response = requests.get(
                        url=url,
                        headers=self.__headers,
                        params=self.__params,
                        stream=True,
                        timeout=20)
   
                    if response.status_code == 401: ## handling 401 - Access Token Expired
                        self.logger.info(f"Got Error Code: 401, Retrying with new token")

                        self.__get_new_token()

                        response = requests.get(
                            url=url,
                            headers=self.__headers,
                            params=self.__params,
                            stream=True,
                            timeout=20)

                    if response.status_code == 429: ## handling 429 - Too many requests error
                        self.wait_seconds_429 = int(response.headers.get("Retry-After", 60))

                        self.logger.info(f"API Call Rate limited. Waiting {self.wait_seconds_429} seconds...")
                        time.sleep(self.wait_seconds_429)

                        response = requests.get(
                            url=url,
                            headers=self.__headers,
                            params=self.__params,
                            stream=True,
                            timeout=20)
                     
                    response.raise_for_status()

                    filename = f"{doc['id']}_{doc['name']}"

                    file_path = self.sharepoint.upload_stream_chunks(response, file_location, filename)
                    
                    meta = {
                        **doc,
                        "file_location": file_location,
                        "file_name":  filename,
                        "contract_id": contract_id,
                        "download_status": "Success",
                        "file_path": f'{file_path}',
                        "file_category": folder.strip("/").split("/")[-1]
                    }

                    docs_meta.append(meta)
            except Exception as e:
                self.logger.error(f"\nError downloading {doc['id']} of contract {folder}: {e}")
                meta = {
                    **doc,
                    "file_location": "File Not Downloaded",
                    "file_name":  "Error occurred while downloading",
                    "contract_id": contract_id,
                    "download_status": "Error",
                    "file_path": None,
                    "file_category": folder.strip("/").split("/")[-1]
                }
                docs_meta.append(meta)
                docs_errors.append({
                    **doc,
                    "error": str(e)
                })
                continue

        return docs_meta, docs_errors
    
    def export_to_excel(self, data, name):
        file_name = f"{self.__data_folder}{name}.xlsx"
        if isinstance(data, pd.DataFrame):
            data.to_excel(file_name, index=False)
        else: 
            pd.json_normalize(data).to_excel(file_name, index=False)

    def update_to_excel(self, data: list[dict], excel_file: str, sheet_name: str = "Sheet1", field_mapping: dict | None = None):
        """
        Append a list of dictionaries to an Excel file.

        Args:
            data: List of dictionaries.
            excel_file: Excel filename/path.
            sheet_name: Worksheet name.
            field_mapping: Optional mapping to rename fields.
                Example:
                {
                    "supplierName": "Supplier Name",
                    "supplierId": "Supplier ID"
                }

        Example:
            append_dicts_to_excel(
                data,
                "responses.xlsx",
                field_mapping={
                    "supplierName": "Supplier Name",
                    "supplierId": "Supplier ID"
                }
            )
        """
        if not data:
            return

        field_mapping = field_mapping or {}

        # Rename fields
        renamed_data = [
            {
                field_mapping.get(key, key): value
                for key, value in row.items()
            }
            for row in data
        ]

        excel_path = Path(self.__data_folder) / f"{excel_file}.xlsx"
        excel_path.parent.mkdir(parents=True, exist_ok=True)

        # Open or create workbook
        if excel_path.exists():
            wb = load_workbook(excel_path)

            if sheet_name in wb.sheetnames:
                ws = wb[sheet_name]
            else:
                ws = wb.create_sheet(sheet_name)
        else:
            wb = Workbook()
            ws = wb.active
            ws.title = sheet_name

        # ------------------------------------------------------------------
        # Create header if worksheet is empty
        # ------------------------------------------------------------------

        if ws.max_row == 1 and ws["A1"].value is None:

            headers = []

            for row in renamed_data:
                for key in row.keys():
                    if key not in headers:
                        headers.append(key)

            for col, header in enumerate(headers, start=1):
                ws.cell(row=1, column=col, value=header)

        # Read existing headers
        headers = [cell.value for cell in ws[1]]

        # ------------------------------------------------------------------
        # Add any new columns
        # ------------------------------------------------------------------

        new_fields = []

        for row in renamed_data:
            for key in row.keys():
                if key not in headers:
                    new_fields.append(key)

        # Remove duplicates while preserving order
        new_fields = list(dict.fromkeys(new_fields))

        for field in new_fields:
            headers.append(field)
            ws.cell(row=1, column=len(headers), value=field)

        # ------------------------------------------------------------------
        # Append rows
        # ------------------------------------------------------------------

        for row in renamed_data:
            ws.append([row.get(header) for header in headers])

        wb.save(excel_path)

    def read_from_excel(self, excel_file: str, fields: list[str], sheet_name: str | None = None) -> dict[str, list]:
        """
        Read specified fields (columns) from an Excel file.

        Args:
            excel_file: Path to the Excel file.
            fields: List of column names to extract.
            sheet_name: Optional worksheet name. If omitted, the active sheet is used.

        Returns:
            Dictionary where:
                key = field name
                value = list of values in that column

        Example:
            {
                "Supplier ID": [101, 102],
                "Supplier Name": ["ABC Ltd", "XYZ Ltd"]
            }
        """

        excel_path = f"{self.__data_folder.strip("/")}/{excel_file}.xlsx"
        if not Path(excel_path).exists():
            self.logger.warning(f"Excel file '{excel_path}' does not exist.")
            return {}

        wb = load_workbook(excel_path, data_only=True)

        if sheet_name:
            if sheet_name not in wb.sheetnames:
                raise ValueError(f"Sheet '{sheet_name}' not found.")
            ws = wb[sheet_name]
        else:
            ws = wb.active

        # Read header row
        headers = [cell.value for cell in ws[1]]
        header_index = {header: idx for idx, header in enumerate(headers) if header is not None}

        result = {field: [] for field in fields}

        for row in ws.iter_rows(min_row=2, values_only=True):
            for field in fields:
                if field in header_index:
                    result[field].append(row[header_index[field]])
                # If the field doesn't exist, it remains an empty list.

        return result
    
    def export_from_excel(self, excel_file: str, sheet_name: str | None = None) -> pd.DataFrame | None:
        """
        Load an Excel file into a DataFrame.

        Args:
            excel_file: Name of the Excel File.
            sheet_name: Optinal worksheet name. If omitted, the first sheet is loaded.

        Returns:
            DataFrame if the file exists, otherwise None.
        """

        excel_path = Path(f"{self.__data_folder.strip("/")}/{excel_file}.xlsx")

        if not excel_path.exists():
            self.logger.warning(f"{excel_file} file not exist in the data folder")
            return None
        
        if sheet_name is None:
            return pd.read_excel(excel_path)
        
        return pd.read_excel(excel_path, sheet_name=sheet_name)