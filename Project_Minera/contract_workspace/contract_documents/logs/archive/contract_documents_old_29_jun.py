import requests
import logging
import os
import time
import pandas as pd
from dotenv import load_dotenv
from utils.get_access_token import get_access_token

load_dotenv(dotenv_path=f"./contract_workspace/contract_documents/.env.contractdocuments")

class ContractDocuments:

    def __init__(self):
        self.TEST = True
        self.wait_seconds_429 = 30
        ## API Credentials
        if self.TEST:
            self.__base_URL="https://openapi.ariba.com/api/retrieve-project-document/v1/prod"
            self.__api_key = os.getenv("CD_API_KEY_T")
            self.__client_id = os.getenv("CD_CLIENT_ID_T")
            self.__client_secret = os.getenv("CD_CLIENT_SECRET_T")
            self.__base_folder = os.getenv("BASE_FOLDER", "downloads")
            self.__params = {
                "realm": os.getenv("REALM_T"),
                "user": os.getenv("ARIBA_USER"),
                "passwordAdapter": os.getenv("ARIBA_PASSWORD_ADAPTER"),
            }

        self.__get_new_token() # getting a new token at time of object creation

    ## Fetch access token
    def __get_new_token(self):
        self.__access_token = get_access_token(self.__client_id, self.__client_secret)
        
        self.__headers = {
            "Authorization": f"Bearer {self.__access_token["token"]}",
            "apiKey": self.__api_key,
        }

    ## Fetch contract's documents metadata
    def fetch_documents(self, contracts):
        
        # Fetch new token if the old one expires
        if int(time.time() * 1000) >= self.__access_token["expire_time"]:
            self.__get_new_token()

        # Exit if couldn't get the access token
        if self.__access_token["token"] == "":
            print("Access token variable is empty!!")
            return None

        docs_data = []
        for contract in contracts:
            try:

                url = self.__base_URL + f"/projectDocuments/{contract["contractId"]}"
                response = requests.get(
                    url=url,
                    headers=self.__headers,
                    params=self.__params,
                    timeout=20
                )

                contract_error = []

                if response.status_code == 429: ## handling 429 - Too many requests error
                        self.wait_seconds_429 = int(response.headers.get("Retry-After", 60))

                        print(f"API Call Rate limited. Waiting {self.wait_seconds_429} seconds...")
                        time.sleep(self.wait_seconds_429)

                        response = requests.get(
                            url=url,
                            headers=self.__headers,
                            params=self.__params,
                            stream=True,
                            timeout=20)

                response.raise_for_status()

                folder = contract["contractId"]

                data = response.json()
                docs_meta = self.download_documents(data["childrenDocument"], folder, contract_id=folder) ## download the documents inside the contract
                docs_data.extend(docs_meta)
                # print(f"meta: {len(docs_meta)}, overall: {len(docs_data)}")
            except Exception as e:
                print(f"Error fetching Contract Document details of {contract["contractId"]} : {e}")
                contract_error.append(contract["contractId"])
                continue
        
        master_data = pd.DataFrame(docs_data)
        master_data.rename(columns={ 
            "id": "document_id",
            "name": "file_desc",
            "version": "file_version",
            "parentFolderId": "parent_folderid",
            "projectId": "project_id",
            "owner": "owner_name",
            "lastModifiedDate": "file_last_modified_date",
            "creationDate": "file_creation_date",
            "active": "active_ind",
            "documentType": "document_type"
            }, inplace=True)
        master_data.to_excel(f"{self.__base_folder}/master_data.xlsx", index=False) # Converting metadata of documents to excel

        print("Contract Document Extraction Completed!")
        print(f"No. of Docuemnts Processed: {len(docs_data)} for total {len(contracts)} Contracts!!!")
        print(f"No. of contract error: {len(contract_error)}")
        print(f"Documents availabe in {self.__base_folder}")
        return master_data

    ## Extract the documents and stored into its respective contract folder
    def download_documents(self, documents, folder, contract_id):
        # Fetch new token if the old one expires
        if int(time.time() * 1000) >= self.__access_token["expire_time"]:
            self.__get_new_token()

        # Exit if couldn't get the access token
        if self.__access_token["token"] == "":
            print("Access token variable is empty!!")
            return None
        
        os.makedirs(os.path.join(self.__base_folder, folder), exist_ok=True) # Create the contract directory before filling the docs

        docs_meta = []
        for doc in documents:
            try:
                if doc["documentType"].lower() == "folder": ## if its a folder extract the documents inside it
                    rec_docs_meta = self.download_documents(doc["childrenDocument"], f"{folder}\\{doc["name"]}", contract_id)
                    docs_meta.extend(rec_docs_meta)
                elif doc["documentType"].lower() == "line items document": ## the api doesn't support to download line items
                    print(f"{doc["id"]} of {folder} skipped because its a line items")
                    meta = {
                        **doc,
                        "file_location": "File Not Downloaded",
                        "file_name":  "Skipped because Line Items are not supported by the API",
                        "contract_id": contract_id,
                        "download_status": "Skipped",
                        "file_path": None,
                        "file_category": folder
                    }
                    docs_meta.append(meta)
                    continue
                else:
                    url = self.__base_URL + f"/projectDocuments/{doc["id"]}/files"
                    response = requests.get(
                        url=url,
                        headers=self.__headers,
                        params=self.__params,
                        stream=True,
                        timeout=20)

                    if response.status_code == 429: ## handling 429 - Too many requests error
                        self.wait_seconds_429 = int(response.headers.get("Retry-After", 60))

                        print(f"API Call Rate limited. Waiting {self.wait_seconds_429} seconds...")
                        time.sleep(self.wait_seconds_429)

                        response = requests.get(
                            url=url,
                            headers=self.__headers,
                            params=self.__params,
                            stream=True,
                            timeout=20)

                    response.raise_for_status()

                    file_path = os.path.join(self.__base_folder, folder, f"{doc["id"]}_{doc["name"]}")

                    ## Wirting the content into the file
                    with open(file_path, "wb") as file:
                        for chunk in response.iter_content(chunk_size=8192):
                            if chunk:
                                file.write(chunk)
                    
                    meta = {
                        **doc,
                        "file_location": os.path.join(self.__base_folder, folder),
                        "file_name":  f"{doc["id"]}_{doc["name"]}",
                        "contract_id": contract_id,
                        "download_status": "Success",
                        "file_path": f'"{os.path.join(self.__base_folder, folder, f"{doc["id"]}_{doc["name"]}")}"',
                        "file_category": folder
                    }
                    docs_meta.append(meta)
            except Exception as e:
                print(f"\nError downloading {doc["id"]} of contract {folder}")
                meta = {
                    **doc,
                    "file_location": "File Not Downloaded",
                    "file_name":  "Error occured while downloading",
                    "contract_id": contract_id,
                    "download_status": "Error",
                    "file_path": None,
                    "file_category": folder
                }
                docs_meta.append(meta)
                print(e)
        
        return docs_meta

