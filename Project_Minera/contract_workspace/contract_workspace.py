import requests
import os
import time
import urllib
import json
import traceback
import random
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy import text
from utils.get_access_token import get_access_token
from utils.phase_logger import PhaseLogger

load_dotenv(dotenv_path=f"./contract_workspace/.env.contractworkspace")

class ContractWorkspace:

    def __init__(self, mode:str, test_run:bool, logger:PhaseLogger, ariba_user: str = "914222"):
        if mode == "TEST":
            ## API Credentials
            self.__base_URL="https://openapi.ariba.com/api/retrieve-contract-workspaces/v1/prod"
            self.__api_key = os.getenv("CW_API_KEY_T")
            self.__client_id = os.getenv("CW_CLIENT_ID_T")
            self.__client_secret = os.getenv("CW_CLIENT_SECRET_T")
            self.__realm = os.getenv("REALM_T")

            ## DB Credentials
            self.__DATABASE = os.getenv("CW_DATABASE_T")
        elif mode == "PROD":
            ## API Credentials
            self.__base_URL="https://openapi.ariba.com/api/retrieve-contract-workspaces/v1/prod"
            self.__api_key = os.getenv("CW_API_KEY")
            self.__client_id = os.getenv("CW_CLIENT_ID")
            self.__client_secret = os.getenv("CW_CLIENT_SECRET")
            self.__realm = os.getenv("REALM")

            ## DB Credentials
            self.__DATABASE = os.getenv("CW_DATABASE")
        else:
            logger.error("Invalid Run Mode")

        ## DB Credentials
        self.__SERVER = os.getenv("CW_SERVER")
        self.__DRIVER = os.getenv("CW_DRIVER", "ODBC Driver 17 for SQL Server")
        self.__USERNAME = os.getenv("CW_USERNAME")
        self.__PASSWORD = os.getenv("CW_PASSWORD")

        self.__mode = mode
        self.__test = test_run
        self.logger = logger
        self.__ariba_user = ariba_user
        self.__data_folder = "./contract_workspace/data/"

        self.__get_new_token() # getting a new token at time of object creation
        self.logger.header("Contract Workspace Extraction Initiated")
        self.logger.meta(f"Run Mode: {self.__mode}")
        self.logger.meta(f"Test Run: {self.__test}")
        
    ## Fetch access token
    def __get_new_token(self):
        self.__access_token = get_access_token(self.__client_id, self.__client_secret)
        if self.__access_token['token'] != "":
            self.logger.info("Contract Workspaces Access Token Fetched")

    def fetch_contract_workspaces(self, path, additional_params):
        self.logger.start_phase("Extracting Contract Workspaces")

        if int(time.time() * 1000) >= self.__access_token["expire_time"]:
            self.__get_new_token()

        if self.__access_token["token"] == "":
            self.logger.error("Access token variable is empty!!")
            return None

        params = {
            **additional_params,
            "realm": self.__realm,
            "user": self.__ariba_user,
            "passwordAdapter": "PasswordAdapter1",
        }

        has_next_page = True
        top_count = 500
        current_skip = 0
        all_records = []
        url = self.__base_URL + path

        # These are deliberately per-request counters. A successful request
        # resets the transient/429 backoff so one temporary incident does not
        # make the rest of the run unnecessarily slow.
        rate_limit_attempts = 0
        transient_attempts = 0
        max_transient_retries = int(os.getenv("CW_MAX_RETRIES_TRANSIENT", "5"))
        fallback_base = float(os.getenv("CW_RATE_LIMIT_FALLBACK_BASE_SECONDS", "5"))
        fallback_cap = float(os.getenv("CW_RATE_LIMIT_FALLBACK_MAX_SECONDS", "300"))

        while has_next_page:
            if not self.__test:
                params["$top"] = top_count
                params["$skip"] = current_skip

            headers = {
                "Authorization": f"Bearer {self.__access_token['token']}",
                "apiKey": self.__api_key,
                "Content-Type": "application/json",
            }

            request_succeeded = False
            for attempt in range(1, max_transient_retries + 2):
                try:
                    response = requests.get(
                        url=url,
                        headers=headers,
                        params=params,
                        timeout=100,
                    )

                    if response.status_code == 401:
                        self.logger.info("Contract Workspace API returned 401. Refreshing token and retrying...")
                        self.__get_new_token()
                        headers["Authorization"] = f"Bearer {self.__access_token['token']}"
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
                            f"Contract Workspace API rate limited (429). Waiting "
                            f"{wait_seconds:.1f}s using {source}; retry {rate_limit_attempts}."
                        )
                        time.sleep(wait_seconds)
                        continue

                    if response.status_code in (408, 500, 502, 503, 504):
                        transient_attempts += 1
                        if transient_attempts > max_transient_retries:
                            response.raise_for_status()
                        backoff = min(2 ** transient_attempts, 60) + random.uniform(0, 1)
                        self.logger.warning(
                            f"Contract Workspace API returned {response.status_code}. "
                            f"Retrying in {backoff:.1f}s "
                            f"(transient attempt {transient_attempts}/{max_transient_retries})..."
                        )
                        time.sleep(backoff)
                        continue

                    response.raise_for_status()
                    data = response.json()
                    request_succeeded = True
                    rate_limit_attempts = 0
                    transient_attempts = 0
                    break

                except (requests.exceptions.ConnectionError,
                        requests.exceptions.Timeout,
                        requests.exceptions.ChunkedEncodingError,
                        requests.exceptions.ContentDecodingError) as e:
                    transient_attempts += 1
                    if transient_attempts > max_transient_retries:
                        raise
                    backoff = min(2 ** transient_attempts, 60) + random.uniform(0, 1)
                    self.logger.warning(
                        f"Contract Workspace network error ({type(e).__name__}: {str(e)[:160]}). "
                        f"Retrying in {backoff:.1f}s "
                        f"(transient attempt {transient_attempts}/{max_transient_retries})..."
                    )
                    time.sleep(backoff)

            if not request_succeeded:
                raise RuntimeError("Contract Workspace request loop ended without a successful response.")

            contracts = data.get("value", [])
            if len(contracts) == 0:
                has_next_page = False
                self.logger.info(f"Loop Ended: Totally {len(all_records)} contracts fetched")
                break

            all_records.extend(contracts)
            self.logger.info(
                f"Loop {(current_skip / top_count) + 1}: {len(contracts)} contracts fetched"
            )
            current_skip += top_count
            if self.__test:
                break

        self.logger.success("Contract Workspace Data Extraction Completed.")
        return all_records

    def upload_data_to_sql(self, data, category):
        self.logger.start_phase("Uploading Contract Workspaces to DB")

        safe_usr = urllib.parse.quote_plus(self.__USERNAME)
        safe_pwd = urllib.parse.quote_plus(self.__PASSWORD)
        stg_table = "stg_contracts_workspace"
        key_table = "contracts"
        doc_table = "contract_documents"

        connection_url = f"mssql+pyodbc://{safe_usr}:{safe_pwd}@{self.__SERVER}/{self.__DATABASE}?driver={self.__DRIVER.replace(' ', '+')}"

        try:
            engine = create_engine(connection_url)  # Creating SQL engine for pandas to execute SQL query and establishing DB connection

            self.logger.info(f"{self.__DATABASE} DB Connection Successful")
            if category == "metadata":
                self.logger.info("Uploading Contracts metadata to SQL Database...")
                df = pd.json_normalize(data)
                df.columns = df.columns.str.replace(".", "_", regex=False)
                key_metrics_data = self.__extract_key_metrics(df)
                for col in df.columns:
                    df[col] = df[col].apply(
                        lambda x: json.dumps(x) if isinstance(x, (dict, list, object)) else x
                    )
                
                df["load_ts"] = pd.Timestamp.now()
                key_metrics_data["load_ts"] = pd.Timestamp.now()
                # self.export_to_excel(key_metrics_data.to_dict(orient="records"), "contract_workspaces_key")

                with engine.connect() as connection:
                    connection.execute(text(f"TRUNCATE TABLE {stg_table};"))
                    connection.execute(text(f"TRUNCATE TABLE {key_table};"))
                    connection.commit()

                ## Push data to stagging layer
                df.to_sql(
                    name=stg_table,
                    con=engine,
                    if_exists="append",
                    index=False
                )

                self.logger.info("Stagging Layer Updated!")

                ## Push data to Key metrix layer
                key_metrics_data.to_sql(
                    name=key_table,
                    con=engine,
                    if_exists="append",
                    index=False
                )
                self.logger.info("Key Metics Layer Updated!")
                self.logger.success("Contract Data loaded into database successfully!")
            elif category == "document":
                data["load_ts"] = pd.Timestamp.now()
                data["file_last_modified_date"] = pd.to_datetime(data["file_last_modified_date"]).dt.tz_localize(None)
                data["file_creation_date"] = pd.to_datetime(data["file_creation_date"]).dt.tz_localize(None)
                
                with engine.connect() as connection:
                    connection.execute(text(f"TRUNCATE TABLE {doc_table};"))
                    connection.commit()

                ## Push data to key layer
                data.to_sql(
                    name=doc_table,
                    con=engine,
                    if_exists="append",
                    index=False
                )

                self.logger.success("Documents Metadata has been uploaded into SQL!")
            else:
                self.logger.error("Unknow SQL upload Category")
        except Exception as e:
            self.logger.error("Failed to connect DB or execute query.")
            self.logger.error("Please check the error_log.txt for more details")
            with open("error_log.txt", "w") as file:
                file.write("--- Error Occurred Contract SQL Uplaod ---\n")
                traceback.print_exc(file=file)
                file.write("\n")
                file.flush()

    ## extract only key fields from the data
    def __extract_key_metrics(self, data: pd.DataFrame):
        key_cols = ["contractId",
            "departments",
            "contractAmount_amount",
            "contractAmount_currency",
            "proposedContractAmount_amount",
            "proposedContractAmount_currency",
            "amendmentReason",
            "commodities",
            "supplier_name",
            "supplier_systemID",
            "customFields",
            "title",
            "description",
            "effectiveDate",
            "expirationDate",
            "contractStatus",
            "hierarchicalType",
            "owner_name",]
        formatted_data = data[key_cols]
        required_custom_fields = ["arb_CompanyCode",
                                  "arb_DocumentCategory",
                                  "arb_DocumentType",
                                  "arb_PaymentTerms",
                                  "arb_PurchasingGroup",
                                  "arb_PurchasingOrganization",
                                  "cus_Cesta",
                                  "cus_ClasedeContrato",
                                  "cus_Codigodelaempresa",
                                  "cus_EspecifiqueOtras",
                                  "cus_EspecifiqueOtro2",
                                  "cus_EspecifiqueOtros2",
                                  "cus_Etapadelproyecto",
                                  "cus_FormasdePago",
                                  "cus_Garantias3",
                                  "cus_LugardeprestaciondeServiciosRecepci2",
                                  "cus_NodeContrato",
                                  "cus_ObjetodelContrato",
                                  "cus_Organizacioncompradora",
                                  "cus_RepLegXEmpDirMontoUSD",
                                  "cus_RepresentanteLegal",
                                  "cus_RepresentantesLegalesdelacontrapa2",
                                  "cus_SubcontractorsName",
                                  "cus_Tipodecontrato3"]

        def extract_attributes(items):
            result = {}

            for item in items:
                if item["fieldId"] not in required_custom_fields:
                    continue

                fieldValueName = item["fieldDataType"] + "Value" if "Value" not in item["fieldDataType"] else item["fieldDataType"]
                fieldValue = ", ".join("" if value is None else value for value in item[fieldValueName]) if isinstance(item[fieldValueName], list) else item[fieldValueName]
                result[item["fieldId"]] = fieldValue

            return result
            
        def format_list(items):
            if not isinstance(items, list):
                return None
            
            records = []
            seen = set()

            for item in items:
                values = []

                for key in ["uniqueName", "name", "domain"]:
                    if item.get(key) is not None:
                        values.append(f"({str(item[key])})" if key == "domain" else str(item[key]))

                record = " ".join(values)

                if record not in seen:
                    seen.add(record)
                    records.append(record)
                
            return "; ".join(records)
        
        expanded = pd.DataFrame(
            formatted_data["customFields"].apply(extract_attributes).tolist()
        )
        formatted_data = pd.concat([formatted_data.drop(columns=["customFields"]), expanded], axis=1)

        formatted_data["commodity_values"] = formatted_data["commodities"].apply(format_list)
        formatted_data["departments_name"] = formatted_data["departments"].apply(format_list)

        formatted_data["supplier_name"] = formatted_data["supplier_name"] + " (" + formatted_data["supplier_systemID"] + ")"
        formatted_data["effectiveDate"] = pd.to_datetime(formatted_data["effectiveDate"]).dt.tz_localize(None)
        formatted_data["expirationDate"] = pd.to_datetime(formatted_data["expirationDate"]).dt.tz_localize(None)
        formatted_data = formatted_data.drop(columns=["supplier_systemID", "departments", "commodities"])
             
        formatted_data = formatted_data.rename(columns={
            "contractId": "contract_id",
            "contractAmount_amount": "contract_amount",
            "contractAmount_currency": "contract_amount_currency_code",
            "proposedContractAmount_amount": "proposed_contract_amount",
            "proposedContractAmount_currency": "proposed_contract_amount_currency_code",
            "amendmentReason": "amendment_type",
            "title": "contract_title",
            "description": "contract_description",
            "effectiveDate": "effective_date",
            "expirationDate": "expiration_date",
            "contractStatus": "contract_status",
            "hierarchicalType": "hierarchical_type",
            "arb_CompanyCode": "company_code",
            "arb_DocumentCategory": "document_category",
            "arb_DocumentType": "document_type",
            "arb_PaymentTerms": "payment_terms",
            "arb_PurchasingGroup": "purchasing_group",
            "arb_PurchasingOrganization": "purchasing_organization",
            "cus_Cesta": "shopping_cart",
            "cus_ClasedeContrato": "contract_class",
            "cus_Codigodelaempresa": "company_code_report",
            "cus_EspecifiqueOtras": "specify_anothers",
            "cus_EspecifiqueOtro2": "specify_another2",
            "cus_EspecifiqueOtros2": "specify_anothers2",
            "cus_Etapadelproyecto": "project_stage",
            "cus_FormasdePago": "payment_methods",
            "cus_Garantias3": "guarantees",
            "cus_LugardeprestaciondeServiciosRecepci2": "location",
            "cus_NodeContrato": "contract_number",
            "cus_ObjetodelContrato": "type_of_contract",
            "cus_Organizacioncompradora": "buyer_organization_report",
            "cus_RepLegXEmpDirMontoUSD": "legal_representative_area",
            "cus_RepresentanteLegal": "legal_representative",
            "cus_RepresentantesLegalesdelacontrapa2": "counterpart_representative",
            "cus_SubcontractorsName": "subcontractors_name",
            "cus_Tipodecontrato3": "contract_type"
        })

        duplicates = formatted_data[formatted_data.duplicated(subset=["contract_id"])]
        formatted_data = formatted_data.drop_duplicates(subset=["contract_id"], keep="first")
        self.logger.info(f"Number of Duplicate Contracts Removed: {len(duplicates)}")
        duplicates.to_excel(f"./contract_workspace/data/contract_workspaces_duplicates.xlsx", index=False)
        self.logger.info(f"Check contract_workspaces_duplicates file to know more about duplicae contracts!")
        
        return formatted_data

    def export_to_excel(self, data, name):
        file_name = f"{self.__data_folder}{name}.xlsx"
        if isinstance(data, pd.DataFrame):
            data.to_excel(file_name, index=False)
        else: 
            pd.json_normalize(data).to_excel(file_name, index=False)

