import requests
import os
import time
import urllib
import json
import ast
import traceback
import pandas as pd
import numpy as np
from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy import text
from collections import defaultdict
from typing import Literal
from utils.get_access_token import get_access_token
from utils.phase_logger import PhaseLogger
from utils.sharepoint import SharePointClient
from pathlib import Path
from openpyxl import Workbook, load_workbook

load_dotenv(dotenv_path=f"./sourcing/sourcing_event/.env.sourcingevent")

class SourcingEvent:

    def __init__(self, mode:str, test_run:bool, logger:PhaseLogger):

        if mode == "PROD":
            ## API Credentials
            self.__base_URL="https://openapi.ariba.com/api/sourcing-event/v2/prod"
            self.__api_key = os.getenv("SE_API_KEY")
            self.__client_id = os.getenv("SE_CLIENT_ID")
            self.__client_secret = os.getenv("SE_CLIENT_SECRET")
            self.__realm = os.getenv("REALM")

            ## DB Credentials
            self.__DATABASE = os.getenv("SE_DATABASE")
        elif mode == "TEST":
            ## API Credentials
            self.__base_URL="https://openapi.ariba.com/api/sourcing-event/v2/prod"
            self.__api_key = os.getenv("SE_API_KEY_T")
            self.__client_id = os.getenv("SE_CLIENT_ID_T")
            self.__client_secret = os.getenv("SE_CLIENT_SECRET_T")
            self.__realm = os.getenv("REALM_T")

            ## DB Credentials
            self.__DATABASE = os.getenv("SE_DATABASE_T")
        else:
            logger.error(f"Invalid Run Mode: {mode}")
        
        self.__mode = mode
        self.__test = test_run 
        self.logger = logger

        ## DB Credentials
        self.__SERVER = os.getenv("SE_SERVER")
        self.__DRIVER = os.getenv("SE_DRIVER", "ODBC Driver 17 for SQL Server")
        self.__USERNAME = os.getenv("SE_USERNAME")
        self.__PASSWORD = os.getenv("SE_PASSWORD")

        self.__data_folder = "./sourcing/sourcing_event/data/"
        self.__api_params = {
            "realm": self.__realm,
            "user": "914222",
            "passwordAdapter": "PasswordAdapter1"
        }

        self.__get_new_token() # getting a new token at time of object creation

    ## Fetch access token
    def __get_new_token(self):
        self.__access_token = get_access_token(self.__client_id, self.__client_secret)
        self.__api_headers = {
            "Authorization": f"Bearer {self.__access_token["token"]}",
            "apiKey": self.__api_key,
            "Content-Type": "application/json"
        }

        if self.__access_token["token"] != "":
            self.logger.info("Sourcing Event Access Token Fetched")

    def __raise_request(self, endpoint, payload_name, no_loop = False, additional_headers = {}, additional_params = {}, timeout = 60, stream = False):
          # Fetch new token if the old one expires
        if int(time.time() * 1000) >= self.__access_token["expire_time"]:
            self.__get_new_token()

        # Exit if couldn't get the access token
        if self.__access_token["token"] == "":
            self.logger.error("Access token variable is empty!!")
            return None
        
        params = {
            **self.__api_params,
            **additional_params
        }

        headers = {
            **self.__api_headers,
            **additional_headers
        }
    
        has_next_page = True
        top_count = 400
        current_skip = 0
        all_records = []
        url = self.__base_URL+endpoint

        error_response = None
        while has_next_page:
            if not self.__test:
                params["$top"] = top_count
                params["$skip"] = current_skip
            
            try:
                response = requests.get(
                    url=url,
                    headers=headers,
                    params=params,
                    stream=stream,
                    timeout=timeout)
                
                if response.status_code == 401: ## handling 401 - Token is Expired
                    self.logger.alert(f"{response.json()}")
                    self.logger.info(f"Got 401 Error, Retring with new access token")
                    self.__get_new_token()
                    headers = {
                        **self.__api_headers,
                        **additional_headers
                    }

                    response = requests.get(
                        url=url,
                        headers=headers,
                        params=params,
                        stream=stream,
                        timeout=timeout)
                elif response.status_code == 429: ## handling 429 - Too many requests error
                    wait_seconds_429 = int(response.headers.get("Retry-After", 60))

                    self.logger.info(f"API Call Rate limited. Waiting {wait_seconds_429} seconds...")
                    time.sleep(wait_seconds_429)

                    response = requests.get(
                        url=url,
                        headers=headers,
                        params=params,
                        stream=stream,
                        timeout=timeout)
                else:
                    if response.status_code != 200: error_response = response.json()
                    response.raise_for_status()

                if payload_name == "document": # Return the response as it is, if its a document
                    return response
                
                ## Read the Response Data
                data = response.json()

                if payload_name == "response_itself": 
                    records = data
                else: 
                    records = data.get(payload_name, [])
                
                if isinstance(records, list):
                    all_records.extend(records)
                else:
                    all_records.append(records)
                    
                # self.logger.item(f"{endpoint}", f"Loop {(current_skip/top_count) + 1}: {len(records)} records fetched")

                ## Exit after first loop if its a test run (self.__test)
                if len(records) == 0 or isinstance(records, dict) or self.__test or no_loop: 
                    has_next_page = False
                    message = f"{len(all_records)} Records Fetched" if no_loop else f"Loop Ended: Totally {len(all_records)} records fetched [Loop Count: {(current_skip/top_count) + 1}]"

                    self.logger.item(f"{endpoint}", message)
                    break

                current_skip += top_count

            except (requests.exceptions.ConnectionError, requests.exceptions.ConnectTimeout) as e:
                time.sleep(15)
                self.logger.info(f"Retrying for {endpoint}")
                return self.__raise_request(endpoint, payload_name, no_loop, additional_headers, additional_params, timeout, stream)
            except requests.exceptions.RequestException as e:
                self.logger.error(f"Error in API Endpoint {endpoint}: {e}")
                self.logger.error(f"Error Response: {error_response}")
                return None
            except Exception as e:
                self.logger.error(f"Error in Endpoint {endpoint} Function: {e}")
                return None

        return all_records

    def fetch_sourcing_event_ids(self, additional_params = {}):
        self.logger.start_phase("Extracting Event Ids")

        params = {
            **additional_params,
            "$filter": "(createDateFrom gt 0 and createDateTo lt 9999999999999)"
        }

        all_records = self.__raise_request(
            endpoint="/events/identifiers", 
            additional_params=params,
            payload_name="payload",
            timeout=100
        )

        grouped_ids = defaultdict(list)
        for item in all_records:
            grouped_ids[item["parentProjectId"]].append(item["internalId"])
        self.logger.success("Events Ids Extracted!")

        # self.export_to_excel(data = pd.DataFrame(
        #     grouped_ids.items(),
        #     columns=["project_id", "event_ids"]
        # ), name = "project_and_event_ids")

        return grouped_ids
    
    def fetch_sourcing_event_details(self, event_ids:dict, required_data:list[str] = ['metadata', 'items', 'terms', 'tasks', 'supplierInvitations', 'supplierBids', 'bidSummary', 'awards', 'scenarios', 'rules', 'messages', 'auditLogs', 'rounds', 'grades'], additional_params = {}):        
        endpoints = [
            "/metadata", # For event Metadata
            "/items", 
            "/terms", 
            "/tasks", 
            "/supplierInvitations", 
            "/supplierBids", 
            "/bidSummary", 
            "/awards", 
            "/scenarios", 
            "/rules", 
            "/messages", 
            "/auditLogs", 
            "/rounds", 
            "/grades"]
        no_loop_endpoints = [
            "/metadata", # For event Metadata
            "/items", 
            "/terms",
            "/supplierBids", 
            "/bidSummary", 
            "/awards"]
        
        required_data = [item.lower() for item in required_data]
        events_data = defaultdict(list)
        for endpoint in endpoints:

            if endpoint.strip("/").lower() not in required_data: # if the endpoint's data is not required, then skip it
                continue

            params = additional_params.copy()
            self.logger.start_phase(f"Extrating {endpoint.replace("/", "")} of Events")
            for index, (project_id, ids) in enumerate(event_ids.items()):

                for idx, event_id in enumerate(ids):
                    self.logger.item(f"Project: {index+1}/{len(event_ids.keys())} :: Event: {idx+1}/{len(ids)}",f"Fetching {endpoint.replace("/", "")} Details of Event: {event_id} [Project ID: {project_id}]")

                    if endpoint == "/metadata": params["$filter"] = f"(internalId eq {event_id})"
                    formated_endpoint = f"/events{"" if endpoint == "/metadata" else f"/{event_id}{endpoint}"}"
                    payload_name = "response_itself" if endpoint == "/bidSummary" else "payload"
                    
                    data = self.__raise_request(
                        endpoint=formated_endpoint,
                        additional_params=params,
                        payload_name=payload_name,
                        no_loop=endpoint in no_loop_endpoints
                    )

                    if data:
                        # adding Event id and project id to the records
                        for record in data:
                            record["event_id"] = event_id
                            record["project_id"] = project_id

                        events_data[endpoint.replace("/","sourcing_events_")].extend(data)
                    else:
                        self.logger.alert(f"Empty Response: {endpoint.replace("/", "")} data couldn't be fetched for event: {event_id}")

        return events_data

    def upload_data_to_sql(self, data:dict, category:Literal["STAGE", "KEY"]):
        if category not in ("STAGE", "KEY"):
            raise ValueError("Category must be either 'STAGE' or 'KEY'")
        
        safe_usr = urllib.parse.quote_plus(self.__USERNAME)
        safe_pwd = urllib.parse.quote_plus(self.__PASSWORD)

        connection_url = f"mssql+pyodbc://{safe_usr}:{safe_pwd}@{self.__SERVER}/{self.__DATABASE}?driver={self.__DRIVER.replace(" ", "+")}"

        self.logger.start_phase(f"Initiating {category} Layer Data Upload")
        try:
            engine = create_engine(connection_url)  # Creating SQL engine for pandas to execute SQL query and establishing DB connection

            self.logger.info(f"{self.__DATABASE} DB Connection Successful")
            for data_name in data.keys():
                try:
                    table_name = "stg_" + data_name if category == "STAGE" else data_name

                    df = data[data_name] if isinstance(data[data_name], pd.DataFrame) else pd.json_normalize(data[data_name])
                    df.columns = df.columns.str.replace(".", "_", regex=False)
                    df.columns = df.columns.str.replace("(", "_", regex=False)
                    df.columns = df.columns.str.replace(")", "_", regex=False)
                    df.columns = df.columns.str.replace(" ", "_", regex=False)
                    
                    for col in df.columns:
                        df[col] = df[col].apply(
                            lambda x: json.dumps(x) if isinstance(x, (dict, list)) else x
                        )
                    
                    # df["load_ts"] = pd.Timestamp.now()

                    with engine.connect() as connection:
                        connection.execute(text(f"TRUNCATE TABLE {table_name};"))
                        connection.commit()

                    ## Push data to stagging layer
                    df.to_sql(
                        name=table_name,
                        con=engine,
                        if_exists="append",
                        index=False
                    )

                    self.logger.success(f"{data_name} data loaded into {table_name} table successfully!")

                except Exception as e:
                    self.logger.error(f"Error in {table_name} Table: {e}.")
                    self.logger.error("Please check the error_log.txt for more details")
                    with open("error_log.txt", "a") as file:
                        file.write(f"--- Error Occurred in SQL {table_name} Table Data Uplaod ---\n")
                        traceback.print_exc(file=file)
                        file.write("\n")
                        file.flush()

                    continue # continue with other tables.
                
        except Exception as e:
            self.logger.error(f"Failed to Connect DB: {self.__DATABASE}, Error: {e}")
            self.logger.error("Please check the error_log.txt for more details")
            with open("error_log.txt", "a") as file:
                file.write("--- Error Occurred SQL DB Connection ---\n")
                traceback.print_exc(file=file)
                file.write("\n")
                file.flush()

    ## extract only key fields from the data
    def extract_key_metrics(self, data:dict, type:Literal["SOURCING", "EVENTS", "DOCUMENT", "MESSAGE", "CONTENT"]):
        key_metrics_data = defaultdict(pd.DataFrame)
                
        def format_list(items, key_list:list, keys_in_bracket:list):
            if not isinstance(items, list):
                return None
            
            records = []
            seen = set()

            for item in items:
                values = []

                for key in key_list:
                    if item.get(key) is not None:
                        values.append(f"({str(item[key])})" if key in keys_in_bracket else str(item[key]))

                record = " ".join(values)

                if record not in seen:
                    seen.add(record)
                    records.append(record)
                
            return "; ".join(records)
        
        def event_extract_list(values, field_id):
            if not isinstance(values, list):
                return values
            
            field_id = str(field_id)

            for item in values:
                item_field = str(item.get("fieldId"))

                if item_field == field_id:
                    value = item.get("textValue")

                    if isinstance(value, list):
                        return ", ".join(str(v) for v in value if v is not None)
                    
                    return value
            
            return None
        
        def get_awarded_organizations(suppliers):
            if not isinstance(suppliers, list):
                return None

            organizations = []

            for supplier in suppliers:
                if (
                    supplier.get("isAward") is True
                    and supplier.get("item", {}).get("itemType") == 4
                ):
                    invitation_id = supplier.get("invitationId")
                    if not invitation_id:
                        continue

                    # Your existing API function
                    event_id = supplier.get("eventId")
                    response = self.__raise_request(endpoint=f"/events/{event_id}/supplierInvitations/{invitation_id}", payload_name="response_itself", no_loop=True)[0]

                    organization = (
                        response.get("mainContact", {})
                                .get("organization")
                    )

                    if organization:
                        organizations.append(organization)

            return ", ".join(organizations)

        def explode_and_flatten(df: pd.DataFrame, column: str) -> pd.DataFrame:
            """Explode a column containing a list of dictionaries and flatten it."""

            data = df.copy()

            # # Convert string representations back to lists if needed
            # data[column] = data[column].apply(
            #     lambda x: ast.literal_eval(x) if isinstance(x, str) else x
            # )

            exploded = data.explode(column, ignore_index=True)

            flattened = pd.json_normalize(exploded[column])
            flattened.rename(columns={col: f"{column}_{col}" for col in flattened.columns}, inplace=True)  

            return exploded.drop(columns=column).join(flattened)

        def download_messages_attachment(record, sharepoint:SharePointClient):
            if pd.isna(record.get("attachments_id")) or record.get("attachments_id") == "" or pd.isnull(record.get("attachments_id")):
                return record

            project_id = record["project_id"]
            event_id = record["event_id"]
            message_id = record["messageId"]
            attachment_id = record["attachments_id"]
            attachment_filename = record["attachments_fileName"]

            endpoint = f"/events/{event_id}/messages/{message_id}/attachments/{attachment_id}/content"

            response = self.__raise_request(endpoint=endpoint, payload_name="document", timeout=150, no_loop=True, stream=True)

            file_location = sharepoint.create_folder(f"Sourcing/{project_id}/{event_id}/Messages")

            record["attachments_file_path"] = sharepoint.upload_stream_chunks(api_response=response, remote_folder_location=file_location, target_filename=attachment_filename)

            return record
        
        def download_content_attachment(record, sharepoint:SharePointClient):
            if pd.isna(record.get("attachment_id")) or record.get("attachment_id") == "" or pd.isnull(record.get("attachment_id")):
                return record

            project_id = record["project_id"]
            event_id = record["event_id"]
            invitation_id = record["invitation_id"]
            item_id = record["item_id"]
            field_id = record["term_field_id"]
            attachment_id = record["attachment_id"]
            attachment_filename = record["attachment_file_name"]

            endpoint = f"/events/{event_id}/supplierBids/{invitation_id}/attachments/{attachment_id}/content"
            params = {"itemId": item_id, "fieldId": field_id}

            response = self.__raise_request(endpoint=endpoint, payload_name="document", timeout=150, no_loop=True, stream=True, additional_params=params)

            file_location = sharepoint.create_folder(f"Sourcing/{project_id}/{event_id}/Content")

            record["attachment_file_path"] = sharepoint.upload_stream_chunks(api_response=response, remote_folder_location=file_location, target_filename=attachment_filename)

            return record

        def extract_content_value(term, field_name):
            """
            Extract the value from a term irrespective of its type.
            """

            value = term.get("value", {})

            if "moneyValue" in value:
                return value["moneyValue"].get(field_name)

            if "supplierValue" in value:
                return value["supplierValue"].get(field_name)

            if "simpleValue" in value and field_name=="amount":
                return value["simpleValue"]
            
            if "simpleValues" in value and field_name=="amount":
                simpleValues = value["simpleValues"]
                if isinstance(simpleValues, list):
                    return ", ".join(simpleValues)
                return simpleValues
            
            if "bigDecimalValue" in value and field_name=="amount":
                return value["bigDecimalValue"]
            
            if "dateValue" in value and field_name=="amount":
                return value["dateValue"]
            
            if "addressValue" in value and field_name=="amount":
                address = value["addressValue"]
                return ", ".join(str(val) for val in address.values())

            if "quantityValue" in value:
                return value["quantityValue"].get(field_name)

            return None

        def _to_list(value):
            """
            Convert a string representation of a list back to a Python list.
            """
            if isinstance(value, list):
                return value

            if pd.isna(value):
                return []

            if isinstance(value, str):
                value = value.strip()

                if not value:
                    return []

                try:
                    parsed = ast.literal_eval(value)
                    return parsed if isinstance(parsed, list) else []
                except Exception:
                    return []

            return []

        def prepare_content_records(dfs: dict, merged_excel: str, processed_excel: str):
            """
            Parameters
            ----------
            dfs : dict
                {
                    "items": items_df,
                    "supplierBids": supplier_bids_df
                }

            merged_excel : str
                Cached merged excel.

            processed_excel : str
                Excel containing processed records.

            Returns
            -------
            pd.DataFrame
            """
            merged_excel = f"{self.__data_folder.strip("/")}/{self.__mode.lower()}_{merged_excel}.xlsx"
            processed_excel = f"{self.__data_folder.strip("/")}/{self.__mode.lower()}_{processed_excel}.xlsx"
            
            items = pd.json_normalize(dfs["sourcing_events_items"])
            supplier_bids = pd.json_normalize(dfs["sourcing_events_supplierBids"])

            # ----------------------------------------------------------
            # Load or create merged dataframe
            # ----------------------------------------------------------
            if os.path.exists(merged_excel):

                merged = pd.read_excel(merged_excel)

                for col in ("item.terms", "item.rollUpTerms"):
                    if col in merged.columns:
                        merged[col] = merged[col].apply(_to_list)

            else:

                merged = items[
                            [
                                "itemId",
                                "title",
                                "event_id",
                                "project_id",
                                "supplierDisplayNumber",
                                "buyerDisplayNumber",
                                "parentItem",
                                "description",
                            ]
                        ].merge(
                        supplier_bids,
                        on="itemId",
                        how="left",
                        suffixes=("", "_bids")
                    )

                merged.to_excel(merged_excel, index=False)

            # ----------------------------------------------------------
            # No processed file
            # ----------------------------------------------------------
            if (
                not os.path.exists(processed_excel)
                or os.path.getsize(processed_excel) == 0
            ):
                return merged

            processed = pd.read_excel(processed_excel)

            if processed.empty:
                return merged

            # ----------------------------------------------------------
            # Remove processed records
            # ----------------------------------------------------------
            processed_keys = set(
                zip(
                    processed["item_id"],
                    processed["invitation_id"],
                )
            )

            mask = [
                (item_id, invitation_id) not in processed_keys
                for item_id, invitation_id in zip(
                    merged["itemId"],
                    merged["invitationId"],
                )
            ]

            return merged.loc[mask].reset_index(drop=True)

        def prepare_contents(dfs: dict, merged_excel: str):
            """
            Returns merged item/supplierBid dataframe.

            If contents_merged.xlsx exists it is reused.
            Otherwise it is recreated.

            Already processed (itemId, invitationId) combinations
            are filtered out.
            """

            merged_excel = (
                f"{self.__data_folder.strip('/')}/{self.__mode.lower()}_{merged_excel}.xlsx"
            )

            items = pd.json_normalize(dfs["sourcing_events_items"])
            supplier_bids = pd.json_normalize(dfs["sourcing_events_supplierBids"])

            # -------------------------------------------------------
            # Load cached merged dataframe
            # -------------------------------------------------------

            if os.path.exists(merged_excel):

                merged = pd.read_excel(merged_excel)

            else:

                merged = items.merge(
                    supplier_bids,
                    on="itemId",
                    how="left",
                    suffixes=("", "_bid"),
                )

                merged.to_excel(merged_excel, index=False)

            # -------------------------------------------------------
            # Convert list columns back to lists
            # -------------------------------------------------------

            for col in ("item.terms", "item.rollUpTerms"):

                if col in merged.columns:
                    merged[col] = merged[col].apply(_to_list)

            return merged

        def flatten_content_records(merged: pd.DataFrame, supplierInvitations: pd.DataFrame):
            """
            Flatten sourcing content records using pandas operations.

            Output:
                contents_flattened_no_attachments.xlsx

            Does not download attachments.
            """

            # ------------------------------------------------------------
            # Prepare terms
            # ------------------------------------------------------------

            merged = merged.copy()

            merged["terms"] = np.where(
                merged["item.terms"].apply(
                    lambda x: isinstance(x, list) and len(x) > 0
                ),
                merged["item.terms"],
                merged["item.rollUpTerms"],
            )

            merged["terms"] = merged["terms"].apply(
                lambda x: x if isinstance(x, list) else []
            )


            # ------------------------------------------------------------
            # Explode terms
            # ------------------------------------------------------------

            flat = (
                merged
                .explode("terms", ignore_index=True)
            )


            # ------------------------------------------------------------
            # Supplier details merge
            # ------------------------------------------------------------

            supplier_lookup = (
                supplierInvitations[
                    [
                        "invitationId",
                        "mainContact.name",
                        "mainContact.orgName",
                    ]
                ]
                .drop_duplicates(
                    subset=["invitationId"],
                    keep="first"
                )
                .rename(
                    columns={
                        "mainContact.name": "supplier_name",
                        "mainContact.orgName":
                            "supplier_organization_name",
                    }
                )
            )


            flat = flat.merge(
                supplier_lookup,
                on="invitationId",
                how="left",
            )


            # ------------------------------------------------------------
            # Extract term fields
            # ------------------------------------------------------------

            flat["term_field_id"] = flat["terms"].apply(
                lambda x:
                    x.get("fieldId")
                    if isinstance(x, dict)
                    else None
            )


            flat["term_title"] = flat["terms"].apply(
                lambda x:
                    x.get("title")
                    if isinstance(x, dict)
                    else None
            )


            flat["term_type"] = flat["terms"].apply(
                lambda x:
                    x.get("valueTypeName")
                    if isinstance(x, dict)
                    else None
            )


            flat["value"] = flat["terms"].apply(
                lambda x:
                    extract_content_value(x, "amount")
                    if isinstance(x, dict)
                    else None
            )


            flat["currency"] = flat["terms"].apply(
                lambda x:
                    extract_content_value(x, "currency")
                    if isinstance(x, dict)
                    else None
            )


            # ------------------------------------------------------------
            # Extract attachment information
            # ------------------------------------------------------------

            def get_attachment(term):

                if not isinstance(term, dict):
                    return pd.Series(
                        {
                            "attachment_id": None,
                            "attachment_file_name": None,
                        }
                    )

                attachment = (
                    term
                    .get("value", {})
                    .get("attachmentValue")
                )

                if not attachment:
                    return pd.Series(
                        {
                            "attachment_id": None,
                            "attachment_file_name": None,
                        }
                    )


                return pd.Series(
                    {
                        "attachment_id": attachment.get("id"),
                        "attachment_file_name": attachment.get("fileName"),
                    }
                )


            attachments = flat["terms"].apply(get_attachment)

            flat[
                [
                    "attachment_id",
                    "attachment_file_name",
                ]
            ] = attachments



            flat["attachment_file_path"] = None


            # ------------------------------------------------------------
            # Rename columns
            # ------------------------------------------------------------

            flat = flat.rename(
                columns={
                    "itemId": "item_id",
                    "alternativeId": "alternative_id",
                    "invitationId": "invitation_id"
                }
            )


            # ------------------------------------------------------------
            # Keep only required columns
            # ------------------------------------------------------------

            columns = [
                "item_id",
                "title",
                "event_id",
                "project_id",

                "alternative_id",
                "invitation_id",

                "supplierDisplayNumber",
                "buyerDisplayNumber",

                "parentItem",
                "description",

                "term_field_id",
                "term_title",
                "term_type",

                "value",
                "currency",

                "supplier_name",
                "supplier_organization_name",

                "attachment_id",
                "attachment_file_name",
                "attachment_file_path",
            ]


            # only select existing columns
            columns = [
                c for c in columns
                if c in flat.columns
            ]


            flat = flat[columns]


            flat = flat.rename(
                columns={
                    "supplierDisplayNumber":
                        "supplier_display_number",

                    "buyerDisplayNumber":
                        "buyer_display_number",

                    "parentItem":
                        "parent_item",
                }
            )


            # ------------------------------------------------------------
            # Export intermediate file
            # ------------------------------------------------------------

            self.export_to_excel(
                flat,
                "contents_flattened_no_attachments",
            )


            return flat

        if type == "SOURCING":
            data_name = "sourcing_metadata_details"
            self.logger.start_phase(f"Extracting Key Metrics for {data_name}")
            try:
                df = pd.json_normalize(data[data_name])
                key_cols = [
                    "internalId",
                    "title",
                    "departments",
                    "commodities",
                    "regions",
                    "flattenedOwnerUsers",
                    "permissions",
                    "state",
                    "executionStrategy",
                    "sourcingMechanism",
                    "processStatus",
                    "projectReason",
                    "businessSystem.purchasingOrganization",
                    "businessSystem.purchasingGroup",
                    "businessSystem.companyCode",
                    "businessSystem.paymentTerms",
                    "businessSystem.documentType",
                    "businessSystem.documentCategory"
                ]
                df = df.reindex(columns=key_cols)
                
                df["commodities"] = df["commodities"].apply(format_list, args=(["name", "uniqueName", "domain"], ["domain"]))
                df["departments"] = df["departments"].apply(format_list, args=(["name", "uniqueName", "domain"], ["domain"]))
                df["regions"] = df["regions"].apply(format_list, args=(["name", "uniqueName", "domain"], ["domain"]))
                df["flattenedOwnerUsers"] = df["flattenedOwnerUsers"].apply(format_list, args=(["name"], []))
                df["businessSystem.purchasingOrganization"] = df["businessSystem.purchasingOrganization"].apply(format_list, args=(["key", "value"], []))
                df["businessSystem.purchasingGroup"] = df["businessSystem.purchasingGroup"].apply(format_list, args=(["key", "value"], []))
                df["businessSystem.companyCode"] = df["businessSystem.companyCode"].apply(format_list, args=(["key", "value"], []))
                df["businessSystem.paymentTerms"] = df["businessSystem.paymentTerms"].apply(format_list, args=(["key", "value"], []))
                df["businessSystem.documentType"] = df["businessSystem.documentType"].apply(format_list, args=(["key", "value"], []))
                df["businessSystem.documentCategory"] = df["businessSystem.documentCategory"].apply(format_list, args=(["key", "value"], []))

                df["permissions"] = df["permissions"].str.join(", ")

                df = df.rename(columns={
                    "internalId": "project_id",
                    "commodities": "category",
                    "flattenedOwnerUsers": "user_groups",
                    "permissions": "user_permissions",
                    "state": "project_state",
                    "executionStrategy": "execution_strategy",
                    "sourcingMechanism": "resourced_by",
                    "processStatus": "process_status",
                    "projectReason": "project_reason",
                    "businessSystem.purchasingOrganization": "purchasing_organization",
                    "businessSystem.purchasingGroup": "purchasing_group",
                    "businessSystem.companyCode": "company_code",
                    "businessSystem.paymentTerms": "payment_terms",
                    "businessSystem.documentType": "document_type",
                    "businessSystem.documentCategory": "document_category"
                })

                duplicates = df[df.duplicated(subset=["project_id"])]
                df = df.drop_duplicates(subset=["project_id"], keep="first")
                self.logger.info(f"Number of Duplicate Records Removed: {len(duplicates)}")
                self.export_to_excel(duplicates, f"sourcing_project_duplicates")
                self.logger.info(f"Check sourcing_project_duplicates file to know more about duplicae contracts!")

                # key_metrics_data[data_name] = df.to_dict(orient="records")
                key_metrics_data[data_name] = df

                self.logger.success(f"{data_name} key metrics extracted")

            except Exception as e:
                self.logger.error(f"Error: {e}")
                return {}            
        elif type == "EVENTS":
            data_name = "sourcing_event_list"
            ## Need to handle for duplicates
            self.logger.start_phase(f"Extracting Key Metrics for {data_name}")

            try: 
                events_key_fields = ["title", "owner.name", "commodities", "project_id", "targetSavingPct", "eventTypeName", "contractEffectiveDate", "event_id"]
                key_events = pd.json_normalize(data["sourcing_events_metadata"]).reindex(columns=events_key_fields)

                events_project_key_fields = ["state", "internalId", "externalFields", "businessSystem.purchasingGroup"]
                events_project_metadata = pd.json_normalize(data["sourcing_event_project_metadata"]).reindex(columns=events_project_key_fields)
                key_events = key_events.merge(events_project_metadata, left_on="project_id", right_on="internalId", how="left").drop(columns=["internalId"])

                events_awards_key_fields = ["event_id", "supplierBids"]
                events_awards = pd.DataFrame(data["sourcing_events_awards"]).reindex(columns=events_awards_key_fields)
                key_events = key_events.merge(events_awards, left_on="event_id", right_on="event_id", how="left")

                key_events.rename(columns={
                    "owner.name": "owner_name",
                    "commodities": "category",
                    "targetSavingPct": "target_savings",
                    "eventTypeName": "event_type",
                    "contractEffectiveDate": "contract_eff_date",
                    "state": "project_status",
                    "externalFields": "purchasing_organization",
                    "businessSystem.purchasingGroup": "purchasing_group",
                    "supplierBids": "supplier"
                }, inplace=True)

                key_events["category"] = key_events["category"].apply(format_list, args=(["name"], []))
                key_events["purchasing_group"] = key_events["purchasing_group"].apply(format_list, args=(["value"], []))
                key_events["purchasing_organization"] =  key_events["purchasing_organization"].apply(lambda x: event_extract_list(x, "cus_PurchasingOrganization"))
                key_events["supplier"] = key_events["supplier"].apply(get_awarded_organizations)

                key_events["contract_eff_date"] = pd.to_datetime(key_events["contract_eff_date"]).dt.tz_localize(None)

                duplicates = key_events[key_events.duplicated(subset=["event_id"])]
                key_events = key_events.drop_duplicates(subset=["event_id"], keep="first")
                self.logger.info(f"Number of Duplicate Records Removed: {len(duplicates)}")
                self.export_to_excel(duplicates, "sourcing_events_duplicates")
                self.logger.info(f"Check sourcing_events_duplicates file to know more about duplicae contracts!")

                key_metrics_data[data_name] = key_events

                self.logger.success(f"{data_name} data extracted!")
            except Exception as e:
                self.logger.error(f"Error: {e}")
                return {}
        elif type == "DOCUMENT":
            data_name = "sourcing_document_file_registry"
            table_name = "sourcing_document_details"
            self.logger.start_phase(f"Extracting Key Metrics for {data_name}")
            try:
                df = pd.json_normalize(data[data_name])

                duplicates = df[df.duplicated(subset=["document_id"])]
                df = df.drop_duplicates(subset=["document_id"], keep="first")
                self.logger.info(f"Number of Duplicate Records Removed: {len(duplicates)}")
                self.export_to_excel(duplicates, "sourcing_document_duplicates")
                self.logger.info(f"Check sourcing_document_duplicates file to know more about duplicae contracts!")

                # key_metrics_data[table_name] = df.to_dict(orient="records")
                key_metrics_data[table_name] = df

                self.logger.success(f"{data_name} key metrics extracted")

            except Exception as e:
                self.logger.error(f"Error: {e}")
                return {}            
        elif type == "MESSAGE":
            sharepoint = SharePointClient(mode=self.__mode, logger=self.logger)
            data_name = "sourcing_events_messages"
            table_name = "sourcing_events_messages"
            self.logger.start_phase(f"Extracting Key Metrics for {data_name}")

            try:
                df = pd.json_normalize(data[data_name])

                df["participants"] = df["participants"].apply(format_list, args=(["name", "emailAddress", "uniqueName"], ["emailAddress", "uniqueName"]))
                df["teamUsers"] = df["teamUsers"].apply(format_list, args=(["name", "emailAddress", "uniqueName"], ["emailAddress", "uniqueName"]))
                df["viewers"] = df["viewers"].apply(format_list, args=(["name", "emailAddress", "uniqueName"], ["emailAddress", "uniqueName"]))
                df["labels"] = df["labels"].apply(format_list, args=(["displayName", "uniqueName", "description"], ["uniqueName", "description"]))
                df["createDate"] = pd.to_datetime(df["createDate"]).dt.tz_localize(None)
    
                df = explode_and_flatten(df, "attachments")
                df = df.apply(lambda record: download_messages_attachment(record, sharepoint), axis=1)

                key_metrics_data[table_name] = df

                self.logger.success(f"{data_name} key metrics extracted")

            except Exception as e:
                self.logger.error(f"Error: {e}")
                return {}
        elif type == "CONTENT_OBSOLETE":
            sharepoint = SharePointClient(mode=self.__mode, logger=self.logger)
            table_name = "sourcing_events_contents"
            self.logger.start_phase(f"Extracting Key Metrics for {table_name}")

            supplierInvitations = self.export_from_excel("sourcing_events_supplierInvitations_stg") 
            if supplierInvitations is None:
                supplierInvitations = pd.json_normalize(data["sourcing_events_supplierInvitations"])

            supplierDetails = (
                supplierInvitations.dropna(subset=["invitationId"])
                .drop_duplicates(subset=["invitationId"], keep="first")
                .set_index("invitationId")[["mainContact.name", "mainContact.orgName"]]
                .rename(columns={"mainContact.name": "name", "mainContact.orgName": "orgName"})
                .to_dict(orient="index")
            )

            merged = prepare_content_records(dfs=data, merged_excel="contents_merged", processed_excel="sourcing_events_contents")
            self.export_to_excel(merged, "contents_merged_filtered")
            rows = []

            for index, row in merged.iterrows():
                try: 
                    self.logger.item(f"Record: {index+1}/{len(merged)}", f" Extracting Content Details [Event: {row["event_id"]} :: Item: {row["itemId"]}] :: InvitationId: {row.get("invitationId")}")

                    item_terms = row.get("item.terms")
                    rollup_terms = row.get("item.rollUpTerms")

                    if isinstance(item_terms, (list, np.ndarray)) and len(item_terms) > 0:
                        terms = item_terms
                    elif isinstance(rollup_terms, (list, np.ndarray)) and len(rollup_terms) > 0:
                        terms = rollup_terms
                    else:
                        terms = []

                    if len(terms) > 0:
                        for term in terms:

                            record = {
                                "item_id": row["itemId"],
                                "title": row.get("title", row.get("item.title")),
                                "event_id": row["event_id"],
                                "project_id": row["project_id"],
                                "alternative_id": row.get("alternativeId"),
                                "invitation_id": row.get("invitationId"),
                                "supplier_display_number": row.get("supplierDisplayNumber"),
                                "buyer_display_number": row.get("buyerDisplayNumber"),
                                "parent_item": row.get("parentItem"),
                                "description": row.get("description"),

                                "term_field_id": term.get("fieldId"),
                                "term_title": term.get("title"),
                                "term_type": term.get("valueTypeName"),

                                "value": extract_content_value(term, "amount"),
                                "currency": extract_content_value(term, "currency"),

                                "supplier_name": supplierDetails.get(row.get("invitationId"), {}).get("name"),
                                "supplier_organization_name": supplierDetails.get(row.get("invitationId"), {}).get("orgName"),

                                "attachment_id": None,
                                "attachment_file_name": None,
                                "attachment_file_path": None,
                            }

                            # Attachment response from supplier
                            attachment = (
                                term.get("value", {})
                                    .get("attachmentValue")
                            )

                            if attachment:
                                record["attachment_id"] = attachment.get("id")
                                record["attachment_file_name"] = attachment.get("fileName")

                            record = download_content_attachment(record=record, sharepoint=sharepoint)
                            self.update_to_excel([record], "sourcing_events_contents")
                            rows.append(record)
                    else:
                        record = {
                            "item_id": row["itemId"],
                            "title": row.get("title", row.get("item.title")),
                            "event_id": row["event_id"],
                            "project_id": row["project_id"],
                            "alternative_id": row.get("alternativeId"),
                            "invitation_id": row.get("invitationId"),
                            "supplier_display_number": row.get("supplierDisplayNumber"),
                            "buyer_display_number": row.get("buyerDisplayNumber"),
                            "parent_item": row.get("parentItem"),
                            "description": row.get("description"),

                            "term_field_id": None,
                            "term_title": None,
                            "term_type": None,

                            "value": None,
                            "currency": None,

                            "supplier_name": supplierDetails.get(row.get("invitationId"), {}).get("name"),
                            "supplier_organization_name": supplierDetails.get(row.get("invitationId"), {}).get("orgName"),

                            "attachment_id": None,
                            "attachment_file_name": None,
                            "attachment_file_path": None,
                        }

                        self.update_to_excel([record], "sourcing_events_contents")
                        rows.append(record)  
                except Exception as e:
                    self.logger.error(message=f"Error Extracting Content: {e}", item_id=f"itemId: {row["itemId"]}") 
                    self.logger.error(message=f"Terms: {terms}", item_id=f"itemId: {row["itemId"]}")
                    continue               

            flat_df = self.export_from_excel(excel_file="sourcing_events_contents")
            if flat_df is None:
                flat_df = pd.DataFrame(rows)
            # flat_df = flat_df.apply(lambda record: download_content_attachment(record, sharepoint), axis=1)

            key_metrics_data[table_name] = flat_df
        elif type == "CONTENT":

            sharepoint = SharePointClient(
                mode=self.__mode,
                logger=self.logger
            )

            table_name = "sourcing_events_contents"

            self.logger.start_phase(
                f"Extracting Key Metrics for {table_name}"
            )


            # ------------------------------------------------------------
            # Supplier invitations
            # ------------------------------------------------------------

            supplierInvitations = (
                self.export_from_excel(
                    "sourcing_events_supplierInvitations_stg"
                )
            )


            if supplierInvitations is None:

                supplierInvitations = pd.json_normalize(
                    data["sourcing_events_supplierInvitations"]
                )


            # ------------------------------------------------------------
            # Prepare merged data
            # ------------------------------------------------------------

            merged = prepare_contents(
                dfs=data,
                merged_excel="contents_merged"
            )


            self.export_to_excel(
                merged,
                "contents_merged_processed"
            )


            # ------------------------------------------------------------
            # Flatten records
            # ------------------------------------------------------------

            flat_df = flatten_content_records(
                merged,
                supplierInvitations
            )


            # ------------------------------------------------------------
            # Load existing processed attachments
            # ------------------------------------------------------------

            processed = self.export_from_excel(
                table_name
            )


            if processed is not None and not processed.empty:

                attachment_map = (
                    processed
                    .dropna(
                        subset=[
                            "attachment_id",
                            "attachment_file_path"
                        ]
                    )
                    .drop_duplicates(
                        subset=["attachment_id"]
                    )
                    .set_index(
                        "attachment_id"
                    )["attachment_file_path"]
                )


                flat_df["attachment_file_path"] = (
                    flat_df["attachment_id"]
                    .map(attachment_map)
                )


            else:

                flat_df["attachment_file_path"] = None



            # ------------------------------------------------------------
            # Download missing attachments only
            # ------------------------------------------------------------

            download_mask = (
                flat_df["attachment_id"].notna()
                &
                (
                    flat_df["attachment_file_path"].isna()
                    |
                    (flat_df["attachment_file_path"] == "")
                )
            )


            pending_downloads = flat_df[download_mask]


            self.logger.info(
                f"Attachments pending download: {len(pending_downloads)}"
            )


            for index, record in pending_downloads.iterrows():

                try:
                    self.logger.item(f"Document: {index+1}/{len(pending_downloads)}", f"Downloading Attachment [Id: {record.get("attachment_id")}]")

                    updated_record = download_content_attachment(
                        record=record.to_dict(),
                        sharepoint=sharepoint
                    )


                    flat_df.loc[index, "attachment_file_path"] = (
                        updated_record["attachment_file_path"]
                    )


                    # ----------------------------------------------------
                    # Immediately update excel
                    # ----------------------------------------------------

                    self.update_to_excel(
                        [updated_record],
                        table_name
                    )


                except Exception as e:

                    self.logger.error(
                        message=f"Attachment download failed: {e}",
                        item_id=f"attachment_id={record['attachment_id']}"
                    )



            # ------------------------------------------------------------
            # Final export
            # ------------------------------------------------------------

            self.export_to_excel(
                flat_df,
                "sourcing_events_contents_key"
            )


            # ------------------------------------------------------------
            # Add to metrics
            # ------------------------------------------------------------

            key_metrics_data[table_name] = flat_df
        else:
            self.logger.error("Invalied Extraction Type! ['SOURCING' or 'EVENTS' or 'DOCUMENT' or 'MESSAGE' or 'CONTENT']")

        return key_metrics_data     

    ## Export to Excel
    def export_to_excel(self, data, name:str):
        try: 
            file_name = f"{self.__data_folder}{self.__mode.lower()}_{name}.xlsx"
            if isinstance(data, pd.DataFrame):
                data.to_excel(file_name, index=False)
            else: 
                pd.json_normalize(data).to_excel(file_name, index=False)

            self.logger.success(f"{name} data exported to Excel")
        except Exception as e:
            self.logger.error(f"Error while exporting to Excel", e, name)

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

        excel_path = Path(self.__data_folder) / f"{self.__mode.lower()}_{excel_file}.xlsx"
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

        excel_path = f"{self.__data_folder.strip("/")}/{self.__mode.lower()}_{excel_file}.xlsx"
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

        excel_path = Path(f"{self.__data_folder.strip("/")}/{self.__mode.lower()}_{excel_file}.xlsx")

        if not excel_path.exists():
            self.logger.warning(f"{excel_file} file not exist in the data folder")
            return None
        
        if sheet_name is None:
            return pd.read_excel(excel_path)
        
        return pd.read_excel(excel_path, sheet_name=sheet_name)