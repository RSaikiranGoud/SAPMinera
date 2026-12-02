from contract_workspace.contract_workspace import ContractWorkspace
from contract_workspace.contract_documents.contract_documents import ContractDocuments
from utils.phase_logger import PhaseLogger
# from utils.generate_column_length_report import generate_column_length_report
import pandas as pd
import re

def contract_workspace(mode:str, test_run:bool):    
    ## ---------------------------------
    ## Contract Workspace
    ## ---------------------------------
    
    try: 
        logger = PhaseLogger("./contract_workspace/contract_documents/logs")
        cw = ContractWorkspace(mode, test_run, logger) 
        
        contract_workspaces = cw.fetch_contract_workspaces(path="/contractWorkspaces", additional_params={"$top": "4"})
        print(len(contract_workspaces))
        # if contract_workspaces is not None:
        #     control_char_regex = re.compile(r'[\x00-\x08\x0B\x0C\x0E-\x1F\x7F-\x9F]')

        #     def remove_control_chars(value):
        #         if isinstance(value, str):
        #             return control_char_regex.sub('', value)
        #         return value
            
        #     contract_workspaces = pd.DataFrame(contract_workspaces).map(remove_control_chars)

        #     cw.export_to_excel(contract_workspaces, "contract_metadata_prod")
        #     # contract_ids = [
        #     #     str(c.get("contractId")).strip()
        #     #     for c in contract_workspaces if c.get("contractId")
        #     # ]

        #     # ## Downloading contract documents and uploading the documents metadat into SQL            
        #     # cd = ContractDocuments(mode, test_run, logger)

        #     # key = "contract_id"
        #     # downloaded_contract_ids = cd.read_from_excel( excel_file="contract_documents_metadata", fields=[key]).get(key)
        #     # error_contract_ids = cd.read_from_excel( excel_file="contract_documents_error", fields=[key]).get(key)

        #     # processed_ids = {*(downloaded_contract_ids or []), *(error_contract_ids or [])}
        #     # unprocessed_ids = [id for id in contract_ids if id not in processed_ids]
        #     # logger.info(f"{len(processed_ids)} Processed Ids: {processed_ids}")
        #     # logger.info(f"{len(unprocessed_ids)} Unprocessed Ids: {unprocessed_ids}")

        #     # doc_metadata = cd.fetch_documents(unprocessed_ids)
        #     # downloaded_doc_metadata = cd.export_from_excel( excel_file="contract_documents_metadata")
        #     # if downloaded_doc_metadata is not None:
        #     #     doc_metadata = pd.concat([doc_metadata, downloaded_doc_metadata], ignore_index=True)
                
        #     # # cw.upload_data_to_sql(doc_metadata, "document")
        #     # # cw.export_to_excel(doc_metadata, "contract_documents_metadata")

        #     return logger.close()
                        
    except Exception as e:
        logger.error(f"Error in Contract Workspaces: {e}")
        logger.close()
    ## ---------------------------------

if __name__ == "__main__":
    contract_workspace("PROD", False)
