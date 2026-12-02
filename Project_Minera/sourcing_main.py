from sourcing.sourcing_project.sourcing_project import SorucingProject
from sourcing.sourcing_project.k_sourcing_project_extractor import AribaSourcingExtractor
from sourcing.sourcing_event.sourcing_event import SourcingEvent
from utils.phase_logger import PhaseLogger
from typing import Literal


def sourcing(mode:Literal["PROD", "TEST"], test_run:bool):
    
    logger = PhaseLogger("./sourcing/sourcing_event/logs", "log_sourcing")

    sp = AribaSourcingExtractor(mode, test_run, logger)
    se = SourcingEvent(mode, test_run, logger)

    ### --- Extract IDs --- ###

    # raw_project_list = sp.fetch_project_list()
    # project_ids = [
    #     str(p.get("internalId")).strip()
    #     for p in raw_project_list if p.get("internalId")
    # ]

    event_ids = se.fetch_sourcing_event_ids({"$top": "2"}) # if it is test run, only specified number of event ids will be fetched
    # event_ids = {"WS5375058379": ["Doc5531807385"]} # Message attachment - prod
    # event_ids = {"WS1390847861": ["Doc1577084159"]} # Content attachment - prod

    ### --- Extract Data --- ###

    # # ["WS3319939758", "WS3300406031"]
    # sourcing_data = sp.fetch_all_deep_metadata(project_ids=project_ids)
    # sourcing_data["sourcing_list"] = raw_project_list
    
    # # {"WS2908901475": ["Doc2908901484"], "WS3177539925": ["Doc3177542740"], "WS5690780600": ["Doc5690780609"]}
    # print(event_ids.get("WS2612328801", []))
    # ['metadata', 'items', 'terms', 'tasks', 'supplierInvitations', 'supplierBids', 'bidSummary', 'awards', 'scenarios', 'rules', 'messages', 'auditLogs', 'rounds', 'grades']
    events_data = se.fetch_sourcing_event_details(event_ids=event_ids, required_data=[])

    # documents_data = sp.fetch_all_deep_metadata(project_ids=project_ids, required_data=["documents"])


    ### --- Staging Layer Upload --- ###

    # stage_data = {
    #     # **documents_data,
    #     # **sourcing_data,
    #     # **events_data
    # }

    # se.upload_data_to_sql(data={k: v for k, v in stage_data.items() if k != "sourcing_metadata_failed_ids"}, category="STAGE")

    ### --- Converting Stage Data to Excel --- ###

    # logger.start_phase("Convert Stage Sourcing and Events Details into Excel")
    
    # for key in stage_data.keys():
    #     se.export_to_excel(stage_data[key], f"{key}_stg")

    ### --- Key Layer Upload --- ###

    # key_sourcing = se.extract_key_metrics(data=sourcing_data, type="SOURCING")

    # events_data["sourcing_event_project_metadata"] = sp.fetch_all_deep_metadata(project_ids=event_ids.keys(), required_data=["metadata"]).get("sourcing_metadata_details",[])
    # key_events = se.extract_key_metrics(data=events_data, type="EVENTS")

    # # ["WS1004261129", "WS1006521750"] # documents
    # key_documents = se.extract_key_metrics(data=documents_data, type="DOCUMENT")

    # key_messages = se.extract_key_metrics(events_data, type="MESSAGE")

    key_content = se.extract_key_metrics(events_data, type="CONTENT")

    key_data = {
        # **key_sourcing,
        # **key_events,
        # **key_documents,
        # **key_messages,
        **key_content
    }

    # se.upload_data_to_sql(data=key_data, category="KEY")

    ### --- Convert Key Data to Excel --- ###
    
    logger.start_phase("Convert Key Sourcing and Events Details into Excel")

    for key in key_data.keys():
        se.export_to_excel(key_data[key], f"{key}_key")

    ### --- ID Match Test --- ###

    # logger.info(f"Total project ids fetched in sourcing: {len(project_ids)}")
    # logger.info(f"Total project ids fetched in events: {len(event_ids.keys())}")

    # match_count = sum(id in project_ids for id in event_ids.keys())
    # unmatched_ids = [id for id in event_ids.keys() if id not in project_ids]
    # matched_ids = [id for id in event_ids.keys() if id in project_ids]

    # logger.info(f"Matched Ids: {match_count}")
    # logger.info(f"Unmatched Ids: {unmatched_ids}")
    # logger.info(f"Matched Ids: {matched_ids}")

    return logger.close()

if __name__ == "__main__":
    sourcing("PROD", False)