from zeep import Client
from zeep.transports import Transport
from zeep.plugins import HistoryPlugin
from zeep.helpers import serialize_object
from requests import Session
from requests.auth import HTTPBasicAuth
import base64
import io
import csv
import pandas as pd

WSDL_FILE = r"F:\Python_Code\Project_Minera\supplier_data\Production\SupplierConsolidatedProfileExport.wsdl"
USERNAME = "admin"
PASSWORD = "Ariba@minera26"
REALM_NAME = "amc-T"

OUTPUT_CSV = r"F:\Python_Code\Project_Minera\supplier_data\Production\supplier_profile_export.csv"
OUTPUT_XLSX = r"F:\Python_Code\Project_Minera\supplier_data\Production\supplier_profile_export.xlsx"

session = Session()
session.auth = HTTPBasicAuth(USERNAME, PASSWORD)

history = HistoryPlugin()
client = Client(
    wsdl=WSDL_FILE,
    transport=Transport(session=session),
    plugins=[history]
)

response = client.service.SupplierConsolidatedProfileExportOperation(
    WSSupplierProfileExportInputBean_Item={
        "item": {
            "RealmName": REALM_NAME,
            "FromDate": "1990-06-01T00:00:00",
            "ToDate": "2026-06-05T00:00:00"
        }
    }
)

resp = serialize_object(response)
item = resp["body"]["WSSupplierProfileExportOutputBean_Item"]["item"]

status = item["Status"]
error_message = item["ErrorMessage"]
mime_type = item["MimeType"]

print("Status:", status)
print("Message:", error_message)
print("MimeType:", mime_type)

if status == 0:
    supplier_file = item["SupplierProfileFile"]
    if isinstance(supplier_file, bytes):
        csv_bytes = supplier_file
    else:
        csv_bytes = base64.b64decode(supplier_file)

    csv_text = csv_bytes.decode("utf-8")

    # Parse CSV text properly into a DataFrame
    df = pd.read_csv(io.StringIO(csv_text))

    # 1) Save a clean .xlsx file � opens correctly in Excel, columns split properly, no quotes at all
    df.to_excel(OUTPUT_XLSX, index=False, engine="openpyxl")
    print("XLSX saved:", OUTPUT_XLSX)

    # 2) Save a clean CSV � only quotes fields that actually need it (contain a comma, quote, or newline)
    with open(OUTPUT_CSV, "w", encoding="utf-8", newline="") as f:
        f.write("sep=,\n")
        df.to_csv(
            f,
            index=False,
            lineterminator="\r\n",
            quoting=csv.QUOTE_MINIMAL  # only quotes when necessary, not every field
        )
    print("CSV saved:", OUTPUT_CSV)

else:
    print("API failed:")
    print(error_message)