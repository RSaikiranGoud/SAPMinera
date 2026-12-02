
import os
import re
import argparse
import traceback
from pathlib import Path
from datetime import datetime

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text, URL


# ---------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------

load_dotenv(dotenv_path=f".env.supplierquestionnaire")

TABLE_NAME = "SupplierQuesionnaire"

REQUIRED_COLUMNS = [
    "file_name",
    "file_type",
    "file_path",
    "upload_status"
]

# Filename format:
# 6.10_Supplier Name,ACM_123456.pdf
# 6.11_Supplier Name,0000025016.pdf

FILENAME_PATTERN = re.compile(
    r"^(?P<question_number>\d+\.\d+)_.*,(?P<supplier_id>[^,]+)$"
)


# ---------------------------------------------------------
# DATABASE CONNECTION
# ---------------------------------------------------------

def create_db_engine():

    server = os.getenv("SQ_SERVER")
    database = os.getenv("SQ_DATABASE")
    driver = os.getenv(
        "SQ_DRIVER",
        "ODBC Driver 17 for SQL Server"
    )
    username = os.getenv("SQ_USERNAME")
    password = os.getenv("SQ_PASSWORD")

    if not all([server, database, username, password]):
        raise ValueError(
            "Missing database credentials in .env file."
        )

    connection_url = URL.create(
        "mssql+pyodbc",
        username=username,
        password=password,
        host=server,
        database=database,
        query={
            "driver": driver
        }
    )

    engine = create_engine(
        connection_url,
        pool_pre_ping=True
    )

    # Test database connection
    with engine.connect() as connection:
        connection.execute(text("SELECT 1"))

    print("Database connection successful!")

    return engine


# ---------------------------------------------------------
# EXTRACT QUESTION NUMBER AND SUPPLIER ID
# ---------------------------------------------------------

def extract_filename_details(file_name):

    if not file_name:
        return None, None

    filename = Path(str(file_name).strip()).name

    # Remove only the final extension
    filename_without_extension = Path(filename).stem

    match = FILENAME_PATTERN.match(
        filename_without_extension
    )

    if not match:
        return None, None

    question_number = match.group(
        "question_number"
    ).strip()

    supplier_id = match.group(
        "supplier_id"
    ).strip()

    return question_number, supplier_id


# ---------------------------------------------------------
# READ INPUT EXCEL
# ---------------------------------------------------------

def read_input_excel(file_path):

    if not os.path.exists(file_path):
        raise FileNotFoundError(
            f"Input Excel file not found: {file_path}"
        )

    df = pd.read_excel(
        file_path,
        dtype=str,
        keep_default_na=False
    )

    missing_columns = [
        col for col in REQUIRED_COLUMNS
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing Excel columns: {missing_columns}"
        )

    print(f"Total Excel records: {len(df)}")

    return df


# ---------------------------------------------------------
# UPDATE SUPPLIER QUESTIONNAIRE RECORD
# ---------------------------------------------------------

def update_database_record(
    engine,
    question_number,
    supplier_id,
    file_name,
    file_type,
    file_path
):

    update_query = text("""
        UPDATE AribaProduction.dbo.SupplierQuestionnaire
        SET
            file_name = :file_name,
            file_type = :file_type,
            file_path = :file_path
        WHERE
            question_number = :question_number
            AND supplier_id = :supplier_id
    """)

    parameters = {
        "question_number": question_number,
        "supplier_id": supplier_id,
        "file_name": file_name,
        "file_type": file_type,
        "file_path": file_path
    }

    # Each record gets its own transaction.
    # A failed record will not roll back previous updates.

    with engine.begin() as connection:

        result = connection.execute(
            update_query,
            parameters
        )

        return result.rowcount


# ---------------------------------------------------------
# PROCESS EXCEL RECORDS
# ---------------------------------------------------------

def process_records(engine, df):

    results = []

    total = len(df)

    for index, row in df.iterrows():

        excel_row = index + 2

        file_name = row["file_name"].strip()
        file_type = row["file_type"].strip()
        file_path = row["file_path"].strip()
        upload_status = row["upload_status"].strip()

        question_number = None
        supplier_id = None

        status = ""
        error_message = ""

        try:

            print(
                f"\nProcessing {index + 1}/{total}: "
                f"{file_name}"
            )

            # -----------------------------------------
            # Check SharePoint upload status
            # -----------------------------------------

            if upload_status.lower() != "success":

                status = "Skipped - Upload Not Successful"

                error_message = (
                    f"Original upload status: {upload_status}"
                )

            # -----------------------------------------
            # Extract filename information
            # -----------------------------------------

            else:

                question_number, supplier_id = (
                    extract_filename_details(file_name)
                )

                if not question_number or not supplier_id:

                    status = "Failed - Invalid Filename"

                    error_message = (
                        "Could not extract question_number "
                        "and supplier_id from filename."
                    )

                elif not file_name or not file_type or not file_path:

                    status = "Failed - Missing File Information"

                    error_message = (
                        "file_name, file_type or file_path is empty."
                    )

                else:

                    # ---------------------------------
                    # Update SQL record
                    # ---------------------------------

                    affected_rows = update_database_record(
                        engine=engine,
                        question_number=question_number,
                        supplier_id=supplier_id,
                        file_name=file_name,
                        file_type=file_type,
                        file_path=file_path
                    )

                    if affected_rows == 0:

                        status = "Not Found"

                        error_message = (
                            "No matching record found in "
                            "SupplierQuesionnaire."
                        )

                    elif affected_rows == 1:

                        status = "Success"

                        print(
                            f"Updated: {question_number} | "
                            f"{supplier_id}"
                        )

                    else:

                        status = (
                            f"Success - {affected_rows} Records Updated"
                        )

                        error_message = (
                            "Multiple database records matched "
                            "the question_number and supplier_id."
                        )

        except Exception as e:

            status = "Failed - Database/Error"

            error_message = str(e)

            print(f"Error: {error_message}")

        # ---------------------------------------------
        # Add processing result to report
        # ---------------------------------------------

        result_record = row.to_dict()

        result_record.update({
            "question_number": question_number or "",
            "supplier_id": supplier_id or "",
            "processing_status": status,
            "processing_error": error_message,
            "processed_at": datetime.now().isoformat()
        })

        results.append(result_record)

    return pd.DataFrame(results)


# ---------------------------------------------------------
# GENERATE OUTPUT REPORT
# ---------------------------------------------------------

def generate_report(results, output_path):

    output_file = Path(output_path)

    output_file.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    results.to_excel(
        output_file,
        index=False
    )

    print("\n" + "=" * 55)
    print("PROCESSING SUMMARY")
    print("=" * 55)

    print(f"Total Records: {len(results)}")

    print(
        f"Successful Updates: "
        f"{results['processing_status'].str.startswith('Success').sum()}"
    )

    print(
        f"Not Found: "
        f"{(results['processing_status'] == 'Not Found').sum()}"
    )

    print(
        f"Failed: "
        f"{results['processing_status'].str.startswith('Failed').sum()}"
    )

    print(
        f"Skipped: "
        f"{results['processing_status'].str.startswith('Skipped').sum()}"
    )

    print("=" * 55)

    print(f"\nReport generated: {output_file.resolve()}")


# ---------------------------------------------------------
# MAIN
# ---------------------------------------------------------

def main():

    parser = argparse.ArgumentParser(
        description="Update Supplier Questionnaire file metadata."
    )

    parser.add_argument(
        "--input",
        default="./input/sharepoint_upload_status.xlsx",
        help="Input SharePoint upload Excel file"
    )

    parser.add_argument(
        "--output",
        default="./output/supplier_questionnaire_update_report.xlsx",
        help="Output processing report"
    )

    args = parser.parse_args()

    engine = None

    try:

        print("\nSupplier Questionnaire Update Started")

        # 1. Connect to database
        engine = create_db_engine()

        # 2. Read input Excel
        df = read_input_excel(args.input)

        # 3. Process records
        results = process_records(
            engine,
            df
        )

        # 4. Generate report
        generate_report(
            results,
            args.output
        )

        print("\nProcessing Completed!")

    except Exception as e:

        print(f"\nApplication Error: {e}")

        traceback.print_exc()

    finally:

        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    main()
