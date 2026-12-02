"""
Read-only SAP Ariba sourcing event message exporter.

Reads rows from SQL Server table sourcing_events_messages, converts HTML
markup in the message body to readable plain text, and exports the result
to Excel.

This script executes SELECT statements only. It does not INSERT, UPDATE,
DELETE, TRUNCATE, or otherwise modify database records.
"""

import os
import re
import sys
from datetime import datetime
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from sqlalchemy import create_engine, inspect, text
from openpyxl import load_workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter


# ---------------------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------------------

# Run this script from the project root, or change this path if required.
ENV_FILE = Path("./.env.sourcingevent")

TABLE_NAME = "sourcing_events_messages"
TABLE_SCHEMA = os.getenv("SE_SCHEMA", "dbo")

# Optional override if the HTML body column in SQL has an unexpected name.
# Example: MESSAGE_COLUMN = "messageText"
MESSAGE_COLUMN = os.getenv("MESSAGE_COLUMN", "").strip() or None

OUTPUT_FOLDER = Path("./output")
OUTPUT_FILE_PREFIX = "sourcing_event_messages_readable"

# Candidate column names. The script detects the actual column from SQL metadata.
MESSAGE_COLUMN_CANDIDATES = [
    "message",
    "messageText",
    "message_text",
    "content",
    "body",
    "messageContent",
    "message_content",
    "text",
]

# Excel cells support a maximum of 32,767 characters.
EXCEL_CELL_LIMIT = 32767


# ---------------------------------------------------------------------
# HTML TO PLAIN TEXT
# ---------------------------------------------------------------------

def html_to_plain_text(value):
    """
    Convert HTML markup into readable plain text.

    - Keeps paragraph and line breaks.
    - Keeps bullet/list content.
    - Converts HTML tables into readable pipe-separated rows.
    - Removes HTML tags and styling attributes.
    - Does NOT translate the message language.
    """
    if value is None:
        return ""

    # Handle non-string values safely.
    if not isinstance(value, str):
        value = str(value)

    if not value.strip():
        return ""

    soup = BeautifulSoup(value, "html.parser")

    # Remove content that should not appear in the readable message.
    for unwanted in soup(["script", "style", "head", "title"]):
        unwanted.decompose()

    # Convert each HTML table into readable text, preserving its rows/cells.
    for table in soup.find_all("table"):
        table_lines = []

        for row in table.find_all("tr"):
            cells = row.find_all(["th", "td"], recursive=False)

            # Some HTML tables wrap cells inside tbody.
            if not cells:
                cells = row.find_all(["th", "td"])

            cell_values = [
                cell.get_text(" ", strip=True)
                for cell in cells
            ]

            if any(cell_values):
                table_lines.append(" | ".join(cell_values))

        table.replace_with("\n" + "\n".join(table_lines) + "\n")

    # Add line breaks for common block-level HTML elements.
    for tag in soup.find_all(["br"]):
        tag.replace_with("\n")

    for tag in soup.find_all(["p", "div", "li", "tr"]):
        tag.insert_before("\n")
        tag.insert_after("\n")

    # Extract text. A newline separator avoids words running together
    # when the source HTML has adjacent elements.
    result = soup.get_text(separator=" ", strip=True)

    # Decode entities (e.g. &nbsp;, &amp;) through BeautifulSoup and
    # normalise whitespace without destroying paragraph separation.
    result = result.replace("\xa0", " ")
    result = result.replace("\r", "\n")
    result = re.sub(r"[ \t\f\v]+", " ", result)
    result = re.sub(r" *\n *", "\n", result)
    result = re.sub(r"\n{3,}", "\n\n", result)

    return result.strip()


# ---------------------------------------------------------------------
# DATABASE CONNECTION
# ---------------------------------------------------------------------

def create_database_engine():
    """Create a SQL Server engine using the existing Ariba .env settings."""

    load_dotenv(dotenv_path=ENV_FILE, override=False)

    run_mode = os.getenv("RUN_MODE", "PROD").strip().upper()

    server = os.getenv("SE_SERVER")
    driver = os.getenv("SE_DRIVER", "ODBC Driver 17 for SQL Server")
    username = os.getenv("SE_USERNAME")
    password = os.getenv("SE_PASSWORD")

    if run_mode == "TEST":
        database = os.getenv("SE_DATABASE_T")
    else:
        database = os.getenv("SE_DATABASE")

    missing = [
        name for name, value in {
            "SE_SERVER": server,
            "SE_USERNAME": username,
            "SE_PASSWORD": password,
            "SE_DATABASE / SE_DATABASE_T": database,
        }.items()
        if not value
    ]

    if missing:
        raise ValueError(
            "Missing database configuration in the environment file: "
            + ", ".join(missing)
        )

    safe_username = quote_plus(username)
    safe_password = quote_plus(password)
    safe_driver = quote_plus(driver)

    connection_url = (
        f"mssql+pyodbc://{safe_username}:{safe_password}"
        f"@{server}/{database}?driver={safe_driver}"
    )

    return create_engine(
        connection_url,
        pool_pre_ping=True,
        future=True,
    )


# ---------------------------------------------------------------------
# SQL COLUMN DISCOVERY
# ---------------------------------------------------------------------

def find_column(columns, possible_names, description):
    """Find a real SQL column name, ignoring case."""

    lookup = {column.lower(): column for column in columns}

    for candidate in possible_names:
        if candidate.lower() in lookup:
            return lookup[candidate.lower()]

    raise ValueError(
        f"Could not identify the {description} column in "
        f"{TABLE_SCHEMA}.{TABLE_NAME}.\n"
        f"Available columns: {', '.join(columns)}\n"
        f"Set the appropriate MESSAGE_COLUMN value at the top of this script "
        f"or in the .env file."
    )


def get_required_columns(engine):
    """
    Read table metadata only, then identify the four columns needed.

    SQLAlchemy inspection reads database metadata; it does not modify data.
    """

    inspector = inspect(engine)

    if not inspector.has_table(TABLE_NAME, schema=TABLE_SCHEMA):
        raise ValueError(
            f"Table {TABLE_SCHEMA}.{TABLE_NAME} was not found."
        )

    columns = [
        column["name"]
        for column in inspector.get_columns(TABLE_NAME, schema=TABLE_SCHEMA)
    ]

    message_id_col = find_column(
        columns,
        ["messageId", "message_id", "messageid"],
        "message ID",
    )

    event_id_col = find_column(
        columns,
        ["event_id", "eventId", "eventid"],
        "event ID",
    )

    project_id_col = find_column(
        columns,
        ["project_id", "projectId", "projectid"],
        "project ID",
    )

    if MESSAGE_COLUMN:
        message_col = find_column(
            columns,
            [MESSAGE_COLUMN],
            "message body",
        )
    else:
        message_col = find_column(
            columns,
            MESSAGE_COLUMN_CANDIDATES,
            "message body",
        )

    return {
        "message_id": message_id_col,
        "event_id": event_id_col,
        "project_id": project_id_col,
        "original_message": message_col,
    }


# ---------------------------------------------------------------------
# READ-ONLY DATA EXTRACTION
# ---------------------------------------------------------------------

def read_messages(engine, selected_columns):
    """Read the required message fields using a SELECT statement only."""

    # Column names come from SQL Server metadata, not user input.
    quoted_columns = ", ".join(
        f"[{column.replace(']', ']]')}]"
        for column in selected_columns.values()
    )

    query = text(
        f"SELECT {quoted_columns} "
        f"FROM [{TABLE_SCHEMA}].[{TABLE_NAME}]"
    )

    # pandas read_sql_query executes the SELECT and returns the result.
    with engine.connect() as connection:
        df = pd.read_sql_query(query, connection)

    # Give the Excel output stable, readable column names.
    df.columns = list(selected_columns.keys())

    return df


# ---------------------------------------------------------------------
# EXCEL EXPORT
# ---------------------------------------------------------------------

def safe_excel_text(value):
    """Convert values to Excel-safe strings and respect Excel's cell limit."""

    if value is None or pd.isna(value):
        return ""

    value = str(value)

    if len(value) > EXCEL_CELL_LIMIT:
        value = (
            value[:EXCEL_CELL_LIMIT - 30]
            + "\n[TRUNCATED: Excel cell character limit]"
        )

    return value


def export_to_excel(df):
    OUTPUT_FOLDER.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_path = OUTPUT_FOLDER / f"{OUTPUT_FILE_PREFIX}_{timestamp}.xlsx"

    # Keep the requested column order.
    output_columns = [
        "message_id",
        "event_id",
        "project_id",
        "original_message",
        "transformed_message",
    ]
    df = df.reindex(columns=output_columns)

    # Write strings as text, not formulas.
    with pd.ExcelWriter(
        output_path,
        engine="openpyxl"
    ) as writer:
        df.to_excel(writer, sheet_name="Messages", index=False)

        worksheet = writer.sheets["Messages"]
        worksheet.freeze_panes = "A2"
        worksheet.auto_filter.ref = worksheet.dimensions

        # Header formatting.
        for cell in worksheet[1]:
            cell.font = Font(bold=True, color="FFFFFF")
            cell.fill = PatternFill(
                fill_type="solid",
                fgColor="1F4E78",
            )
            cell.alignment = Alignment(
                horizontal="center",
                vertical="center",
                wrap_text=True,
            )

        worksheet.row_dimensions[1].height = 30

        # Column widths.
        widths = {
            "A": 18,
            "B": 18,
            "C": 18,
            "D": 65,
            "E": 65,
        }

        for column, width in widths.items():
            worksheet.column_dimensions[column].width = width

        # Wrap long message text and align cells to the top.
        for row in worksheet.iter_rows(min_row=2):
            for cell in row:
                cell.alignment = Alignment(
                    vertical="top",
                    wrap_text=True,
                )

    return output_path


# ---------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------

def main():
    engine = None

    try:
        print("=" * 65)
        print("SAP ARIBA SOURCING EVENT MESSAGE HTML CONVERTER")
        print("Database mode: READ ONLY")
        print("=" * 65)

        print("\nConnecting to SQL Server...")
        engine = create_database_engine()

        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))

        print("Database connection successful.")

        print(f"\nInspecting {TABLE_SCHEMA}.{TABLE_NAME}...")
        selected_columns = get_required_columns(engine)

        print("Identified columns:")
        for output_name, sql_column in selected_columns.items():
            print(f"  {output_name}: {sql_column}")

        print("\nReading message records (SELECT only)...")
        df = read_messages(engine, selected_columns)

        print(f"Records retrieved: {len(df):,}")

        if df.empty:
            print("No message records were found. No Excel file was created.")
            return

        print("\nConverting HTML message content to readable text...")
        df["transformed_message"] = df["original_message"].apply(
            html_to_plain_text
        )

        # Make values safe for Excel and retain the original database content.
        for column in [
            "message_id",
            "event_id",
            "project_id",
            "original_message",
            "transformed_message",
        ]:
            df[column] = df[column].apply(safe_excel_text)

        print("\nCreating Excel output...")
        output_path = export_to_excel(df)

        print("\n" + "=" * 65)
        print("PROCESS COMPLETED")
        print("=" * 65)
        print(f"Records exported : {len(df):,}")
        print(f"Excel file       : {output_path.resolve()}")
        print("\nDatabase operations performed: SELECT only.")
        print("No database records were changed.")

    except Exception as exc:
        print("\nERROR: The process could not be completed.")
        print(f"Details: {exc}")
        raise

    finally:
        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    main()
