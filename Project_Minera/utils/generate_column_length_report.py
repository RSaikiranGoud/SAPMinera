import pandas as pd
from pathlib import Path

def generate_column_length_report(input_folder, output_file):
    """
    Creates an Excel workbook containing the maximum length
    of each column in every Excel file within a folder.
    """

    input_folder = Path(input_folder)

    excel_files = list(input_folder.glob("*.xlsx"))
    excel_files.extend(input_folder.glob("*.xls"))

    with pd.ExcelWriter(output_file, engine="openpyxl") as writer:

        for file in excel_files:

            try:
                df = pd.read_excel(file)

                result = []

                for column in df.columns:

                    max_length = (
                        df[column]
                        .fillna("")
                        .astype(str)
                        .str.len()
                        .max()
                    )

                    result.append({
                        "Field Name": column,
                        "Max Length": int(max_length) if pd.notna(max_length) else 0
                    })

                result_df = pd.DataFrame(result)

                sheet_name = file.stem[:31]  # Excel sheet name limit

                result_df.to_excel(
                    writer,
                    sheet_name=sheet_name,
                    index=False
                )

                print(f"Processed: {file.name}")

            except Exception as ex:
                print(f"Failed: {file.name} - {ex}")

    print(f"\nReport generated: {output_file}")

generate_column_length_report("./sourcing/sourcing_event/data", "./sourcing/sourcing_event/field_length_report.xlsx")
