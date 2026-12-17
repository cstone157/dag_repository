# dags/common/assets.py
from pathlib import Path
from airflow.sdk import Asset

PDF_TEXT_PATH = Path("/opt/airflow/data/pdf_text.txt")

PDF_TEXT = Asset(
    name="PDF_TEXT",
    uri=PDF_TEXT_PATH.as_uri(),  # file:///opt/airflow/data/pdf_text.txt
)