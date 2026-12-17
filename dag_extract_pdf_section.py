# dags/dag_extract_pdf_section.py
import json
import re
import tempfile
from datetime import datetime
from pathlib import Path

from airflow.models.param import Param
from airflow.providers.sftp.hooks.sftp import SFTPHook
from airflow.sdk import dag, task
from pypdf import PdfReader

from common.assets import PDF_TEXT, PDF_TEXT_PATH


@dag(
    dag_id="sftp_pdf_section_to_asset",
    start_date=datetime(2025, 1, 1),
    schedule=None,  # Trigger manually or via API with target section/file params
    catchup=False,
    params={
        "remote_pdf_path": Param("/incoming/document.pdf", type="string"),
        "section_number": Param("1.1", type="string"),
        "sftp_conn_id": Param("sftp_default", type="string"),
    },
    tags=["sftp", "pdf", "asset-producer"],
)
def sftp_pdf_section_to_asset():
    @task(outlets=[PDF_TEXT])
    def fetch_and_extract_section(**context) -> str:
        params = context["params"]
        remote_pdf_path: str = params["remote_pdf_path"]
        section_number: str = params["section_number"].strip()
        sftp_conn_id: str = params["sftp_conn_id"]

        # 1. Download PDF from SFTP into a temporary directory
        with tempfile.TemporaryDirectory() as tmpdir:
            local_pdf = Path(tmpdir) / Path(remote_pdf_path).name
            sftp_hook = SFTPHook(ssh_conn_id=sftp_conn_id)
            sftp_hook.retrieve_file(
                remote_full_path=remote_pdf_path,
                local_full_path=str(local_pdf),
            )

            # 2. Convert PDF pages to plain text
            reader = PdfReader(str(local_pdf))
            full_text = "\n".join(page.extract_text() or "" for page in reader.pages)

        # 3. Locate the requested numbered section (e.g., "1.1" or "2.1")
        #    Matches a line starting with the section number followed by whitespace/title
        start_pattern = re.compile(
            rf"(?m)^\s*{re.escape(section_number)}(?:\s+.*|$)"
        )
        start_match = start_pattern.search(full_text)
        if not start_match:
            raise ValueError(
                f"Section '{section_number}' not found in '{remote_pdf_path}'."
            )

        # Find the start of the next numbered section (e.g., "1.2 ", "2.0 ", "2 ")
        next_section_pattern = re.compile(
            r"(?m)^\s*\d+(?:\.\d+)*\.?\s+[A-Za-z]"
        )
        end_match = next_section_pattern.search(full_text, pos=start_match.end())

        section_text = (
            full_text[start_match.start() : end_match.start()]
            if end_match
            else full_text[start_match.start() :]
        ).strip()

        if not section_text:
            raise ValueError(f"Section '{section_number}' was empty.")

        # 4. Write extracted text and metadata to the Asset's backing location
        PDF_TEXT_PATH.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "source_file": remote_pdf_path,
            "section": section_number,
            "text": section_text,
        }
        PDF_TEXT_PATH.write_text(json.dumps(payload, indent=2), encoding="utf-8")

        return f"Extracted {len(section_text)} chars for section {section_number}"

    fetch_and_extract_section()


sftp_pdf_section_to_asset()