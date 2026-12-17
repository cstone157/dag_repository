# dags/dag_pdf_text_to_neo4j.py
import json
import re
from datetime import datetime
from typing import Any

import requests
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.sdk import dag, task
from neo4j import GraphDatabase

from common.assets import PDF_TEXT, PDF_TEXT_PATH


@dag(
    dag_id="pdf_text_to_neo4j_graph",
    start_date=datetime(2025, 1, 1),
    schedule=[PDF_TEXT],  # Triggered automatically when PDF_TEXT is updated
    catchup=False,
    tags=["ollama", "neo4j", "nlp", "asset-consumer"],
)
def pdf_text_to_neo4j_graph():
    @task
    def load_pdf_text() -> dict[str, Any]:
        if not PDF_TEXT_PATH.exists():
            raise FileNotFoundError(f"Asset file not found at {PDF_TEXT_PATH}")
        return json.loads(PDF_TEXT_PATH.read_text(encoding="utf-8"))

    @task
    def extract_knowledge_with_ollama(doc_payload: dict[str, Any]) -> dict[str, Any]:
        ollama_url = Variable.get("ollama_base_url", default_var="http://ollama:11434")
        ollama_model = Variable.get("ollama_model", default_var="llama3.1")

        system_prompt = (
            "You are an information extraction engine. Extract keywords, named entities, "
            "and directed relationships from the provided text. "
            "Return ONLY valid JSON matching this exact schema:\n"
            "{\n"
            '  "keywords": ["string"],\n'
            '  "entities": [{"name": "string", "type": "PERSON|ORG|LOCATION|CONCEPT|PRODUCT|OTHER"}],\n'
            '  "relationships": [{"source": "string", "relation": "UPPER_SNAKE_CASE", "target": "string"}]\n'
            "}"
        )

        response = requests.post(
            f"{ollama_url.rstrip('/')}/api/chat",
            json={
                "model": ollama_model,
                "format": "json",
                "stream": False,
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": doc_payload["text"]},
                ],
                "options": {"temperature": 0.0},
            },
            timeout=180,
        )
        response.raise_for_status()

        raw_content = response.json()["message"]["content"]
        extracted = json.loads(raw_content)

        return {
            "source_file": doc_payload["source_file"],
            "section": doc_payload["section"],
            "keywords": extracted.get("keywords", []),
            "entities": extracted.get("entities", []),
            "relationships": extracted.get("relationships", []),
        }

    @task
    def update_neo4j(knowledge: dict[str, Any]) -> None:
        conn = BaseHook.get_connection("neo4j_default")
        scheme = "bolt" if not conn.schema else conn.schema
        port = conn.port or 7687
        uri = f"{scheme}://{conn.host}:{port}"

        driver = GraphDatabase.driver(uri, auth=(conn.login, conn.password))

        try:
            with driver.session() as session:
                # 1. Merge the Document Section node
                session.run(
                    """
                    MERGE (s:DocumentSection {source_file: $source_file, section: $section})
                    SET s.updated_at = datetime()
                    """,
                    source_file=knowledge["source_file"],
                    section=knowledge["section"],
                )

                # 2. Merge Keywords and link to Section
                session.run(
                    """
                    MATCH (s:DocumentSection {source_file: $source_file, section: $section})
                    UNWIND $keywords AS kw
                    MERGE (k:Keyword {name: toLower(trim(kw))})
                    MERGE (s)-[:HAS_KEYWORD]->(k)
                    """,
                    source_file=knowledge["source_file"],
                    section=knowledge["section"],
                    keywords=[k for k in knowledge["keywords"] if k and k.strip()],
                )

                # 3. Merge Named Entities and link to Section
                session.run(
                    """
                    MATCH (s:DocumentSection {source_file: $source_file, section: $section})
                    UNWIND $entities AS ent
                    MERGE (e:Entity {name: trim(ent.name)})
                    SET e.type = coalesce(ent.type, 'OTHER')
                    MERGE (s)-[:MENTIONS]->(e)
                    """,
                    source_file=knowledge["source_file"],
                    section=knowledge["section"],
                    entities=[
                        e for e in knowledge["entities"] if e.get("name", "").strip()
                    ],
                )

                # 4. Merge Relationships between Entities
                #    Sanitize relationship type to prevent Cypher injection
                for rel in knowledge["relationships"]:
                    src = (rel.get("source") or "").strip()
                    tgt = (rel.get("target") or "").strip()
                    raw_type = (rel.get("relation") or "RELATED_TO").strip().upper()
                    rel_type = re.sub(r"[^A-Z0-9_]", "_", raw_type) or "RELATED_TO"

                    if not src or not tgt:
                        continue

                    session.run(
                        f"""
                        MERGE (a:Entity {{name: $source}})
                        MERGE (b:Entity {{name: $target}})
                        MERGE (a)-[r:{rel_type}]->(b)
                        SET r.source_file = $source_file,
                            r.section = $section
                        """,
                        source=src,
                        target=tgt,
                        source_file=knowledge["source_file"],
                        section=knowledge["section"],
                    )
        finally:
            driver.close()

    doc = load_pdf_text()
    knowledge = extract_knowledge_with_ollama(doc)
    update_neo4j(knowledge)


pdf_text_to_neo4j_graph()