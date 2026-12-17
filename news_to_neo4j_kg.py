from __future__ import annotations

import csv
import io
import json
import logging
import os
import re
from datetime import datetime, timedelta

import requests
from airflow.decorators import dag, task
from airflow.models.param import Param
from neo4j import GraphDatabase
  
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://ollama:11434/api/chat")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "qwen3.5:0.8b")

NEO4J_URI = os.getenv("NEO4J_URI", "bolt://neo4j:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "password123")

SYSTEM_PROMPT = """You are a knowledge graph extraction assistant.
Extract factual relationships from the given news article as subject-relation-object triples.

Rules:
- Return ONLY valid JSON with a top-level key "triples".
- Each item in "triples" must have string keys: "subject", "relation", "object".
- Keep entity names concise and normalized (e.g., "Apple", "Tim Cook", "California").
- Use short, clear relationship verbs in UPPER_SNAKE_CASE (e.g., "CEO_OF", "LOCATED_IN", "ACQUIRED", "PARTNERED_WITH").
- If no clear relationships exist, return {"triples": []}.

Example output:
{
  "triples": [
    {"subject": "Tim Cook", "relation": "CEO_OF", "object": "Apple"},
    {"subject": "Apple", "relation": "HEADQUARTERED_IN", "object": "Cupertino"}
  ]
}"""


def sanitize_rel_type(rel: str) -> str:
    """Convert an arbitrary relation string into a safe Neo4j relationship type."""
    cleaned = re.sub(r"[^A-Za-z0-9]+", "_", str(rel).strip()).strip("_").upper()
    if not cleaned:
        return "RELATED_TO"
    if cleaned[0].isdigit():
        return f"REL_{cleaned}"
    return cleaned


@dag(
    dag_id="news_articles_to_neo4j_kg",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=15),
    },
    params={
        "csv_url": Param(
            "https://raw.githubusercontent.com/tomasonjo/blog-datasets/main/news_articles.csv",
            type="string",
            description="Url of the csv to convert to a knowledge graph.",
        ),
        "start_index": Param(
            0,
            type="integer",
            minimum=0,
            description="Index of the first CSV row to process.",
        ),
        "max_articles": Param(
            15,
            type="integer",
            minimum=0,
            description="Max number of CSV rows to process (set to 0 to process all rows).",
        ),
        "model": Param(
            OLLAMA_MODEL,
            type="string",
            description="Ollama model name to use for extraction.",
        ),
        "model_timeout": Param(
            600,
            type="integer",
            description="How many seconds to wait for model to process extraction.",
        ),
        "model_thinking": Param(
            False,
            type="boolean",
            description="Should the model explaining it's thinking",
        ),
    },
    tags=["ollama", "neo4j", "llm", "knowledge-graph"],
)
def news_articles_to_neo4j_kg():
    @task
    def fetch_articles(**context) -> list[dict]:
        """
        Fetch articles from a CSV URL and return a list of article dicts.
        Each article dict contains:
        - id: int, index of the article
        - title: str, title of the article
        - text: str, content of the article
        """
        # Fetch CSV from URL and parse articles
        url = context["params"]["csv_url"]
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()

        reader = csv.DictReader(io.StringIO(resp.text))
        articles = []
        for idx, row in enumerate(reader):
            text = (
                row.get("text")
                or row.get("content")
                or row.get("article")
                or ""
            ).strip()
            title = (row.get("title") or f"Article {idx + 1}").strip()

            if not text:
                continue

            articles.append({"id": idx, "title": title, "text": text})

        # Apply start_index and max_articles filters
        start_index = context["params"]["start_index"]
        max_articles = context["params"]["max_articles"]
        if start_index and start_index > 0:
            articles = articles[start_index:]
        if max_articles and max_articles > 0:
            articles = articles[:max_articles]

        logging.info("Fetched %d articles to process.", len(articles))
        return articles

    # Limit concurrency to 1 so local Ollama is not overwhelmed by parallel requests
    @task(max_active_tis_per_dag=1)
    def extract_triples(article: dict, **context) -> list[dict]:
        """
        Extract subject-relation-object triples from a single article using the Ollama model.
        Returns a list of triples, each as a dict with keys: subject, relation, object
        """
        model = context["params"]["model"]
        model_timeout = context["params"]["model_timeout"]
        model_thinking = context["params"]["model_thinking"]

        content = f"Title: {article['title']}\n\n{article['text']}"

        payload = {
            "model": model,
            "messages": [
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": content},
            ],
            "format": "json",
            "stream": False,
            "think": model_thinking,
            "options": {"temperature": 0},
        }

        logging.info(f"Request: TEST")
        logging.info(f"Request: {payload}")
        resp = requests.post(OLLAMA_URL, json=payload, timeout=model_timeout)
        resp.raise_for_status()

        raw_content = resp.json()["message"]["content"]
        logging.info(f"Response: {resp.json()}")
        try:
            parsed = json.loads(raw_content)
        except json.JSONDecodeError:
            logging.warning("Invalid JSON from LLM for article %s: %s", article["id"], raw_content)
            return []

        valid_triples = []
        for item in parsed.get("triples", []):
            if not isinstance(item, dict):
                continue
            subj = str(item.get("subject", "")).strip()
            rel = str(item.get("relation", "")).strip()
            obj = str(item.get("object", "")).strip()

            if subj and rel and obj:
                valid_triples.append(
                    {
                        "subject": subj,
                        "relation": sanitize_rel_type(rel),
                        "object": obj,
                        "source_title": article["title"],
                    }
                )

        logging.info(
            "Extracted %d triples from article '%s'.",
            len(valid_triples),
            article["title"],
        )
        return valid_triples

    @task
    def store_in_neo4j(mapped_triples: list[list[dict]]) -> int:
        """
        Store the extracted triples in Neo4j.
        Each triple is a dict with keys: subject, relation, object, source_title.
        Returns the number of triples stored.
        """
        triples = [t for sublist in mapped_triples for t in sublist]
        if not triples:
            logging.info("No triples to store.")
            return 0

        def write_tx(tx, batch: list[dict]):
            for t in batch:
                rel_type = sanitize_rel_type(t["relation"])
                cypher = (
                    "MERGE (s:Entity {name: $subject}) "
                    "MERGE (o:Entity {name: $object}) "
                    f"MERGE (s)-[r:`{rel_type}`]->(o) "
                    "SET r.source = $source_title"
                )
                tx.run(
                    cypher,
                    subject=t["subject"],
                    object=t["object"],
                    source_title=t["source_title"],
                )

        with GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD)) as driver:
            driver.verify_connectivity()
            with driver.session() as session:
                session.execute_write(write_tx, triples)

        logging.info("Stored %d triples in Neo4j.", len(triples))
        return len(triples)

    articles = fetch_articles()
    triples_per_article = extract_triples.expand(article=articles)
    store_in_neo4j(triples_per_article)


news_articles_to_neo4j_kg()