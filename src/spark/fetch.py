"""Bounded metadata-only search against the NCBI PubMed E-utilities API.

This module performs HTTPS metadata discovery only. It never downloads a
corpus release, never executes retrieved content and never mutates a local
index. A search result is a candidate list for further verification, not
evidence and not a claim of scientific support.
"""
from __future__ import annotations

import json
from typing import Any
from urllib.error import URLError
from urllib.parse import urlencode, urlparse

from spark.config import load_settings
from spark.http_safe import safe_open

DEFAULT_PUBMED_BASE = "https://eutils.ncbi.nlm.nih.gov"
DEFAULT_PUBMED_MAX_RESPONSE_BYTES = 2 * 1024 * 1024
MAX_RESULT_LIMIT = 100
MAX_QUERY_CHARS = 512
TOOL_NAME = "spark-retrieval"


def _fetch_json(
    url: str,
    *,
    timeout: float,
    max_response_bytes: int = DEFAULT_PUBMED_MAX_RESPONSE_BYTES,
    trusted_host: str,
) -> dict[str, Any]:
    try:
        # Origin and redirect targets are validated before any connection is
        # attempted, so a 302 can never hand the request to an untrusted host.
        with safe_open(
            url,
            trusted_host=trusted_host,
            timeout=timeout,
            headers={
                "Accept": "application/json",
                "User-Agent": f"{TOOL_NAME}/0.1 (metadata-only E-utilities search)",
            },
        ) as response:
            final_url = urlparse(response.geturl())
            if final_url.scheme != "https" or final_url.hostname != trusted_host:
                raise ValueError("PubMed endpoint redirected outside the trusted HTTPS origin")
            raw = response.read(max_response_bytes + 1)
    except URLError as exc:
        raise RuntimeError(f"PubMed request failed: {exc}") from exc
    if len(raw) > max_response_bytes:
        raise ValueError(
            f"PubMed response exceeded the {max_response_bytes} byte safety limit"
        )
    payload = json.loads(raw)
    if not isinstance(payload, dict):
        raise ValueError("PubMed response must be a JSON object")
    return payload


def _esummary_record(record: dict[str, Any], pmid: str) -> dict[str, Any]:
    article_ids: dict[str, str] = {}
    entries = record.get("articleids")
    if isinstance(entries, list):
        for entry in entries:
            if isinstance(entry, dict) and isinstance(entry.get("idtype"), str):
                value = entry.get("value")
                if isinstance(value, str) and value:
                    article_ids[entry["idtype"].lower()] = value
    authors: list[str] = []
    raw_authors = record.get("authors")
    if isinstance(raw_authors, list):
        for entry in raw_authors:
            if isinstance(entry, dict) and isinstance(entry.get("name"), str) and entry["name"]:
                authors.append(entry["name"])
    return {
        "pmid": pmid,
        "title": record.get("title", ""),
        "journal": record.get("fulljournalname") or record.get("source", ""),
        "pubdate": record.get("pubdate", ""),
        "doi": article_ids.get("doi", ""),
        "pmcid": article_ids.get("pmc", "") or article_ids.get("pmcid", ""),
        "authors": authors,
        "quote_verified": False,
    }


def search_pubmed(
    query: str,
    *,
    limit: int = 20,
    timeout: float | None = None,
) -> list[dict[str, Any]]:
    """Search PubMed metadata through esearch + esummary; never execute a result.

    Origin, response cap and timeout come from the runtime settings and may be
    overridden through SPARK_* environment variables. An optional NCBI API key
    can be supplied through SPARK_PUBMED_API_KEY for higher published rate
    limits; without it, at most a few requests per second are issued by design.
    """
    settings = load_settings()
    trusted_host = urlparse(settings.pubmed_base).hostname or ""
    effective_timeout = settings.pubmed_timeout_seconds if timeout is None else timeout
    term = query.strip()
    if not term:
        raise ValueError("query must not be empty")
    if len(term) > MAX_QUERY_CHARS:
        raise ValueError(f"query must not exceed {MAX_QUERY_CHARS} characters")
    if not 1 <= limit <= MAX_RESULT_LIMIT:
        raise ValueError(f"limit must be between 1 and {MAX_RESULT_LIMIT}")

    esearch_params: dict[str, str | int] = {
        "db": "pubmed",
        "term": term,
        "retmode": "json",
        "retmax": limit,
        "sort": "relevance",
        "tool": TOOL_NAME,
    }
    if settings.pubmed_api_key:
        esearch_params["api_key"] = settings.pubmed_api_key
    payload = _fetch_json(
        f"{settings.pubmed_base}/entrez/eutils/esearch.fcgi?{urlencode(esearch_params)}",
        timeout=effective_timeout,
        trusted_host=trusted_host,
    )
    result = payload.get("esearchresult")
    if not isinstance(result, dict):
        raise ValueError("PubMed esearch response is missing esearchresult")
    error = result.get("error") or result.get("ERROR")
    if error:
        raise ValueError(f"PubMed esearch failed: {error}")
    identifiers = result.get("idlist")
    if not isinstance(identifiers, list):
        raise ValueError("PubMed esearch response is missing idlist")
    ids = [value for value in identifiers if isinstance(value, str) and value.strip().isdigit()]
    if not ids:
        return []

    esummary_params: dict[str, str | int] = {
        "db": "pubmed",
        "id": ",".join(ids),
        "retmode": "json",
        "tool": TOOL_NAME,
    }
    if settings.pubmed_api_key:
        esummary_params["api_key"] = settings.pubmed_api_key
    summary = _fetch_json(
        f"{settings.pubmed_base}/entrez/eutils/esummary.fcgi?{urlencode(esummary_params)}",
        timeout=effective_timeout,
        trusted_host=trusted_host,
    )
    documents = summary.get("result")
    if not isinstance(documents, dict):
        raise ValueError("PubMed esummary response is missing result")
    # Deterministic order: esearch relevance order, filtered to resolved records.
    return [
        _esummary_record(documents[identifier], identifier)
        for identifier in ids
        if isinstance(documents.get(identifier), dict)
    ]
