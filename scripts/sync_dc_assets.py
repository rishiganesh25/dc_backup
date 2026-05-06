#!/usr/bin/env python3
"""DCVault — Back up all Salesforce Data Cloud assets to Git for version tracking.

Fetches the following asset categories via the Data Cloud Connect REST API:
  - Segments
  - Calculated Insights  (SQL expression extracted as .sql)
  - Data Transforms      (SQL logic extracted as .sql)
  - Data Streams
  - Identity Resolution Rulesets
  - Activations
  - Activation Targets
  - Data Lake Objects    (full field schema)
  - Data Model Objects   (full field schema + relationships)
  - DLO → DMO Mappings   (field-level mapping rules)

Credentials are read from environment variables:
  SF_CLIENT_ID      -- Connected App client ID
  SF_CLIENT_SECRET  -- Connected App client secret
  SF_LOGIN_URL      -- Login URL (default: https://login.salesforce.com)
  SF_API_VERSION    -- API version (default: 62.0)

Connected App scopes required: cdp_query_api, cdp_profile_api, api

Output layout:
  dc-content/segments/{id}_{name}.json
  dc-content/segments/manifest.json
  dc-content/calculated-insights/{apiName}.sql
  dc-content/calculated-insights/manifest.json
  dc-content/data-transforms/{id}_{name}.sql
  dc-content/data-transforms/manifest.json
  dc-content/data-streams/{id}_{name}.json
  dc-content/data-streams/manifest.json
  dc-content/identity-resolution/{id}_{name}.json
  dc-content/identity-resolution/manifest.json
  dc-content/activations/{id}_{name}.json
  dc-content/activations/manifest.json
  dc-content/activation-targets/{id}_{name}.json
  dc-content/activation-targets/manifest.json
  dc-content/data-lake-objects/{apiName}.json
  dc-content/data-lake-objects/manifest.json
  dc-content/data-model-objects/{apiName}.json
  dc-content/data-model-objects/manifest.json
  dc-content/mappings/{dlo_apiName}_to_{dmo_apiName}.json
  dc-content/mappings/manifest.json
  dc-content/CHANGELOG.md
  dc-content/.commit-summary
"""

from __future__ import annotations

import difflib
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------

REPO_ROOT = Path(__file__).resolve().parent.parent
OUTPUT_DIR = REPO_ROOT / "dc-content"

SEGMENTS_DIR = OUTPUT_DIR / "segments"
CALC_INSIGHTS_DIR = OUTPUT_DIR / "calculated-insights"
TRANSFORMS_DIR = OUTPUT_DIR / "data-transforms"
STREAMS_DIR = OUTPUT_DIR / "data-streams"
IDENTITY_RES_DIR = OUTPUT_DIR / "identity-resolution"
ACTIVATIONS_DIR = OUTPUT_DIR / "activations"
ACT_TARGETS_DIR = OUTPUT_DIR / "activation-targets"
DLOS_DIR = OUTPUT_DIR / "data-lake-objects"
DMOS_DIR = OUTPUT_DIR / "data-model-objects"
MAPPINGS_DIR = OUTPUT_DIR / "mappings"

CHANGELOG_FILE = OUTPUT_DIR / "CHANGELOG.md"
COMMIT_SUMMARY_FILE = OUTPUT_DIR / ".commit-summary"
META_FILES = {"manifest.json"}

PAGE_SIZE = 500

# ---------------------------------------------------------------------------
# Authentication — OAuth 2.0 Client Credentials
# ---------------------------------------------------------------------------


def authenticate(client_id: str, client_secret: str, login_url: str) -> tuple[str, str]:
    """Return (access_token, instance_url) via client_credentials grant."""
    token_url = f"{login_url.rstrip('/')}/services/oauth2/token"
    resp = httpx.post(
        token_url,
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
        },
        timeout=30,
    )
    resp.raise_for_status()
    data = resp.json()
    return data["access_token"], data["instance_url"].rstrip("/")


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------


def _headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def _ssot_url(instance_url: str, version: str, path: str) -> str:
    """Build a Data Cloud Connect REST (ssot) endpoint URL."""
    return f"{instance_url}/services/data/v{version}/ssot/{path.lstrip('/')}"


def _soql_query(token: str, instance_url: str, version: str, query: str) -> list[dict[str, Any]]:
    """Run a SOQL query and return all records (handles nextRecordsUrl pagination)."""
    url = f"{instance_url}/services/data/v{version}/query"
    params = {"q": query}
    records: list[dict[str, Any]] = []
    while True:
        resp = httpx.get(url, headers=_headers(token), params=params, timeout=60)
        resp.raise_for_status()
        data = resp.json()
        records.extend(data.get("records", []))
        next_url = data.get("nextRecordsUrl")
        if not next_url:
            break
        url = f"{instance_url}{next_url}"
        params = {}
    return records


def _get_all_pages(
    token: str,
    url: str,
    label: str,
    data_key: str = "data",
) -> list[dict[str, Any]]:
    """Paginate a Data Cloud Connect REST list endpoint.

    Handles both token-based pagination (nextPageToken) and
    offset-based pagination (page / count style).
    """
    all_items: list[dict[str, Any]] = []
    params: dict[str, Any] = {"pageSize": PAGE_SIZE, "page": 1}

    while True:
        resp = httpx.get(url, headers=_headers(token), params=params, timeout=60)
        resp.raise_for_status()
        data = resp.json()

        # The response shape varies by endpoint — normalise it.
        if isinstance(data, list):
            items = data
        else:
            items = data.get(data_key) or data.get("items") or data.get("records") or []

        all_items.extend(items)

        total = data.get("totalSize") or data.get("count") or data.get("total") if isinstance(data, dict) else None
        next_token = data.get("nextPageToken") if isinstance(data, dict) else None

        print(
            f"  [{label}] page {params.get('page', '?')}: "
            f"{len(items)} items (cumulative {len(all_items)}"
            + (f"/{total}" if total is not None else "")
            + ")"
        )

        if next_token:
            params = {"nextPageToken": next_token, "pageSize": PAGE_SIZE}
        elif not items or (total is not None and len(all_items) >= total):
            break
        elif len(items) < PAGE_SIZE:
            break
        else:
            params["page"] = params.get("page", 1) + 1

    return all_items


def _get_detail(token: str, url: str) -> dict[str, Any]:
    """Fetch a single resource by URL."""
    resp = httpx.get(url, headers=_headers(token), timeout=60)
    resp.raise_for_status()
    return resp.json()


# ---------------------------------------------------------------------------
# Fetch — Segments
# ---------------------------------------------------------------------------


def fetch_segments(token: str, instance_url: str, version: str) -> list[dict[str, Any]]:
    url = _ssot_url(instance_url, version, "segments")
    segments = _get_all_pages(token, url, "segments", data_key="data")

    enriched: list[dict[str, Any]] = []
    total = len(segments)
    for idx, seg in enumerate(segments, 1):
        seg_id = seg.get("id") or seg.get("segmentId") or ""
        try:
            detail = _get_detail(token, f"{url}/{seg_id}")
            enriched.append(detail)
        except httpx.HTTPStatusError:
            print(f"  Warning: could not fetch detail for segment {seg_id}, using list data")
            enriched.append(seg)
        if idx % 20 == 0 or idx == total:
            print(f"  [segments] Enriched {idx}/{total}")
    return enriched


# ---------------------------------------------------------------------------
# Fetch — Calculated Insights
# ---------------------------------------------------------------------------


def fetch_calculated_insights(token: str, instance_url: str, version: str) -> list[dict[str, Any]]:
    url = _ssot_url(instance_url, version, "calculated-insights")
    insights = _get_all_pages(token, url, "calculated-insights", data_key="calculatedInsights")

    enriched: list[dict[str, Any]] = []
    total = len(insights)
    for idx, ci in enumerate(insights, 1):
        api_name = ci.get("calculatedInsightName") or ci.get("apiName") or ci.get("name") or ""
        try:
            detail = _get_detail(token, f"{url}/{api_name}")
            enriched.append(detail)
        except httpx.HTTPStatusError:
            enriched.append(ci)
        if idx % 20 == 0 or idx == total:
            print(f"  [calculated-insights] Enriched {idx}/{total}")
    return enriched


# ---------------------------------------------------------------------------
# Fetch — Data Transforms
# ---------------------------------------------------------------------------


def fetch_data_transforms(token: str, instance_url: str, version: str) -> list[dict[str, Any]]:
    """Fetch Data Transform definitions via SOQL (stored as DataTransformDefinition SObjects)."""
    query = (
        "SELECT Id, DeveloperName, MasterLabel, Status, Description, "
        "TransformationType, TransformationDefinition, CreatedDate, LastModifiedDate, "
        "LastModifiedBy.Name "
        "FROM DataTransformDefinition"
    )
    try:
        records = _soql_query(token, instance_url, version, query)
        print(f"  [data-transforms] Retrieved {len(records)} transform(s) via SOQL")
        return records
    except httpx.HTTPStatusError as exc:
        print(f"  Warning: SOQL for DataTransformDefinition failed ({exc}), trying REST endpoint")

    # Fallback: Connect REST endpoint (available in newer API versions)
    url = _ssot_url(instance_url, version, "data-transforms")
    return _get_all_pages(token, url, "data-transforms", data_key="data")


# ---------------------------------------------------------------------------
# Fetch — Data Streams
# ---------------------------------------------------------------------------


def fetch_data_streams(token: str, instance_url: str, version: str) -> list[dict[str, Any]]:
    url = _ssot_url(instance_url, version, "datastreams")
    streams = _get_all_pages(token, url, "data-streams", data_key="data")

    enriched: list[dict[str, Any]] = []
    total = len(streams)
    for idx, stream in enumerate(streams, 1):
        stream_id = stream.get("id") or stream.get("dataStreamId") or ""
        try:
            detail = _get_detail(token, f"{url}/{stream_id}")
            enriched.append(detail)
        except httpx.HTTPStatusError:
            enriched.append(stream)
        if idx % 20 == 0 or idx == total:
            print(f"  [data-streams] Enriched {idx}/{total}")
    return enriched


# ---------------------------------------------------------------------------
# Fetch — Identity Resolution Rulesets
# ---------------------------------------------------------------------------


def fetch_identity_resolution(token: str, instance_url: str, version: str) -> list[dict[str, Any]]:
    url = _ssot_url(instance_url, version, "identity-resolution/rulesets")
    rulesets = _get_all_pages(token, url, "identity-resolution", data_key="rulesets")

    enriched: list[dict[str, Any]] = []
    total = len(rulesets)
    for idx, rs in enumerate(rulesets, 1):
        rs_id = rs.get("id") or rs.get("rulesetId") or ""
        try:
            detail = _get_detail(token, f"{url}/{rs_id}")
            enriched.append(detail)
        except httpx.HTTPStatusError:
            enriched.append(rs)
        if idx % 20 == 0 or idx == total:
            print(f"  [identity-resolution] Enriched {idx}/{total}")
    return enriched


# ---------------------------------------------------------------------------
# Fetch — Activation Targets
# ---------------------------------------------------------------------------


def fetch_activation_targets(token: str, instance_url: str, version: str) -> list[dict[str, Any]]:
    url = _ssot_url(instance_url, version, "activation-targets")
    targets = _get_all_pages(token, url, "activation-targets", data_key="activationTargets")

    enriched: list[dict[str, Any]] = []
    total = len(targets)
    for idx, tgt in enumerate(targets, 1):
        tgt_id = tgt.get("id") or tgt.get("activationTargetId") or ""
        try:
            detail = _get_detail(token, f"{url}/{tgt_id}")
            enriched.append(detail)
        except httpx.HTTPStatusError:
            enriched.append(tgt)
        if idx % 20 == 0 or idx == total:
            print(f"  [activation-targets] Enriched {idx}/{total}")
    return enriched


# ---------------------------------------------------------------------------
# Fetch — Activations
# ---------------------------------------------------------------------------


def fetch_activations(token: str, instance_url: str, version: str) -> list[dict[str, Any]]:
    url = _ssot_url(instance_url, version, "activations")
    activations = _get_all_pages(token, url, "activations", data_key="activations")

    enriched: list[dict[str, Any]] = []
    total = len(activations)
    for idx, act in enumerate(activations, 1):
        act_id = act.get("id") or act.get("activationId") or ""
        try:
            detail = _get_detail(token, f"{url}/{act_id}")
            enriched.append(detail)
        except httpx.HTTPStatusError:
            enriched.append(act)
        if idx % 20 == 0 or idx == total:
            print(f"  [activations] Enriched {idx}/{total}")
    return enriched


# ---------------------------------------------------------------------------
# Fetch — Data Lake Objects (DLOs)
# ---------------------------------------------------------------------------


def fetch_data_lake_objects(token: str, instance_url: str, version: str) -> list[dict[str, Any]]:
    """Fetch all DLOs with their full field definitions."""
    meta_url = _ssot_url(instance_url, version, "metadata")
    params = {"objectCategory": "DataLakeObject"}
    resp = httpx.get(meta_url, headers=_headers(token), params=params, timeout=60)
    resp.raise_for_status()
    data = resp.json()

    # Normalise: response may be a list or {metadata: [...]}
    objects = data if isinstance(data, list) else (
        data.get("metadata") or data.get("objects") or data.get("data") or []
    )
    print(f"  [data-lake-objects] Found {len(objects)} DLO(s)")

    enriched: list[dict[str, Any]] = []
    total = len(objects)
    for idx, obj in enumerate(objects, 1):
        api_name = obj.get("objectApiName") or obj.get("apiName") or obj.get("name") or ""
        try:
            detail = _get_detail(token, f"{meta_url}/{api_name}")
            enriched.append(detail)
        except httpx.HTTPStatusError:
            enriched.append(obj)
        if idx % 20 == 0 or idx == total:
            print(f"  [data-lake-objects] Enriched {idx}/{total}")
    return enriched


# ---------------------------------------------------------------------------
# Fetch — Data Model Objects (DMOs)
# ---------------------------------------------------------------------------


def fetch_data_model_objects(token: str, instance_url: str, version: str) -> list[dict[str, Any]]:
    """Fetch all DMOs with their full field definitions and relationship edges."""
    meta_url = _ssot_url(instance_url, version, "metadata")
    params = {"objectCategory": "DataModelObject"}
    resp = httpx.get(meta_url, headers=_headers(token), params=params, timeout=60)
    resp.raise_for_status()
    data = resp.json()

    objects = data if isinstance(data, list) else (
        data.get("metadata") or data.get("objects") or data.get("data") or []
    )
    print(f"  [data-model-objects] Found {len(objects)} DMO(s)")

    enriched: list[dict[str, Any]] = []
    total = len(objects)
    for idx, obj in enumerate(objects, 1):
        api_name = obj.get("objectApiName") or obj.get("apiName") or obj.get("name") or ""
        try:
            detail = _get_detail(token, f"{meta_url}/{api_name}")
            enriched.append(detail)
        except httpx.HTTPStatusError:
            enriched.append(obj)
        if idx % 20 == 0 or idx == total:
            print(f"  [data-model-objects] Enriched {idx}/{total}")
    return enriched


# ---------------------------------------------------------------------------
# Fetch — DLO → DMO Mappings
# ---------------------------------------------------------------------------


def fetch_dlo_dmo_mappings(token: str, instance_url: str, version: str) -> list[dict[str, Any]]:
    """Fetch field-level DLO→DMO mapping rules.

    Tries the Connect REST /ssot/data-model/ endpoint first.
    Falls back to SOQL on FieldMappingRow if the REST endpoint is unavailable.
    """
    # Attempt 1: Connect REST data-model endpoint
    try:
        url = _ssot_url(instance_url, version, "data-model")
        mappings = _get_all_pages(token, url, "mappings", data_key="data")
        if mappings:
            print(f"  [mappings] Retrieved {len(mappings)} mapping set(s) via REST")
            return _enrich_mappings(token, url, mappings)
    except httpx.HTTPStatusError as exc:
        print(f"  [mappings] REST endpoint unavailable ({exc.response.status_code}), trying SOQL")

    # Attempt 2: SOQL on FieldMappingRow (available when Data Cloud is embedded in a Salesforce org)
    try:
        query = (
            "SELECT Id, MappingSet.DeveloperName, SourceObjectApiName, TargetObjectApiName, "
            "SourceFieldApiName, TargetFieldApiName, TransformationDefinition, FilterDefinition, "
            "LastModifiedDate, LastModifiedBy.Name "
            "FROM FieldMappingRow "
            "ORDER BY MappingSet.DeveloperName, SourceObjectApiName, TargetObjectApiName"
        )
        rows = _soql_query(token, instance_url, version, query)
        print(f"  [mappings] Retrieved {len(rows)} field mapping row(s) via SOQL")
        return _group_soql_mapping_rows(rows)
    except httpx.HTTPStatusError as exc:
        print(f"  Warning: SOQL for FieldMappingRow also failed ({exc}). Mappings will be empty.")
        return []


def _enrich_mappings(token: str, base_url: str, mappings: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Fetch per-mapping detail from the REST endpoint."""
    enriched: list[dict[str, Any]] = []
    total = len(mappings)
    for idx, m in enumerate(mappings, 1):
        m_id = m.get("id") or m.get("mappingId") or ""
        try:
            detail = _get_detail(token, f"{base_url}/{m_id}")
            enriched.append(detail)
        except httpx.HTTPStatusError:
            enriched.append(m)
        if idx % 20 == 0 or idx == total:
            print(f"  [mappings] Enriched {idx}/{total}")
    return enriched


def _group_soql_mapping_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Group flat SOQL FieldMappingRow records into per-(DLO, DMO) mapping documents."""
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in rows:
        src = row.get("SourceObjectApiName", "")
        tgt = row.get("TargetObjectApiName", "")
        key = (src, tgt)
        groups.setdefault(key, []).append(row)

    result: list[dict[str, Any]] = []
    for (src, tgt), field_rows in groups.items():
        last_mod = max((r.get("LastModifiedDate", "") for r in field_rows), default="")
        last_mod_by = (field_rows[-1].get("LastModifiedBy") or {}).get("Name", "unknown")
        result.append({
            "sourceDloApiName": src,
            "targetDmoApiName": tgt,
            "mappingSetName": (field_rows[0].get("MappingSet") or {}).get("DeveloperName", ""),
            "lastModifiedDate": last_mod,
            "lastModifiedBy": last_mod_by,
            "fieldMappings": [
                {
                    "sourceField": r.get("SourceFieldApiName", ""),
                    "targetField": r.get("TargetFieldApiName", ""),
                    "transformation": r.get("TransformationDefinition") or None,
                    "filter": r.get("FilterDefinition") or None,
                }
                for r in field_rows
            ],
        })
    return result


# ---------------------------------------------------------------------------
# Filename helpers
# ---------------------------------------------------------------------------


def sanitize_filename(name: str) -> str:
    name = name.strip()
    name = re.sub(r"[^\w\s\-]", "", name)
    name = re.sub(r"\s+", "_", name)
    return name or "unnamed"


def _asset_id(item: dict[str, Any]) -> str:
    """Extract a stable string ID from any asset dict."""
    for key in ("id", "segmentId", "calculatedInsightId", "dataStreamId",
                "rulesetId", "activationId", "activationTargetId",
                "objectApiName", "apiName", "DeveloperName", "Id"):
        val = item.get(key)
        if val:
            return str(val)
    return "unknown"


def _asset_name(item: dict[str, Any]) -> str:
    for key in ("name", "label", "segmentName", "calculatedInsightName",
                "dataStreamName", "rulesetName", "activationName",
                "activationTargetName", "MasterLabel", "objectLabel"):
        val = item.get(key)
        if val:
            return str(val)
    return "unnamed"


def _asset_modified_date(item: dict[str, Any]) -> str:
    for key in ("lastModifiedDate", "modifiedDate", "LastModifiedDate",
                "updatedDate", "modifiedAt"):
        val = item.get(key)
        if val:
            return str(val)
    return ""


def _asset_modified_by(item: dict[str, Any]) -> str:
    for key in ("lastModifiedBy", "modifiedBy", "LastModifiedBy"):
        val = item.get(key)
        if val:
            if isinstance(val, dict):
                return val.get("Name") or val.get("name") or str(val)
            return str(val)
    return "unknown"


# ---------------------------------------------------------------------------
# Content extraction — determines what goes into each file
# ---------------------------------------------------------------------------


def _extract_segment_content(item: dict[str, Any]) -> tuple[str, str]:
    """Return (ext, content) for a segment. Surfaces filter/population SQL prominently."""
    # Pull the most useful fields to the top of the JSON for easy diffing
    ordered: dict[str, Any] = {}
    for key in ("id", "segmentId", "name", "segmentName", "status", "description",
                "type", "segmentType", "populationId", "populationName",
                "filterExpression", "filterCriteria", "segmentDefinition",
                "publishStatus", "refreshInterval", "startDate", "endDate",
                "createdDate", "lastModifiedDate", "lastModifiedBy",
                "publishedCount", "totalCount"):
        if key in item:
            ordered[key] = item[key]
    # Append any remaining keys we didn't explicitly order
    for k, v in item.items():
        if k not in ordered:
            ordered[k] = v
    return ".json", json.dumps(ordered, indent=2, default=str)


def _extract_sql_content(item: dict[str, Any], sql_keys: list[str]) -> tuple[str, str]:
    """Extract a SQL string from a set of candidate keys; fall back to full JSON."""
    for key in sql_keys:
        val = item.get(key)
        if val and isinstance(val, str) and val.strip():
            header_lines = [
                f"-- Name: {_asset_name(item)}",
                f"-- Last Modified: {_asset_modified_date(item)}",
                f"-- Modified By: {_asset_modified_by(item)}",
                "",
            ]
            return ".sql", "\n".join(header_lines) + val.strip() + "\n"
    return ".json", json.dumps(item, indent=2, default=str)


def _extract_calc_insight_content(item: dict[str, Any]) -> tuple[str, str]:
    sql_keys = [
        "expression", "sql", "query", "insightExpression",
        "calculatedInsightExpression", "definition",
    ]
    return _extract_sql_content(item, sql_keys)


def _extract_transform_content(item: dict[str, Any]) -> tuple[str, str]:
    sql_keys = [
        "TransformationDefinition", "transformationDefinition",
        "sql", "query", "expression", "definition",
    ]
    return _extract_sql_content(item, sql_keys)


def _extract_mapping_content(item: dict[str, Any]) -> tuple[str, str]:
    """Produce a clean JSON mapping document ordered for easy diffing."""
    ordered: dict[str, Any] = {}
    for key in ("sourceDloApiName", "targetDmoApiName", "mappingSetName",
                "id", "mappingId", "name", "status",
                "lastModifiedDate", "lastModifiedBy", "fieldMappings"):
        if key in item:
            ordered[key] = item[key]
    for k, v in item.items():
        if k not in ordered:
            ordered[k] = v
    return ".json", json.dumps(ordered, indent=2, default=str)


def _extract_schema_content(item: dict[str, Any]) -> tuple[str, str]:
    """Produce a clean JSON schema document — fields sorted for stable diffs."""
    ordered: dict[str, Any] = {}
    for key in ("objectApiName", "apiName", "name", "label", "objectLabel",
                "objectCategory", "description", "category",
                "createdDate", "lastModifiedDate", "lastModifiedBy"):
        if key in item:
            ordered[key] = item[key]

    # Sort fields array by apiName for stable diffs
    fields = item.get("fields") or item.get("fieldDefinitions") or []
    if fields and isinstance(fields, list):
        ordered["fields"] = sorted(
            fields, key=lambda f: (f.get("apiName") or f.get("name") or "")
        )

    # Sort relationships by name too
    rels = item.get("relationships") or item.get("childRelationships") or []
    if rels:
        ordered["relationships"] = sorted(
            rels, key=lambda r: (r.get("apiName") or r.get("name") or "")
        )

    for k, v in item.items():
        if k not in ordered and k not in ("fields", "fieldDefinitions",
                                           "relationships", "childRelationships"):
            ordered[k] = v
    return ".json", json.dumps(ordered, indent=2, default=str)


def _extract_generic_content(item: dict[str, Any]) -> tuple[str, str]:
    return ".json", json.dumps(item, indent=2, default=str)


# ---------------------------------------------------------------------------
# Write assets with change detection
# ---------------------------------------------------------------------------


def _load_previous_manifest(directory: Path) -> dict[str, dict[str, Any]]:
    manifest_path = directory / "manifest.json"
    if not manifest_path.exists():
        return {}
    try:
        entries = json.loads(manifest_path.read_text(encoding="utf-8"))
        return {e["file"]: e for e in entries if "file" in e}
    except (json.JSONDecodeError, KeyError):
        return {}


def write_assets(
    assets: list[dict[str, Any]],
    directory: Path,
    label: str,
    extractor,                     # callable: item → (ext, content_str)
    filename_fn=None,              # optional override for filename generation
    manifest_extras_fn=None,       # optional: item → dict of extra manifest fields
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Write each asset to disk. Returns (manifest, changes).

    changes = {"added": [...], "modified": [...], "deleted": [...], "unchanged": int}
    """
    directory.mkdir(parents=True, exist_ok=True)

    existing_files: dict[str, str] = {}
    for f in directory.iterdir():
        if f.is_file() and f.name not in META_FILES:
            existing_files[f.name] = f.read_text(encoding="utf-8", errors="replace")

    prev_manifest = _load_previous_manifest(directory)

    written_files: set[str] = set()
    manifest: list[dict[str, Any]] = []
    added: list[dict[str, str]] = []
    modified: list[dict[str, str]] = []
    unchanged_count = 0

    for item in assets:
        asset_id = _asset_id(item)
        name = _asset_name(item)
        mod_date = _asset_modified_date(item)
        mod_by = _asset_modified_by(item)

        ext, content = extractor(item)

        if filename_fn:
            filename = filename_fn(item, ext)
        else:
            safe_name = sanitize_filename(name)
            filename = f"{asset_id}_{safe_name}{ext}"

        filepath = directory / filename
        rel_path = f"{label}/{filename}"

        change_entry = {
            "file": rel_path,
            "name": name,
            "modifiedBy": mod_by,
            "modifiedDate": mod_date,
        }

        if filename not in existing_files:
            added.append(change_entry)
        else:
            old_content = existing_files[filename]
            content_changed = old_content != content
            prev_entry = prev_manifest.get(filename, {})
            metadata_changed = prev_entry.get("modifiedDate", "") != mod_date
            if content_changed or metadata_changed:
                diff_lines = list(difflib.unified_diff(
                    old_content.splitlines(keepends=True),
                    content.splitlines(keepends=True),
                    fromfile=f"a/{rel_path}",
                    tofile=f"b/{rel_path}",
                ))
                change_entry["diff"] = (
                    "".join(diff_lines) if diff_lines else "(metadata changed, content identical)"
                )
                modified.append(change_entry)
            else:
                unchanged_count += 1

        filepath.write_text(content, encoding="utf-8")
        written_files.add(filename)

        manifest_entry: dict[str, Any] = {
            "file": filename,
            "id": asset_id,
            "name": name,
            "modifiedDate": mod_date,
            "modifiedBy": mod_by,
        }
        if manifest_extras_fn:
            manifest_entry.update(manifest_extras_fn(item))
        manifest.append(manifest_entry)

    deleted: list[dict[str, str]] = []
    stale = set(existing_files.keys()) - written_files
    for stale_file in sorted(stale):
        old_content = existing_files.get(stale_file, "")
        (directory / stale_file).unlink()
        deleted.append({"file": f"{label}/{stale_file}", "old_content": old_content})
        print(f"  Removed stale file: {label}/{stale_file}")

    manifest.sort(key=lambda m: m.get("name", ""))
    manifest_path = directory / "manifest.json"
    manifest_path.write_text(
        json.dumps(manifest, indent=2, default=str) + "\n", encoding="utf-8"
    )

    changes = {
        "added": added,
        "modified": modified,
        "deleted": deleted,
        "unchanged": unchanged_count,
    }
    return manifest, changes


# ---------------------------------------------------------------------------
# Filename overrides for schema and mapping types
# ---------------------------------------------------------------------------


def _schema_filename(item: dict[str, Any], ext: str) -> str:
    api_name = (
        item.get("objectApiName") or item.get("apiName") or item.get("name") or "unknown"
    )
    return f"{sanitize_filename(api_name)}{ext}"


def _mapping_filename(item: dict[str, Any], ext: str) -> str:
    src = sanitize_filename(item.get("sourceDloApiName") or item.get("sourceObject") or "src")
    tgt = sanitize_filename(item.get("targetDmoApiName") or item.get("targetObject") or "tgt")
    return f"{src}_to_{tgt}{ext}"


# ---------------------------------------------------------------------------
# Manifest extras per asset type
# ---------------------------------------------------------------------------


def _segment_extras(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "status": item.get("status") or item.get("publishStatus", ""),
        "type": item.get("type") or item.get("segmentType", ""),
        "populationName": item.get("populationName", ""),
    }


def _ci_extras(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "apiName": item.get("calculatedInsightName") or item.get("apiName", ""),
        "status": item.get("status", ""),
        "type": item.get("type", ""),
    }


def _stream_extras(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "status": item.get("status", ""),
        "connectorType": item.get("connectorType") or item.get("sourceType", ""),
        "category": item.get("category", ""),
    }


def _ir_extras(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "status": item.get("status", ""),
        "isActive": item.get("isActive", ""),
    }


def _activation_extras(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "status": item.get("status", ""),
        "segmentId": item.get("segmentId", ""),
        "activationTargetId": item.get("activationTargetId", ""),
    }


def _target_extras(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "status": item.get("status", ""),
        "connectorType": item.get("connectorType") or item.get("targetType", ""),
    }


def _dlo_extras(item: dict[str, Any]) -> dict[str, Any]:
    api_name = item.get("objectApiName") or item.get("apiName") or item.get("name") or ""
    fields = item.get("fields") or item.get("fieldDefinitions") or []
    return {
        "apiName": api_name,
        "label": item.get("label") or item.get("objectLabel", ""),
        "fieldCount": len(fields),
        "category": item.get("objectCategory") or item.get("category", "DataLakeObject"),
    }


def _dmo_extras(item: dict[str, Any]) -> dict[str, Any]:
    api_name = item.get("objectApiName") or item.get("apiName") or item.get("name") or ""
    fields = item.get("fields") or item.get("fieldDefinitions") or []
    rels = item.get("relationships") or item.get("childRelationships") or []
    return {
        "apiName": api_name,
        "label": item.get("label") or item.get("objectLabel", ""),
        "fieldCount": len(fields),
        "relationshipCount": len(rels),
        "category": item.get("objectCategory") or item.get("category", "DataModelObject"),
    }


def _mapping_extras(item: dict[str, Any]) -> dict[str, Any]:
    field_mappings = item.get("fieldMappings") or []
    return {
        "sourceDloApiName": item.get("sourceDloApiName") or item.get("sourceObject", ""),
        "targetDmoApiName": item.get("targetDmoApiName") or item.get("targetObject", ""),
        "mappingSetName": item.get("mappingSetName") or item.get("name", ""),
        "fieldMappingCount": len(field_mappings),
    }


# ---------------------------------------------------------------------------
# Changelog
# ---------------------------------------------------------------------------


def _format_change_line(entry: dict[str, str]) -> str:
    date_part = (entry.get("modifiedDate") or "").split("T")[0]
    by = entry.get("modifiedBy", "unknown")
    suffix = f" (modified in Data Cloud by {by}" + (f" on {date_part}" if date_part else "") + ")"
    return f"- `{entry['file']}` -- \"{entry['name']}\"{suffix}"


def append_changelog(changes: dict[str, Any], timestamp: str) -> bool:
    """Append a changelog entry. Returns True if anything changed."""
    added = changes["added"]
    modified = changes["modified"]
    deleted = changes["deleted"]
    unchanged = changes["unchanged"]

    if not added and not modified and not deleted:
        return False

    lines: list[str] = [f"## {timestamp}\n"]

    if added:
        lines.append(f"### Added ({len(added)})")
        for entry in added:
            lines.append(_format_change_line(entry))
        lines.append("")

    if modified:
        lines.append(f"### Modified ({len(modified)})")
        for entry in modified:
            lines.append(_format_change_line(entry))
            diff_text = entry.get("diff", "")
            if diff_text:
                lines.append("")
                lines.append("<details>")
                lines.append(f"<summary>Diff for {entry['file']}</summary>")
                lines.append("")
                lines.append("```diff")
                lines.append(diff_text.rstrip())
                lines.append("```")
                lines.append("")
                lines.append("</details>")
                lines.append("")

    if deleted:
        lines.append(f"### Deleted ({len(deleted)})")
        for entry in deleted:
            lines.append(f"- `{entry['file']}`")
            old_content = entry.get("old_content", "")
            if old_content:
                lines.append("")
                lines.append("<details>")
                lines.append(f"<summary>Last known content of {entry['file']}</summary>")
                lines.append("")
                lines.append("```json")
                lines.append(old_content.rstrip())
                lines.append("```")
                lines.append("")
                lines.append("</details>")
                lines.append("")

    lines.append(f"### Unchanged: {unchanged} asset(s)\n")
    lines.append("---\n")

    new_entry = "\n".join(lines)
    existing = CHANGELOG_FILE.read_text(encoding="utf-8") if CHANGELOG_FILE.exists() else ""
    header = "# Data Cloud Asset Changelog\n\n"
    if existing.startswith("# Data Cloud"):
        body = existing[existing.index("\n") + 1:].lstrip("\n")
        CHANGELOG_FILE.write_text(header + new_entry + "\n" + body, encoding="utf-8")
    else:
        CHANGELOG_FILE.write_text(header + new_entry + "\n" + existing, encoding="utf-8")

    return True


# ---------------------------------------------------------------------------
# Commit summary (consumed by the GitHub Actions workflow)
# ---------------------------------------------------------------------------


def write_commit_summary(changes: dict[str, Any], timestamp: str) -> None:
    added = changes["added"]
    modified = changes["modified"]
    deleted = changes["deleted"]
    unchanged = changes["unchanged"]

    subject = f"chore: sync Data Cloud assets {timestamp}"
    stats = (
        f"Added: {len(added)} | Modified: {len(modified)} | "
        f"Deleted: {len(deleted)} | Unchanged: {unchanged}"
    )

    lines = [subject, "", stats, ""]

    if added:
        lines.append("Added:")
        for e in added:
            lines.append(f"  - {e['file']} ({e['name']})")
    if modified:
        lines.append("Modified:")
        for e in modified:
            lines.append(f"  - {e['file']} ({e['name']})")
    if deleted:
        lines.append("Deleted:")
        for e in deleted:
            lines.append(f"  - {e['file']}")

    lines.append("")
    COMMIT_SUMMARY_FILE.write_text("\n".join(lines), encoding="utf-8")


# ---------------------------------------------------------------------------
# Merge change dicts from multiple asset categories
# ---------------------------------------------------------------------------


def _merge_changes(*change_dicts: dict[str, Any]) -> dict[str, Any]:
    merged: dict[str, Any] = {"added": [], "modified": [], "deleted": [], "unchanged": 0}
    for ch in change_dicts:
        merged["added"].extend(ch["added"])
        merged["modified"].extend(ch["modified"])
        merged["deleted"].extend(ch["deleted"])
        merged["unchanged"] += ch["unchanged"]
    return merged


def _print_changes(label: str, changes: dict[str, Any]) -> None:
    a = len(changes["added"])
    m = len(changes["modified"])
    d = len(changes["deleted"])
    u = changes["unchanged"]
    print(f"  {label}: {a} added, {m} modified, {d} deleted, {u} unchanged")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> int:
    client_id = os.environ.get("SF_CLIENT_ID", "")
    client_secret = os.environ.get("SF_CLIENT_SECRET", "")
    login_url = os.environ.get("SF_LOGIN_URL", "https://login.salesforce.com")
    version = os.environ.get("SF_API_VERSION", "62.0")

    if not all([client_id, client_secret]):
        print("ERROR: Set SF_CLIENT_ID and SF_CLIENT_SECRET environment variables.")
        return 1

    timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    print(f"Authenticating with Salesforce ({login_url})...")
    try:
        token, instance_url = authenticate(client_id, client_secret, login_url)
    except httpx.HTTPStatusError as exc:
        print(f"ERROR: Authentication failed: {exc}")
        return 1
    print(f"Authenticated. Instance: {instance_url}  API version: {version}")

    all_changes_list: list[dict[str, Any]] = []

    # ---- Segments ----
    print("\nFetching segments...")
    try:
        segments = fetch_segments(token, instance_url, version)
        print(f"Retrieved {len(segments)} segment(s).")
        _, seg_changes = write_assets(
            segments, SEGMENTS_DIR, "segments",
            extractor=_extract_segment_content,
            manifest_extras_fn=_segment_extras,
        )
        _print_changes("Segments", seg_changes)
        all_changes_list.append(seg_changes)
    except httpx.HTTPStatusError as exc:
        print(f"ERROR fetching segments: {exc}")

    # ---- Calculated Insights ----
    print("\nFetching calculated insights...")
    try:
        insights = fetch_calculated_insights(token, instance_url, version)
        print(f"Retrieved {len(insights)} calculated insight(s).")
        _, ci_changes = write_assets(
            insights, CALC_INSIGHTS_DIR, "calculated-insights",
            extractor=_extract_calc_insight_content,
            manifest_extras_fn=_ci_extras,
        )
        _print_changes("Calculated Insights", ci_changes)
        all_changes_list.append(ci_changes)
    except httpx.HTTPStatusError as exc:
        print(f"ERROR fetching calculated insights: {exc}")

    # ---- Data Transforms ----
    print("\nFetching data transforms...")
    try:
        transforms = fetch_data_transforms(token, instance_url, version)
        print(f"Retrieved {len(transforms)} transform(s).")
        _, tx_changes = write_assets(
            transforms, TRANSFORMS_DIR, "data-transforms",
            extractor=_extract_transform_content,
        )
        _print_changes("Data Transforms", tx_changes)
        all_changes_list.append(tx_changes)
    except httpx.HTTPStatusError as exc:
        print(f"ERROR fetching data transforms: {exc}")

    # ---- Data Streams ----
    print("\nFetching data streams...")
    try:
        streams = fetch_data_streams(token, instance_url, version)
        print(f"Retrieved {len(streams)} stream(s).")
        _, stream_changes = write_assets(
            streams, STREAMS_DIR, "data-streams",
            extractor=_extract_generic_content,
            manifest_extras_fn=_stream_extras,
        )
        _print_changes("Data Streams", stream_changes)
        all_changes_list.append(stream_changes)
    except httpx.HTTPStatusError as exc:
        print(f"ERROR fetching data streams: {exc}")

    # ---- Identity Resolution ----
    print("\nFetching identity resolution rulesets...")
    try:
        rulesets = fetch_identity_resolution(token, instance_url, version)
        print(f"Retrieved {len(rulesets)} ruleset(s).")
        _, ir_changes = write_assets(
            rulesets, IDENTITY_RES_DIR, "identity-resolution",
            extractor=_extract_generic_content,
            manifest_extras_fn=_ir_extras,
        )
        _print_changes("Identity Resolution", ir_changes)
        all_changes_list.append(ir_changes)
    except httpx.HTTPStatusError as exc:
        print(f"ERROR fetching identity resolution rulesets: {exc}")

    # ---- Activation Targets ----
    print("\nFetching activation targets...")
    try:
        targets = fetch_activation_targets(token, instance_url, version)
        print(f"Retrieved {len(targets)} activation target(s).")
        _, tgt_changes = write_assets(
            targets, ACT_TARGETS_DIR, "activation-targets",
            extractor=_extract_generic_content,
            manifest_extras_fn=_target_extras,
        )
        _print_changes("Activation Targets", tgt_changes)
        all_changes_list.append(tgt_changes)
    except httpx.HTTPStatusError as exc:
        print(f"ERROR fetching activation targets: {exc}")

    # ---- Activations ----
    print("\nFetching activations...")
    try:
        activations = fetch_activations(token, instance_url, version)
        print(f"Retrieved {len(activations)} activation(s).")
        _, act_changes = write_assets(
            activations, ACTIVATIONS_DIR, "activations",
            extractor=_extract_generic_content,
            manifest_extras_fn=_activation_extras,
        )
        _print_changes("Activations", act_changes)
        all_changes_list.append(act_changes)
    except httpx.HTTPStatusError as exc:
        print(f"ERROR fetching activations: {exc}")

    # ---- Data Lake Objects ----
    print("\nFetching Data Lake Objects (DLOs)...")
    try:
        dlos = fetch_data_lake_objects(token, instance_url, version)
        print(f"Retrieved {len(dlos)} DLO(s).")
        _, dlo_changes = write_assets(
            dlos, DLOS_DIR, "data-lake-objects",
            extractor=_extract_schema_content,
            filename_fn=_schema_filename,
            manifest_extras_fn=_dlo_extras,
        )
        _print_changes("Data Lake Objects", dlo_changes)
        all_changes_list.append(dlo_changes)
    except httpx.HTTPStatusError as exc:
        print(f"ERROR fetching DLOs: {exc}")

    # ---- Data Model Objects ----
    print("\nFetching Data Model Objects (DMOs)...")
    try:
        dmos = fetch_data_model_objects(token, instance_url, version)
        print(f"Retrieved {len(dmos)} DMO(s).")
        _, dmo_changes = write_assets(
            dmos, DMOS_DIR, "data-model-objects",
            extractor=_extract_schema_content,
            filename_fn=_schema_filename,
            manifest_extras_fn=_dmo_extras,
        )
        _print_changes("Data Model Objects", dmo_changes)
        all_changes_list.append(dmo_changes)
    except httpx.HTTPStatusError as exc:
        print(f"ERROR fetching DMOs: {exc}")

    # ---- DLO→DMO Mappings ----
    print("\nFetching DLO→DMO mappings...")
    try:
        mappings = fetch_dlo_dmo_mappings(token, instance_url, version)
        print(f"Retrieved {len(mappings)} mapping set(s).")
        _, map_changes = write_assets(
            mappings, MAPPINGS_DIR, "mappings",
            extractor=_extract_mapping_content,
            filename_fn=_mapping_filename,
            manifest_extras_fn=_mapping_extras,
        )
        _print_changes("DLO→DMO Mappings", map_changes)
        all_changes_list.append(map_changes)
    except httpx.HTTPStatusError as exc:
        print(f"ERROR fetching mappings: {exc}")

    # ---- Changelog & commit summary ----
    all_changes = _merge_changes(*all_changes_list)
    has_changes = all_changes["added"] or all_changes["modified"] or all_changes["deleted"]

    if has_changes:
        append_changelog(all_changes, timestamp)
        print("\nUpdated CHANGELOG.md")

    write_commit_summary(all_changes, timestamp)

    total_added = len(all_changes["added"])
    total_modified = len(all_changes["modified"])
    total_deleted = len(all_changes["deleted"])
    total_unchanged = all_changes["unchanged"]

    print(
        f"\nDone. "
        f"{total_added} added | {total_modified} modified | "
        f"{total_deleted} deleted | {total_unchanged} unchanged."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
