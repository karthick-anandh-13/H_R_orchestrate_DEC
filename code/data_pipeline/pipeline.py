from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import math
import mimetypes
import re
import sqlite3
import sys
import uuid

from contextlib import closing
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
DATASET = ROOT / "dataset"
DEFAULT_DATABASE = ROOT / "artifacts" / "campaign_warehouse.sqlite"
DEFAULT_REPORT_DIRECTORY = ROOT / "artifacts" / "data_quality"
DEFAULT_LOG = ROOT / "artifacts" / "logs" / "data_pipeline.log"
SCHEMA_VERSION = 5
MEDIA_SUFFIXES = {".jpg", ".jpeg", ".png", ".webp", ".mp4", ".mov"}

DATABASE_TABLES = {
    "ads.sqlite": {"ads"},
    "case_scopes.sqlite": {"case_scopes"},
    "delivery_report.sqlite": {"delivery_report"},
    "outcome_reports.sqlite": {"outcome_reports"},
    "secondary_reports.sqlite": {"secondary_reports"},
    "ab_tests.sqlite": {"ab_tests"},
    "video_segment_metrics.sqlite": {"video_segment_metrics"},
    "ad_limits.sqlite": {"ad_limits"},
}

SQLITE_SCHEMAS = {
    "ads": {
        "ad_id": "TEXT", "campaign_id": "TEXT", "ad_copy": "TEXT",
        "cta": "TEXT", "media_path": "TEXT", "ad_source": "TEXT",
        "brand": "TEXT",
    },
    "case_scopes": {
        "scope_id": "TEXT", "case_id": "TEXT", "country": "TEXT",
        "region": "TEXT", "audience": "TEXT", "platform": "TEXT",
        "channel": "TEXT", "device": "TEXT", "os": "TEXT",
        "language": "TEXT", "age_band": "TEXT", "eligible": "INTEGER",
        "max_spend_usd": "REAL",
    },
    "delivery_report": {
        "delivery_id": "TEXT", "scope_id": "TEXT",
        "delivery_date": "TEXT", "impressions": "INTEGER",
        "clicks": "INTEGER", "interactions": "INTEGER",
        "video_starts": "INTEGER", "spend_usd": "REAL", "ad_id": "TEXT",
    },
    "outcome_reports": {
        "report_id": "TEXT", "delivery_id": "TEXT", "event": "TEXT",
        "stage": "TEXT", "count": "INTEGER", "reported_on": "TEXT",
        "settles_on": "TEXT", "measurement_definition": "TEXT",
    },
    "secondary_reports": {
        "report_id": "TEXT", "delivery_id": "TEXT", "metric": "TEXT",
        "numerator": "INTEGER", "denominator": "INTEGER",
        "window_days": "INTEGER", "reported_on": "TEXT",
        "settles_on": "TEXT",
    },
    "ab_tests": {
        "comparison_id": "TEXT", "arm_id": "TEXT", "delivery_id": "TEXT",
        "assignment_method": "TEXT", "changed_element": "TEXT",
        "held_fixed": "TEXT", "reported_on": "TEXT",
    },
    "video_segment_metrics": {
        "segment_report_id": "TEXT", "delivery_id": "TEXT",
        "segment_start_ms": "INTEGER", "segment_end_ms": "INTEGER",
        "playbacks_at_start": "INTEGER", "playbacks_at_end": "INTEGER",
        "cta_clicks": "INTEGER", "reported_on": "TEXT",
    },
    "ad_limits": {
        "limit_id": "TEXT", "scope_id": "TEXT", "ad_id": "TEXT",
        "max_spend_usd": "REAL", "remaining_capacity": "INTEGER",
        "effective_on": "TEXT", "reported_on": "TEXT", "reason": "TEXT",
    },
}

CSV_SCHEMAS = {
    "marketing_requests.csv": {
        "case_id", "campaign_id", "question", "as_of", "budget_usd",
        "objective", "success_event", "secondary_metric",
        "secondary_operator", "secondary_limit_pct",
    },
    "sample_marketing_requests.csv": {
        "case_id", "campaign_id", "question", "as_of", "budget_usd",
        "objective", "success_event", "secondary_metric",
        "secondary_operator", "secondary_limit_pct",
    },
    "sample_output.csv": {
        "case_id", "allocations_json", "unallocated_budget_usd",
        "decision_metrics_json", "creative_recommendations_json",
        "comparisons_json", "evidence_refs_json", "rationale",
    },
    "output.csv": {
        "case_id", "allocations_json", "unallocated_budget_usd",
        "decision_metrics_json", "creative_recommendations_json",
        "comparisons_json", "evidence_refs_json", "rationale",
    },
}

REQUIRED_FIELDS = {
    "ads": ("ad_id", "campaign_id", "ad_source", "brand"),
    "case_scopes": ("scope_id",),
    "delivery_report": (
        "delivery_id", "scope_id", "delivery_date", "spend_usd", "ad_id",
    ),
    "outcome_reports": (
        "report_id", "delivery_id", "event", "stage", "reported_on",
    ),
    "secondary_reports": (
        "report_id", "delivery_id", "metric", "reported_on",
    ),
    "ab_tests": (
        "comparison_id", "arm_id", "delivery_id", "reported_on",
    ),
    "video_segment_metrics": (
        "segment_report_id", "delivery_id", "reported_on",
    ),
    "ad_limits": (
        "limit_id", "scope_id", "ad_id", "effective_on", "reported_on",
    ),
    "marketing_requests": (
        "case_id", "campaign_id", "question", "as_of", "budget_usd",
        "objective", "success_event",
    ),
    "sample_marketing_requests": (
        "case_id", "campaign_id", "question", "as_of", "budget_usd",
        "objective", "success_event",
    ),
}

NUMERIC_FIELDS = {
    "case_scopes": {
        "eligible": "integer", "max_spend_usd": "nonnegative",
    },
    "delivery_report": {
        "impressions": "nonnegative_integer",
        "clicks": "nonnegative_integer",
        "interactions": "nonnegative_integer",
        "video_starts": "nonnegative_integer",
        "spend_usd": "nonnegative",
    },
    "outcome_reports": {"count": "nonnegative_integer"},
    "secondary_reports": {
        "numerator": "nonnegative_integer",
        "denominator": "nonnegative_integer",
        "window_days": "nonnegative_integer",
    },
    "video_segment_metrics": {
        "segment_start_ms": "nonnegative_integer",
        "segment_end_ms": "nonnegative_integer",
        "playbacks_at_start": "nonnegative_integer",
        "playbacks_at_end": "nonnegative_integer",
        "cta_clicks": "nonnegative_integer",
    },
    "ad_limits": {
        "max_spend_usd": "nonnegative",
        "remaining_capacity": "nonnegative_integer",
    },
    "marketing_requests": {
        "budget_usd": "nonnegative",
        "outcome_value_usd": "number",
        "incentive_cost_usd": "nonnegative",
        "secondary_limit_pct": "nonnegative",
    },
    "sample_marketing_requests": {
        "budget_usd": "nonnegative",
        "outcome_value_usd": "number",
        "incentive_cost_usd": "nonnegative",
        "secondary_limit_pct": "nonnegative",
    },
}

DATE_FIELDS = {
    "case_scopes": (),
    "delivery_report": ("delivery_date",),
    "outcome_reports": ("reported_on", "settles_on"),
    "secondary_reports": ("reported_on", "settles_on"),
    "ab_tests": ("reported_on",),
    "video_segment_metrics": ("reported_on",),
    "ad_limits": ("effective_on", "reported_on"),
    "marketing_requests": ("as_of", "decision_deadline"),
    "sample_marketing_requests": ("as_of", "decision_deadline"),
}

DOMAIN_TABLES = {
    "fact_requests": """
        case_id TEXT, campaign_id TEXT, question TEXT, as_of TEXT,
        decision_deadline TEXT, budget_usd REAL, objective TEXT,
        success_event TEXT, outcome_value_usd REAL,
        incentive_cost_usd REAL, secondary_metric TEXT,
        secondary_operator TEXT, secondary_limit_pct REAL
    """,
    "dim_ads": """
        ad_id TEXT, campaign_id TEXT, ad_copy TEXT, cta TEXT,
        media_path TEXT, ad_source TEXT, brand TEXT
    """,
    "fact_scopes": """
        scope_id TEXT, case_id TEXT, country TEXT, region TEXT,
        audience TEXT, platform TEXT, channel TEXT, device TEXT,
        os TEXT, language TEXT, age_band TEXT, eligible INTEGER,
        max_spend_usd REAL
    """,
    "fact_deliveries": """
        delivery_id TEXT, scope_id TEXT, delivery_date TEXT,
        impressions INTEGER, clicks INTEGER, interactions INTEGER,
        video_starts INTEGER, spend_usd REAL, ad_id TEXT
    """,
    "fact_outcome_reports": """
        report_id TEXT, delivery_id TEXT, event TEXT, stage TEXT,
        count INTEGER, reported_on TEXT, settles_on TEXT,
        measurement_definition TEXT
    """,
    "fact_secondary_reports": """
        report_id TEXT, delivery_id TEXT, metric TEXT,
        numerator INTEGER, denominator INTEGER, window_days INTEGER,
        reported_on TEXT, settles_on TEXT
    """,
    "fact_ab_tests": """
        comparison_id TEXT, arm_id TEXT, delivery_id TEXT,
        assignment_method TEXT, changed_element TEXT, held_fixed TEXT,
        reported_on TEXT
    """,
    "fact_video_segments": """
        segment_report_id TEXT, delivery_id TEXT,
        segment_start_ms INTEGER, segment_end_ms INTEGER,
        playbacks_at_start INTEGER, playbacks_at_end INTEGER,
        cta_clicks INTEGER, reported_on TEXT
    """,
    "fact_ad_limits": """
        limit_id TEXT, scope_id TEXT, ad_id TEXT,
        max_spend_usd REAL, remaining_capacity INTEGER,
        effective_on TEXT, reported_on TEXT, reason TEXT
    """,
    "dim_campaign_briefs": """
        campaign_id TEXT, brief_title TEXT, brief_text TEXT
    """,
    "fact_creative_assets": """
        media_path TEXT, media_type TEXT, mime_type TEXT,
        size_bytes INTEGER, sha256 TEXT, modified_at TEXT,
        image_width INTEGER, image_height INTEGER, image_format TEXT,
        inspection_status TEXT, semantic_analysis TEXT
    """,
    "fact_json_documents": """
        document_id TEXT, document_json TEXT
    """,
}

ENTITY_TABLES = {
    "marketing_requests": "fact_requests",
    "sample_marketing_requests": "fact_requests",
    "ads": "dim_ads",
    "case_scopes": "fact_scopes",
    "delivery_report": "fact_deliveries",
    "outcome_reports": "fact_outcome_reports",
    "secondary_reports": "fact_secondary_reports",
    "ab_tests": "fact_ab_tests",
    "video_segment_metrics": "fact_video_segments",
    "ad_limits": "fact_ad_limits",
    "campaign_brief": "dim_campaign_briefs",
    "creative_asset": "fact_creative_assets",
    "json_document": "fact_json_documents",
}

IDENTIFIER_FIELDS = {
    "ads": ("ad_id",),
    "case_scopes": ("scope_id",),
    "delivery_report": ("delivery_id",),
    "outcome_reports": ("report_id",),
    "secondary_reports": ("report_id",),
    "ab_tests": ("comparison_id", "arm_id", "delivery_id"),
    "video_segment_metrics": ("segment_report_id",),
    "ad_limits": ("limit_id",),
    "marketing_requests": ("case_id",),
    "sample_marketing_requests": ("case_id",),
}


@dataclass
class SourceRecord:
    source_path: str
    source_kind: str
    entity_type: str
    record_id: str
    entity_id: str
    record: dict
    analysis_eligible: bool
    validation_issues: list[dict] = field(default_factory=list)


@dataclass
class SourceSnapshot:
    source_path: str
    source_kind: str
    sha256: str
    size_bytes: int
    modified_ns: int
    records: list[SourceRecord]
    source_issues: list[dict] = field(default_factory=list)


class PipelineError(RuntimeError):
    pass


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _json(value):
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def _file_hash(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _quote(name):
    return '"' + str(name).replace('"', '""') + '"'


def _issue(code, message, severity="error", value=None):
    return {
        "issue_code": code,
        "message": message,
        "severity": severity,
        "value": value,
    }


def _field_present(value):
    return value is not None and (
        not isinstance(value, str) or bool(value.strip())
    )


def _number(value):
    if value is None or value == "":
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _date_valid(value):
    if value in (None, ""):
        return True
    try:
        date.fromisoformat(str(value)[:10])
        return True
    except ValueError:
        return False


def _analysis_eligible(source_path):
    name = Path(source_path).name.casefold()
    return name not in {
        "sample_marketing_requests.csv",
        "sample_output.csv",
        "output.csv",
        "config.example.json",
    }


def discover_sources(dataset_root=DATASET, project_root=ROOT):
    dataset_root = Path(dataset_root).resolve()
    project_root = Path(project_root).resolve()
    sources = []
    for path in sorted(dataset_root.rglob("*")):
        if not path.is_file():
            continue
        relative = path.relative_to(project_root).as_posix()
        suffix = path.suffix.casefold()
        in_briefs = "campaign_briefs" in path.relative_to(dataset_root).parts
        in_media = "media" in path.relative_to(dataset_root).parts
        if suffix in (".sqlite", ".db", ".csv", ".json", ".jsonl"):
            sources.append((path, relative))
        elif suffix == ".md" and in_briefs:
            sources.append((path, relative))
        elif suffix in MEDIA_SUFFIXES and in_media:
            sources.append((path, relative))

    config_directory = project_root / "code" / "config"
    if config_directory.exists():
        sources.extend(
            (path, path.relative_to(project_root).as_posix())
            for path in sorted(config_directory.glob("*.json"))
            if path.is_file()
        )
    return sources


def _natural_id(entity_type, record, row_index):
    for field_name in IDENTIFIER_FIELDS.get(entity_type, ()):
        value = record.get(field_name)
        if _field_present(value):
            return str(value), str(value)
    for field_name in ("campaign_id", "media_path", "document_id"):
        value = record.get(field_name)
        if _field_present(value):
            return str(value), str(value)
    fallback = f"row:{row_index}"
    return fallback, fallback


def _make_record(
    source_path,
    source_kind,
    entity_type,
    record_id,
    entity_id,
    record,
    analysis_eligible,
):
    issues = _validate_record(entity_type, record)
    return SourceRecord(
        source_path=source_path,
        source_kind=source_kind,
        entity_type=entity_type,
        record_id=record_id,
        entity_id=entity_id,
        record=record,
        analysis_eligible=analysis_eligible,
        validation_issues=issues,
    )


def _validate_record(entity_type, record):
    issues = []
    if entity_type == "output_template" and not any(
        _field_present(value) for value in record.values()
    ):
        return [_issue(
            "template_row",
            "Blank output template row is preserved but excluded from analysis.",
            severity="info",
        )]
    for field_name in REQUIRED_FIELDS.get(entity_type, ()):
        if not _field_present(record.get(field_name)):
            issues.append(_issue(
                "missing_required_value",
                f"Required field {field_name} is blank.",
                value={"field": field_name, "value": record.get(field_name)},
            ))
    for field_name, rule in NUMERIC_FIELDS.get(entity_type, {}).items():
        value = record.get(field_name)
        if value in (None, ""):
            continue
        number = _number(value)
        if number is None:
            issues.append(_issue(
                "invalid_numeric_value",
                f"{field_name} is not a finite number.",
                value={"field": field_name, "value": value},
            ))
            continue
        if rule == "integer" and not number.is_integer():
            issues.append(_issue(
                "invalid_integer_value",
                f"{field_name} must be an integer.",
                value={"field": field_name, "value": value},
            ))
        elif rule == "nonnegative_integer" and (
            number < 0 or not number.is_integer()
        ):
            issues.append(_issue(
                "invalid_count",
                f"{field_name} must be a non-negative integer.",
                value={"field": field_name, "value": value},
            ))
        elif rule == "nonnegative" and number < 0:
            issues.append(_issue(
                "negative_measure",
                f"{field_name} cannot be negative.",
                value={"field": field_name, "value": value},
            ))
    for field_name in DATE_FIELDS.get(entity_type, ()):
        value = record.get(field_name)
        if value not in (None, "") and not _date_valid(value):
            issues.append(_issue(
                "invalid_date",
                f"{field_name} is not an ISO-compatible date.",
                value={"field": field_name, "value": value},
            ))
    if entity_type == "case_scopes":
        case_specific = _field_present(record.get("case_id"))
        eligible = record.get("eligible")
        if case_specific and not _field_present(eligible):
            issues.append(_issue(
                "missing_required_value",
                "Case-specific scopes must declare eligibility.",
                value={"field": "eligible", "value": eligible},
            ))
        if not case_specific and (
            _field_present(eligible)
            or _field_present(record.get("max_spend_usd"))
        ):
            issues.append(_issue(
                "inconsistent_general_scope",
                "Unassigned general scopes must not declare case eligibility or a case spend cap.",
                value={
                    "case_id": record.get("case_id"),
                    "eligible": eligible,
                    "max_spend_usd": record.get("max_spend_usd"),
                },
            ))
        if _field_present(eligible) and eligible not in (
            0, 1, "0", "1",
        ):
            issues.append(_issue(
                "invalid_eligibility_flag",
                "eligible must be 0 or 1.",
                value={"eligible": eligible},
            ))
    if entity_type == "delivery_report":
        impressions = _number(record.get("impressions"))
        clicks = _number(record.get("clicks"))
        if impressions is not None and clicks is not None and clicks > impressions:
            issues.append(_issue(
                "clicks_exceed_impressions",
                "Clicks exceed impressions; row is retained for review.",
                severity="warning",
                value={"clicks": clicks, "impressions": impressions},
            ))
    if entity_type == "secondary_reports":
        numerator = _number(record.get("numerator"))
        denominator = _number(record.get("denominator"))
        if denominator == 0:
            issues.append(_issue(
                "zero_secondary_denominator",
                "A zero denominator cannot support a measured rate.",
                severity="warning",
                value={"numerator": numerator, "denominator": denominator},
            ))
        if (
            numerator is not None
            and denominator is not None
            and denominator > 0
            and numerator > denominator
        ):
            issues.append(_issue(
                "secondary_numerator_exceeds_denominator",
                "Secondary numerator exceeds its denominator; verify metric semantics.",
                severity="warning",
                value={"numerator": numerator, "denominator": denominator},
            ))
    return issues


def _sqlite_source(path, source_path, eligible):
    records = []
    issues = []
    table_names = DATABASE_TABLES.get(path.name)
    try:
        uri = path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as connection:
            connection.row_factory = sqlite3.Row
            found = {
                row["name"]
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' "
                    "AND name NOT LIKE 'sqlite_%'"
                )
            }
            if table_names:
                for expected in sorted(table_names - found):
                    issues.append(_issue(
                        "missing_source_table",
                        f"Expected table {expected} is missing from {path.name}.",
                    ))
            for table in sorted(found):
                schema_rows = list(connection.execute(
                    f"PRAGMA table_info({_quote(table)})"
                ))
                actual = {row["name"]: row["type"].upper() for row in schema_rows}
                expected = SQLITE_SCHEMAS.get(table)
                if expected:
                    for column, expected_type in expected.items():
                        if column not in actual:
                            issues.append(_issue(
                                "missing_source_column",
                                f"{path.name}.{table} is missing {column}.",
                            ))
                        elif actual[column] != expected_type:
                            issues.append(_issue(
                                "source_type_mismatch",
                                f"{path.name}.{table}.{column} declares "
                                f"{actual[column]}, expected {expected_type}.",
                                severity="warning",
                                value={"actual": actual[column], "expected": expected_type},
                            ))
                    for column in sorted(set(actual) - set(expected)):
                        issues.append(_issue(
                            "unexpected_source_column",
                            f"{path.name}.{table} has additional column {column}.",
                            severity="info",
                        ))
                primary_keys = [
                    row["name"]
                    for row in sorted(schema_rows, key=lambda item: item["pk"])
                    if row["pk"]
                ]
                seen = {}
                query = f"SELECT * FROM {_quote(table)}"
                for row_index, source_row in enumerate(connection.execute(query), start=1):
                    row = dict(source_row)
                    if primary_keys:
                        key_values = [row.get(key) for key in primary_keys]
                        entity_id = (
                            str(key_values[0])
                            if len(key_values) == 1
                            else _json(key_values)
                        )
                        record_id = _json(key_values)
                    else:
                        entity_id = f"row:{row_index}"
                        record_id = entity_id
                    occurrence = seen.get(record_id, 0) + 1
                    seen[record_id] = occurrence
                    if occurrence > 1:
                        issues.append(_issue(
                            "duplicate_primary_identifier",
                            f"Duplicate primary identifier in {table}.",
                            severity="warning",
                            value={"record_id": record_id, "occurrence": occurrence},
                        ))
                        record_id = f"{record_id}#duplicate:{occurrence}"
                    records.append(_make_record(
                        source_path,
                        "sqlite",
                        table,
                        record_id,
                        entity_id,
                        row,
                        eligible,
                    ))
    except sqlite3.DatabaseError as error:
        raise PipelineError(f"Unable to read SQLite source {source_path}: {error}") from error
    return records, issues


def _csv_source(path, source_path, eligible):
    records = []
    issues = []
    entity_type = path.stem
    try:
        with path.open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            headers = set(reader.fieldnames or [])
            expected = CSV_SCHEMAS.get(path.name)
            if not reader.fieldnames:
                issues.append(_issue("missing_csv_header", "CSV has no header row."))
            elif expected and not expected.issubset(headers):
                issues.append(_issue(
                    "missing_csv_columns",
                    f"CSV is missing columns: {', '.join(sorted(expected - headers))}.",
                ))
            for row_index, row in enumerate(reader, start=1):
                if None in row:
                    issues.append(_issue(
                        "extra_csv_fields",
                        f"CSV row {row_index} has more values than header columns.",
                        severity="warning",
                        value={"row": row_index, "extra_values": row.pop(None)},
                    ))
                row = {key: value for key, value in row.items() if key is not None}
                if path.name == "output.csv":
                    entity_type = "output_template"
                record_id, entity_id = _natural_id(entity_type, row, row_index)
                occurrence = sum(
                    item.entity_id == entity_id
                    for item in records
                ) + 1
                if occurrence > 1:
                    issues.append(_issue(
                        "duplicate_csv_identifier",
                        f"Duplicate {entity_id} identifier in {path.name}; all rows are preserved.",
                        severity="warning",
                        value={"entity_id": entity_id, "occurrence": occurrence},
                    ))
                    record_id = f"{record_id}#duplicate:{occurrence}"
                records.append(_make_record(
                    source_path,
                    "csv",
                    entity_type,
                    record_id,
                    entity_id,
                    row,
                    eligible,
                ))
    except (OSError, UnicodeError, csv.Error) as error:
        raise PipelineError(f"Unable to read CSV source {source_path}: {error}") from error
    return records, issues


def _json_source(path, source_path, eligible, jsonl=False):
    try:
        if jsonl:
            values = []
            with path.open(encoding="utf-8-sig") as stream:
                for line_number, line in enumerate(stream, start=1):
                    if line.strip():
                        values.append((line_number, json.loads(line)))
        else:
            value = json.loads(path.read_text(encoding="utf-8-sig"))
            values = list(enumerate(value, start=1)) if isinstance(value, list) else [(1, value)]
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise PipelineError(f"Unable to parse JSON source {source_path}: {error}") from error
    records = []
    for row_index, value in values:
        record = value if isinstance(value, dict) else {"value": value}
        record_id, entity_id = _natural_id("json_document", record, row_index)
        records.append(_make_record(
            source_path,
            "jsonl" if jsonl else "json",
            "json_document",
            record_id,
            entity_id,
            record,
            eligible,
        ))
    return records, []


def _brief_source(path, source_path):
    content = path.read_text(encoding="utf-8-sig")
    match = re.search(
        r"\*\*Campaign ID\*\*\s+`([^`]+)`",
        content,
    )
    title_match = re.search(r"^#\s+(.+)$", content, re.MULTILINE)
    record = {
        "campaign_id": match.group(1).strip() if match else None,
        "brief_title": title_match.group(1).strip() if title_match else path.stem,
        "brief_text": content,
    }
    return _make_record(
        source_path,
        "markdown",
        "campaign_brief",
        record.get("campaign_id") or path.stem,
        record.get("campaign_id") or path.stem,
        record,
        True,
    )


def _media_source(path, source_path, dataset_root):
    stat = path.stat()
    media_type = "video" if path.suffix.casefold() in (".mp4", ".mov") else "image"
    metadata = {
        "media_path": path.relative_to(Path(dataset_root).resolve()).as_posix(),
        "media_type": media_type,
        "mime_type": mimetypes.guess_type(path.name)[0] or "application/octet-stream",
        "size_bytes": stat.st_size,
        "sha256": _file_hash(path),
        "modified_at": datetime.fromtimestamp(
            stat.st_mtime,
            timezone.utc,
        ).isoformat(timespec="seconds"),
        "image_width": None,
        "image_height": None,
        "image_format": None,
        "inspection_status": "metadata_only",
        "semantic_analysis": "not_performed",
    }
    issues = []
    if media_type == "image":
        try:
            from PIL import Image
            with Image.open(path) as image:
                metadata.update({
                    "image_width": image.width,
                    "image_height": image.height,
                    "image_format": image.format,
                    "inspection_status": "image_metadata_read",
                })
        except ImportError:
            metadata["inspection_status"] = "pillow_unavailable"
            issues.append(_issue(
                "image_metadata_unavailable",
                "Pillow is not installed; file hash and size are retained.",
                severity="warning",
            ))
        except OSError as error:
            metadata["inspection_status"] = "unreadable"
            issues.append(_issue(
                "unreadable_media",
                f"Image metadata could not be read: {error}",
                severity="warning",
            ))
    else:
        metadata["inspection_status"] = "video_metadata_only"
        issues.append(_issue(
            "video_semantics_unavailable",
            "Video frames were not decoded; only file metadata and separately reported segments are available.",
            severity="info",
        ))
    record = _make_record(
        source_path,
        "media",
        "creative_asset",
        metadata["media_path"],
        metadata["media_path"],
        metadata,
        True,
    )
    record.validation_issues.extend(issues)
    return record


def extract_snapshot(path, source_path, project_root=ROOT, dataset_root=DATASET):
    path = Path(path)
    project_root = Path(project_root).resolve()
    dataset_root = Path(dataset_root).resolve()
    digest = _file_hash(path)
    stat = path.stat()
    suffix = path.suffix.casefold()
    eligible = _analysis_eligible(source_path)
    source_issues = []
    if suffix in (".sqlite", ".db"):
        records, source_issues = _sqlite_source(path, source_path, eligible)
        source_kind = "sqlite"
    elif suffix == ".csv":
        records, source_issues = _csv_source(path, source_path, eligible)
        source_kind = "csv"
    elif suffix == ".json":
        records, source_issues = _json_source(path, source_path, eligible)
        source_kind = "json"
    elif suffix == ".jsonl":
        records, source_issues = _json_source(path, source_path, eligible, jsonl=True)
        source_kind = "jsonl"
    elif suffix == ".md" and "campaign_briefs" in path.parts:
        records = [_brief_source(path, source_path)]
        source_kind = "markdown"
    elif suffix in MEDIA_SUFFIXES and "media" in path.parts:
        records = [_media_source(path, source_path, dataset_root)]
        source_kind = "media"
    else:
        raise PipelineError(f"Unsupported source type: {source_path}")
    return SourceSnapshot(
        source_path=source_path,
        source_kind=source_kind,
        sha256=digest,
        size_bytes=stat.st_size,
        modified_ns=stat.st_mtime_ns,
        records=records,
        source_issues=source_issues,
    )


def _create_schema(connection):
    connection.executescript("""
        PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS warehouse_meta(
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS pipeline_runs(
            run_id TEXT PRIMARY KEY,
            mode TEXT NOT NULL,
            started_at TEXT NOT NULL,
            completed_at TEXT,
            status TEXT NOT NULL,
            attempt INTEGER NOT NULL,
            source_count INTEGER DEFAULT 0,
            changed_source_count INTEGER DEFAULT 0,
            record_count INTEGER DEFAULT 0,
            issue_count INTEGER DEFAULT 0,
            error TEXT
        );
        CREATE TABLE IF NOT EXISTS source_manifest(
            source_path TEXT PRIMARY KEY,
            source_kind TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            size_bytes INTEGER NOT NULL,
            modified_ns INTEGER NOT NULL,
            record_count INTEGER NOT NULL,
            last_seen_at TEXT NOT NULL,
            last_success_run_id TEXT NOT NULL,
            is_present INTEGER NOT NULL DEFAULT 1
        );
        CREATE TABLE IF NOT EXISTS source_versions(
            source_path TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            first_seen_run_id TEXT NOT NULL,
            last_seen_run_id TEXT NOT NULL,
            size_bytes INTEGER NOT NULL,
            record_count INTEGER NOT NULL,
            PRIMARY KEY(source_path, sha256)
        );
        CREATE TABLE IF NOT EXISTS raw_records(
            raw_id INTEGER PRIMARY KEY,
            source_path TEXT NOT NULL,
            source_kind TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            record_id TEXT NOT NULL,
            entity_id TEXT,
            record_hash TEXT NOT NULL,
            record_json TEXT NOT NULL,
            source_file_hash TEXT NOT NULL,
            first_seen_run_id TEXT NOT NULL,
            loaded_at TEXT NOT NULL,
            UNIQUE(source_path, record_id, record_hash)
        );
        CREATE TABLE IF NOT EXISTS stg_records(
            source_path TEXT NOT NULL,
            source_kind TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            record_id TEXT NOT NULL,
            entity_id TEXT,
            record_hash TEXT NOT NULL,
            record_json TEXT NOT NULL,
            normalized_json TEXT,
            validation_status TEXT NOT NULL,
            issues_json TEXT NOT NULL,
            analysis_eligible INTEGER NOT NULL,
            is_present INTEGER NOT NULL,
            last_seen_run_id TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY(source_path, record_id)
        );
        CREATE TABLE IF NOT EXISTS processed_records(
            source_path TEXT NOT NULL,
            source_kind TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            record_id TEXT NOT NULL,
            entity_id TEXT,
            record_hash TEXT NOT NULL,
            record_json TEXT NOT NULL,
            normalized_json TEXT NOT NULL,
            analysis_eligible INTEGER NOT NULL,
            pipeline_run_id TEXT NOT NULL,
            PRIMARY KEY(source_path, record_id)
        );
        CREATE TABLE IF NOT EXISTS processed_record_history(
            source_path TEXT NOT NULL,
            record_id TEXT NOT NULL,
            record_hash TEXT NOT NULL,
            normalized_json TEXT NOT NULL,
            first_processed_run_id TEXT NOT NULL,
            last_processed_run_id TEXT NOT NULL,
            PRIMARY KEY(source_path, record_id, record_hash)
        );
        CREATE TABLE IF NOT EXISTS quality_issues(
            issue_id TEXT PRIMARY KEY,
            source_path TEXT NOT NULL,
            entity_type TEXT,
            record_id TEXT,
            issue_code TEXT NOT NULL,
            severity TEXT NOT NULL,
            message TEXT NOT NULL,
            value_json TEXT,
            status TEXT NOT NULL DEFAULT 'open',
            first_seen_at TEXT NOT NULL,
            last_seen_at TEXT NOT NULL,
            last_seen_run_id TEXT NOT NULL,
            occurrence_count INTEGER NOT NULL DEFAULT 1
        );
        CREATE TABLE IF NOT EXISTS lineage(
            derived_table TEXT NOT NULL,
            source_path TEXT NOT NULL,
            source_record_id TEXT NOT NULL,
            source_record_hash TEXT NOT NULL,
            pipeline_run_id TEXT NOT NULL,
            PRIMARY KEY(
                derived_table, source_path, source_record_id,
                source_record_hash
            )
        );
        CREATE INDEX IF NOT EXISTS idx_raw_source_entity
            ON raw_records(source_path, entity_type, entity_id);
        CREATE INDEX IF NOT EXISTS idx_stg_current
            ON stg_records(entity_type, is_present, validation_status);
        CREATE INDEX IF NOT EXISTS idx_processed_entity
            ON processed_records(entity_type, analysis_eligible);
        CREATE INDEX IF NOT EXISTS idx_quality_run
            ON quality_issues(last_seen_run_id, severity);
    """)
    for table, columns in DOMAIN_TABLES.items():
        connection.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {_quote(table)}(
                source_path TEXT NOT NULL,
                source_record_id TEXT NOT NULL,
                source_hash TEXT NOT NULL,
                pipeline_run_id TEXT NOT NULL,
                analysis_eligible INTEGER NOT NULL,
                {columns},
                PRIMARY KEY(source_path, source_record_id)
            )
            """
        )
    for table in DOMAIN_TABLES:
        connection.execute(
            f"CREATE INDEX IF NOT EXISTS idx_{table}_eligible "
            f"ON {_quote(table)}(analysis_eligible)"
        )
    current_version = connection.execute(
        "SELECT value FROM warehouse_meta WHERE key='schema_version'"
    ).fetchone()
    if current_version and int(current_version[0]) > SCHEMA_VERSION:
        raise PipelineError(
            f"Warehouse schema version {current_version[0]} is newer than supported {SCHEMA_VERSION}."
        )
    schema_changed = (
        current_version is None
        or int(current_version[0]) != SCHEMA_VERSION
    )
    connection.execute(
        "INSERT INTO warehouse_meta(key,value) VALUES('schema_version',?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (str(SCHEMA_VERSION),),
    )
    connection.commit()
    return schema_changed


def _open_database(database):
    connection = sqlite3.connect(database, timeout=30)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA busy_timeout=30000")
    connection.execute("PRAGMA journal_mode=WAL")
    schema_changed = _create_schema(connection)
    return connection, schema_changed


def _record_issue(connection, run_id, source_path, entity_type, record_id, item):
    key_material = "|".join((
        source_path,
        entity_type or "",
        record_id or "",
        item["issue_code"],
    ))
    issue_id = hashlib.sha256(key_material.encode("utf-8")).hexdigest()
    now = utc_now()
    connection.execute(
        """
        INSERT INTO quality_issues(
            issue_id,source_path,entity_type,record_id,issue_code,severity,
            message,value_json,status,first_seen_at,last_seen_at,
            last_seen_run_id,occurrence_count
        ) VALUES(?,?,?,?,?,?,?,?,'open',?,?,?,1)
        ON CONFLICT(issue_id) DO UPDATE SET
            severity=excluded.severity,
            message=excluded.message,
            value_json=excluded.value_json,
            status='open',
            last_seen_at=excluded.last_seen_at,
            last_seen_run_id=excluded.last_seen_run_id,
            occurrence_count=quality_issues.occurrence_count+1
        """,
        (
            issue_id,
            source_path,
            entity_type,
            record_id,
            item["issue_code"],
            item["severity"],
            item["message"],
            _json(item.get("value")) if item.get("value") is not None else None,
            now,
            now,
            run_id,
        ),
    )


def _validate_source_shapes(snapshots, source_paths, run_id, connection):
    found = {Path(path).name for path in source_paths}
    missing = sorted(set(DATABASE_TABLES) - found)
    if missing:
        for name in missing:
            _record_issue(
                connection,
                run_id,
                f"dataset/{name}",
                "sqlite",
                "__source__",
                _issue("missing_required_database", f"Required SQLite database {name} is missing."),
            )
    for snapshot in snapshots:
        for item in snapshot.source_issues:
            _record_issue(
                connection,
                run_id,
                snapshot.source_path,
                None,
                "__source__",
                item,
            )
        for record in snapshot.records:
            for item in record.validation_issues:
                _record_issue(
                    connection,
                    run_id,
                    record.source_path,
                    record.entity_type,
                    record.record_id,
                    item,
                )


def _mark_missing_sources(connection, discovered_paths, run_id):
    if not discovered_paths:
        return
    placeholders = ",".join("?" for _ in discovered_paths)
    connection.execute(
        f"UPDATE source_manifest SET is_present=0 WHERE source_path NOT IN ({placeholders})",
        tuple(discovered_paths),
    )
    connection.execute(
        f"UPDATE stg_records SET is_present=0,last_seen_run_id=? "
        f"WHERE source_path NOT IN ({placeholders})",
        (run_id, *discovered_paths),
    )


def _insert_snapshots(connection, snapshots, changed_paths, run_id, mode):
    now = utc_now()
    for snapshot in snapshots:
        record_count = len(snapshot.records)
        connection.execute(
            """
            INSERT INTO source_manifest(
                source_path,source_kind,sha256,size_bytes,modified_ns,
                record_count,last_seen_at,last_success_run_id,is_present
            ) VALUES(?,?,?,?,?,?,?,?,1)
            ON CONFLICT(source_path) DO UPDATE SET
                source_kind=excluded.source_kind,
                sha256=excluded.sha256,
                size_bytes=excluded.size_bytes,
                modified_ns=excluded.modified_ns,
                record_count=excluded.record_count,
                last_seen_at=excluded.last_seen_at,
                last_success_run_id=excluded.last_success_run_id,
                is_present=1
            """,
            (
                snapshot.source_path,
                snapshot.source_kind,
                snapshot.sha256,
                snapshot.size_bytes,
                snapshot.modified_ns,
                record_count,
                now,
                run_id,
            ),
        )
        connection.execute(
            """
            INSERT INTO source_versions(
                source_path,sha256,first_seen_run_id,last_seen_run_id,
                size_bytes,record_count
            ) VALUES(?,?,?,?,?,?)
            ON CONFLICT(source_path,sha256) DO UPDATE SET
                last_seen_run_id=excluded.last_seen_run_id,
                size_bytes=excluded.size_bytes,
                record_count=excluded.record_count
            """,
            (
                snapshot.source_path,
                snapshot.sha256,
                run_id,
                run_id,
                snapshot.size_bytes,
                record_count,
            ),
        )
        if snapshot.source_path not in changed_paths:
            connection.execute(
                "UPDATE stg_records SET is_present=1,last_seen_run_id=? "
                "WHERE source_path=?",
                (run_id, snapshot.source_path),
            )
            continue

        connection.execute(
            "UPDATE stg_records SET is_present=0 WHERE source_path=?",
            (snapshot.source_path,),
        )
        connection.execute(
            "UPDATE quality_issues SET status='resolved',last_seen_at=? "
            "WHERE source_path=? AND status='open'",
            (now, snapshot.source_path),
        )
        for record in snapshot.records:
            record_json = _json(record.record)
            record_hash = hashlib.sha256(
                record_json.encode("utf-8")
            ).hexdigest()
            status = (
                "invalid"
                if any(
                    issue["severity"] == "error"
                    for issue in record.validation_issues
                )
                else "valid"
            )
            normalized_json = (
                _json(transform_record(record.entity_type, record.record))
                if mode == "etl" and status == "valid"
                else None
            )
            connection.execute(
                """
                INSERT OR IGNORE INTO raw_records(
                    source_path,source_kind,entity_type,record_id,entity_id,
                    record_hash,record_json,source_file_hash,
                    first_seen_run_id,loaded_at
                ) VALUES(?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    record.source_path,
                    record.source_kind,
                    record.entity_type,
                    record.record_id,
                    record.entity_id,
                    record_hash,
                    record_json,
                    snapshot.sha256,
                    run_id,
                    now,
                ),
            )
            connection.execute(
                """
                INSERT INTO stg_records(
                    source_path,source_kind,entity_type,record_id,entity_id,
                    record_hash,record_json,normalized_json,
                    validation_status,issues_json,analysis_eligible,
                    is_present,last_seen_run_id,updated_at
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(source_path,record_id) DO UPDATE SET
                    source_kind=excluded.source_kind,
                    entity_type=excluded.entity_type,
                    entity_id=excluded.entity_id,
                    record_hash=excluded.record_hash,
                    record_json=excluded.record_json,
                    normalized_json=excluded.normalized_json,
                    validation_status=excluded.validation_status,
                    issues_json=excluded.issues_json,
                    analysis_eligible=excluded.analysis_eligible,
                    is_present=1,
                    last_seen_run_id=excluded.last_seen_run_id,
                    updated_at=excluded.updated_at
                """,
                (
                    record.source_path,
                    record.source_kind,
                    record.entity_type,
                    record.record_id,
                    record.entity_id,
                    record_hash,
                    record_json,
                    normalized_json,
                    status,
                    _json(record.validation_issues),
                    int(record.analysis_eligible),
                    1,
                    run_id,
                    now,
                ),
            )


def _load_current_records(connection):
    return list(connection.execute(
        """
        SELECT source_path,source_kind,entity_type,record_id,entity_id,
               record_hash,record_json,normalized_json,analysis_eligible
        FROM stg_records
        WHERE is_present=1 AND validation_status='valid'
        ORDER BY source_path,record_id
        """
    ))


def _relationship_checks(connection, run_id):
    connection.execute(
        "UPDATE quality_issues SET status='resolved',last_seen_at=? "
        "WHERE issue_code='orphan_reference' AND status='open'",
        (utc_now(),),
    )
    current = _load_current_records(connection)
    indexes = {}
    for row in current:
        indexes.setdefault(row["entity_type"], set()).add(row["entity_id"])
    checks = {
        "case_scopes": (("case_id", "marketing_requests", "case_id"),),
        "delivery_report": (
            ("scope_id", "case_scopes", "scope_id"),
            ("ad_id", "ads", "ad_id"),
        ),
        "outcome_reports": (("delivery_id", "delivery_report", "delivery_id"),),
        "secondary_reports": (("delivery_id", "delivery_report", "delivery_id"),),
        "ab_tests": (("delivery_id", "delivery_report", "delivery_id"),),
        "video_segment_metrics": (("delivery_id", "delivery_report", "delivery_id"),),
        "ad_limits": (
            ("scope_id", "case_scopes", "scope_id"),
            ("ad_id", "ads", "ad_id"),
        ),
        "marketing_requests": (("campaign_id", "campaign_brief", "campaign_id"),),
        "sample_marketing_requests": (("campaign_id", "campaign_brief", "campaign_id"),),
    }
    findings = []
    for row in current:
        payload = json.loads(row["record_json"])
        for field_name, target_type, target_key in checks.get(row["entity_type"], ()):
            value = payload.get(field_name)
            if not _field_present(value):
                continue
            target_values = indexes.get(target_type, set())
            if target_type == "marketing_requests":
                target_values = {
                    json.loads(item["record_json"]).get(target_key)
                    for item in current
                    if item["entity_type"] in (
                        "marketing_requests",
                        "sample_marketing_requests",
                    )
                }
            if value not in target_values:
                findings.append((
                    row["source_path"],
                    row["entity_type"],
                    row["record_id"],
                    _issue(
                        "orphan_reference",
                        f"{row['entity_type']}.{field_name} references missing "
                        f"{target_type}.{target_key}={value!r}; row is retained.",
                        severity="warning",
                        value={"field": field_name, "value": value},
                    ),
                ))
    for source_path, entity_type, record_id, item in findings:
        _record_issue(
            connection,
            run_id,
            source_path,
            entity_type,
            record_id,
            item,
        )
    return len(findings)


def _coerce(value, declared_type):
    if value is None or value == "":
        return None
    if declared_type == "TEXT":
        return str(value).strip()
    if declared_type == "INTEGER":
        number = _number(value)
        if number is None or not number.is_integer():
            raise ValueError(f"Invalid INTEGER value: {value!r}")
        return int(number)
    if declared_type == "REAL":
        number = _number(value)
        if number is None:
            raise ValueError(f"Invalid REAL value: {value!r}")
        return number
    return value


def transform_record(entity_type, record):
    table = ENTITY_TABLES.get(entity_type)
    if table is None:
        return dict(record)
    if entity_type in ("campaign_brief", "creative_asset", "json_document"):
        return dict(record)
    declared = {}
    schema = SQLITE_SCHEMAS.get(entity_type)
    if schema:
        declared.update(schema)
    if entity_type in ("marketing_requests", "sample_marketing_requests"):
        declared.update({
            "budget_usd": "REAL",
            "outcome_value_usd": "REAL",
            "incentive_cost_usd": "REAL",
            "secondary_limit_pct": "REAL",
        })
    normalized = dict(record)
    for key, kind in declared.items():
        if key in normalized:
            normalized[key] = _coerce(normalized[key], kind)
    return normalized


def _materialize_processed(connection, run_id):
    connection.execute("DELETE FROM processed_records")
    for table in DOMAIN_TABLES:
        connection.execute(f"DELETE FROM {_quote(table)}")

    staged = _load_current_records(connection)
    for row in staged:
        normalized_json = row["normalized_json"]
        if normalized_json is None:
            normalized_json = _json(transform_record(
                row["entity_type"],
                json.loads(row["record_json"]),
            ))
            connection.execute(
                "UPDATE stg_records SET normalized_json=? "
                "WHERE source_path=? AND record_id=?",
                (normalized_json, row["source_path"], row["record_id"]),
            )
        normalized = json.loads(normalized_json)
        connection.execute(
            """
            INSERT INTO processed_records(
                source_path,source_kind,entity_type,record_id,entity_id,
                record_hash,record_json,normalized_json,analysis_eligible,
                pipeline_run_id
            ) VALUES(?,?,?,?,?,?,?,?,?,?)
            """,
            (
                row["source_path"],
                row["source_kind"],
                row["entity_type"],
                row["record_id"],
                row["entity_id"],
                row["record_hash"],
                row["record_json"],
                normalized_json,
                row["analysis_eligible"],
                run_id,
            ),
        )
        connection.execute(
            """
            INSERT INTO processed_record_history(
                source_path,record_id,record_hash,normalized_json,
                first_processed_run_id,last_processed_run_id
            ) VALUES(?,?,?,?,?,?)
            ON CONFLICT(source_path,record_id,record_hash) DO UPDATE SET
                last_processed_run_id=excluded.last_processed_run_id
            """,
            (
                row["source_path"],
                row["record_id"],
                row["record_hash"],
                normalized_json,
                run_id,
                run_id,
            ),
        )
        table = ENTITY_TABLES.get(row["entity_type"])
        if table is None:
            continue
        fact_columns = [
            item["name"]
            for item in connection.execute(
                f"PRAGMA table_info({_quote(table)})"
            )
            if item["name"] not in (
                "source_path", "source_record_id", "source_hash",
                "pipeline_run_id", "analysis_eligible",
            )
        ]
        values = [
            row["source_path"],
            row["record_id"],
            row["record_hash"],
            run_id,
            row["analysis_eligible"],
        ]
        values.extend(normalized.get(column) for column in fact_columns)
        placeholders = ",".join("?" for _ in values)
        columns = [
            "source_path", "source_record_id", "source_hash",
            "pipeline_run_id", "analysis_eligible",
        ] + fact_columns
        connection.execute(
            f"INSERT INTO {_quote(table)}({','.join(_quote(x) for x in columns)}) "
            f"VALUES({placeholders})",
            values,
        )
        connection.execute(
            """
            INSERT OR IGNORE INTO lineage(
                derived_table,source_path,source_record_id,
                source_record_hash,pipeline_run_id
            ) VALUES(?,?,?,?,?)
            """,
            (
                table,
                row["source_path"],
                row["record_id"],
                row["record_hash"],
                run_id,
            ),
        )
    connection.execute(
        """
        INSERT OR IGNORE INTO lineage(
            derived_table,source_path,source_record_id,
            source_record_hash,pipeline_run_id
        )
        SELECT 'processed_records',source_path,record_id,record_hash,?
        FROM processed_records
        """,
        (run_id,),
    )
    return len(staged)


def _setup_logger(log_path):
    log_path = Path(log_path)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("orchestrate.data_pipeline")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()
    handler = logging.FileHandler(log_path, encoding="utf-8")
    handler.setFormatter(logging.Formatter(
        "%(asctime)s %(levelname)s %(message)s"
    ))
    logger.addHandler(handler)
    return logger


def _close_logger(logger):
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.flush()
        handler.close()


def _quality_summary(connection, run_id):
    issues = list(connection.execute(
        """
        SELECT severity,issue_code,source_path,record_id,message,status
        FROM quality_issues WHERE last_seen_run_id=?
        ORDER BY CASE severity
            WHEN 'error' THEN 0 WHEN 'warning' THEN 1 ELSE 2 END,
            source_path,issue_code
        """,
        (run_id,),
    ))
    counts = {}
    for row in issues:
        counts[row["severity"]] = counts.get(row["severity"], 0) + 1
    sources = list(connection.execute(
        "SELECT source_kind,COUNT(*) AS file_count,SUM(record_count) AS rows "
        "FROM source_manifest WHERE is_present=1 GROUP BY source_kind "
        "ORDER BY source_kind"
    ))
    records = connection.execute(
        "SELECT COUNT(*) FROM processed_records"
    ).fetchone()[0]
    valid_staging, invalid_staging = connection.execute(
        "SELECT SUM(validation_status='valid'),SUM(validation_status='invalid') "
        "FROM stg_records WHERE is_present=1"
    ).fetchone()
    return {
        "run_id": run_id,
        "schema_version": SCHEMA_VERSION,
        "source_files": sum(item["file_count"] for item in sources),
        "source_rows": sum(item["rows"] or 0 for item in sources),
        "staging_valid_records": valid_staging or 0,
        "staging_invalid_records": invalid_staging or 0,
        "processed_records": records,
        "issue_counts": counts,
        "sources_by_kind": [
            {
                "source_kind": item["source_kind"],
                "file_count": item["file_count"],
                "record_count": item["rows"] or 0,
            }
            for item in sources
        ],
        "issues": [dict(item) for item in issues],
    }


def _write_quality_report(report_directory, summary, mode, database):
    report_directory = Path(report_directory)
    report_directory.mkdir(parents=True, exist_ok=True)
    payload = dict(summary)
    payload.update({
        "mode": mode,
        "warehouse": str(Path(database).resolve()),
        "generated_at": utc_now(),
    })
    (report_directory / "quality_latest.json").write_text(
        json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False)
        + "\n",
        encoding="utf-8",
    )
    counts = payload["issue_counts"]
    lines = [
        "# Data quality report",
        "",
        f"- Pipeline run: `{payload['run_id']}` ({mode})",
        f"- Warehouse: `{payload['warehouse']}`",
        f"- Source files / rows: {payload['source_files']} / {payload['source_rows']}",
        f"- Staging records valid / quarantined: "
        f"{payload['staging_valid_records']} / {payload['staging_invalid_records']}",
        f"- Processed records: {payload['processed_records']}",
        "- Findings by severity: "
        + (", ".join(f"{key}: {value}" for key, value in sorted(counts.items()))
           or "none"),
        "",
        "Suspicious or invalid source records are retained in raw/staging layers. "
        "Validation findings do not silently delete or rewrite original input data.",
        "",
        "## Source inventory",
        "",
        "| Kind | Files | Records |",
        "|---|---:|---:|",
    ]
    for item in payload["sources_by_kind"]:
        lines.append(
            f"| {item['source_kind']} | {item['file_count']} | "
            f"{item['record_count']} |"
        )
    lines.extend(["", "## Findings", ""])
    if payload["issues"]:
        lines.extend([
            "| Severity | Code | Source | Record | Finding |",
            "|---|---|---|---|---|",
        ])
        for item in payload["issues"]:
            message = item["message"].replace("|", "/").replace("\n", " ")
            lines.append(
                f"| {item['severity']} | {item['issue_code']} | "
                f"{item['source_path']} | {item['record_id'] or ''} | "
                f"{message} |"
            )
    else:
        lines.append("No data-quality issues were detected in this run.")
    (report_directory / "quality_latest.md").write_text(
        "\n".join(lines) + "\n",
        encoding="utf-8",
    )
    return payload


def run_pipeline(
    mode="elt",
    dataset_root=DATASET,
    project_root=ROOT,
    database=DEFAULT_DATABASE,
    report_directory=DEFAULT_REPORT_DIRECTORY,
    log_path=DEFAULT_LOG,
    force=False,
    retries=1,
):
    if mode not in ("etl", "elt"):
        raise ValueError("mode must be 'etl' or 'elt'")
    if retries < 0:
        raise ValueError("retries cannot be negative")
    database = Path(database).resolve()
    database.parent.mkdir(parents=True, exist_ok=True)
    snapshots_discovered = discover_sources(dataset_root, project_root)
    discovered_paths = [relative for _, relative in snapshots_discovered]
    present_db_names = {
        Path(relative).name
        for _, relative in snapshots_discovered
        if Path(relative).suffix.casefold() in (".sqlite", ".db")
    }
    missing_dbs = sorted(set(DATABASE_TABLES) - present_db_names)
    if missing_dbs:
        raise PipelineError(
            "Required SQLite source databases are missing: "
            + ", ".join(missing_dbs)
        )

    logger = _setup_logger(log_path)
    connection, schema_changed = _open_database(database)
    force = force or schema_changed
    with closing(connection):
        for attempt in range(1, retries + 2):
            run_id = str(uuid.uuid4())
            started = utc_now()
            connection.execute(
                """
                INSERT INTO pipeline_runs(
                    run_id,mode,started_at,status,attempt
                ) VALUES(?,?,?,'running',?)
                """,
                (run_id, mode, started, attempt),
            )
            connection.commit()
            changed_paths = []
            snapshots = []
            try:
                known = {
                    row["source_path"]: row["sha256"]
                    for row in connection.execute(
                        "SELECT source_path,sha256 FROM source_manifest "
                        "WHERE is_present=1"
                    )
                }
                for path, source_path in snapshots_discovered:
                    source_hash = _file_hash(path)
                    if not force and known.get(source_path) == source_hash:
                        connection.execute(
                            "UPDATE source_manifest SET last_seen_at=?,"
                            "last_success_run_id=?,is_present=1 WHERE source_path=?",
                            (utc_now(), run_id, source_path),
                        )
                        connection.execute(
                            "UPDATE quality_issues SET last_seen_at=?,"
                            "last_seen_run_id=? WHERE source_path=? "
                            "AND status='open'",
                            (utc_now(), run_id, source_path),
                        )
                        continue
                    snapshots.append(extract_snapshot(
                        path,
                        source_path,
                        project_root,
                        dataset_root,
                    ))
                    changed_paths.append(source_path)

                connection.commit()
                connection.execute("BEGIN IMMEDIATE")
                if mode == "etl":
                    _mark_missing_sources(connection, discovered_paths, run_id)
                    _insert_snapshots(
                        connection,
                        snapshots,
                        set(changed_paths),
                        run_id,
                        mode,
                    )
                    _validate_source_shapes(
                        snapshots,
                        discovered_paths,
                        run_id,
                        connection,
                    )
                    _relationship_checks(connection, run_id)
                    processed_count = _materialize_processed(connection, run_id)
                    connection.commit()
                else:
                    _mark_missing_sources(connection, discovered_paths, run_id)
                    _insert_snapshots(
                        connection,
                        snapshots,
                        set(changed_paths),
                        run_id,
                        mode,
                    )
                    _validate_source_shapes(
                        snapshots,
                        discovered_paths,
                        run_id,
                        connection,
                    )
                    connection.commit()
                    connection.execute("BEGIN IMMEDIATE")
                    _relationship_checks(connection, run_id)
                    processed_count = _materialize_processed(connection, run_id)
                    connection.commit()

                integrity = connection.execute("PRAGMA integrity_check").fetchone()[0]
                if integrity != "ok":
                    raise PipelineError(f"Warehouse integrity check failed: {integrity}")
                issue_count = connection.execute(
                    "SELECT COUNT(*) FROM quality_issues WHERE last_seen_run_id=?",
                    (run_id,),
                ).fetchone()[0]
                actionable_issue_count = connection.execute(
                    "SELECT COUNT(*) FROM quality_issues "
                    "WHERE last_seen_run_id=? AND severity IN ('error','warning')",
                    (run_id,),
                ).fetchone()[0]
                status = (
                    "completed_with_issues"
                    if actionable_issue_count
                    else "completed_with_findings"
                    if issue_count
                    else "completed"
                )
                connection.execute(
                    """
                    UPDATE pipeline_runs SET completed_at=?,status=?,
                        source_count=?,changed_source_count=?,record_count=?,
                        issue_count=? WHERE run_id=?
                    """,
                    (
                        utc_now(),
                        status,
                        len(discovered_paths),
                        len(changed_paths),
                        processed_count,
                        issue_count,
                        run_id,
                    ),
                )
                connection.commit()
                summary = _quality_summary(connection, run_id)
                summary.update({
                    "status": status,
                    "mode": mode,
                    "attempt": attempt,
                    "changed_sources": changed_paths,
                    "changed_source_count": len(changed_paths),
                    "unchanged_source_count": len(discovered_paths) - len(changed_paths),
                    "warehouse": str(database),
                })
                payload = _write_quality_report(
                    report_directory,
                    summary,
                    mode,
                    database,
                )
                logger.info(
                    "pipeline_run=%s mode=%s status=%s sources=%d changed=%d records=%d issues=%d",
                    run_id,
                    mode,
                    status,
                    len(discovered_paths),
                    len(changed_paths),
                    processed_count,
                    issue_count,
                )
                _close_logger(logger)
                return payload
            except Exception as error:
                connection.rollback()
                connection.execute(
                    "UPDATE pipeline_runs SET completed_at=?,status='failed',"
                    "error=? WHERE run_id=?",
                    (utc_now(), f"{type(error).__name__}: {error}", run_id),
                )
                connection.commit()
                logger.exception(
                    "pipeline_run=%s mode=%s attempt=%d failed",
                    run_id,
                    mode,
                    attempt,
                )
                if attempt > retries:
                    _close_logger(logger)
                    raise
    raise PipelineError("Pipeline exhausted retries without a result.")


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Ingest Orchestrate inputs into a layered SQLite warehouse."
    )
    parser.add_argument("--mode", choices=("etl", "elt"), default="elt")
    parser.add_argument("--dataset-root", type=Path, default=DATASET)
    parser.add_argument("--project-root", type=Path, default=ROOT)
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE)
    parser.add_argument("--report-directory", type=Path, default=DEFAULT_REPORT_DIRECTORY)
    parser.add_argument("--log-path", type=Path, default=DEFAULT_LOG)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--retries", type=int, default=1)
    args = parser.parse_args(argv)
    result = run_pipeline(
        mode=args.mode,
        dataset_root=args.dataset_root,
        project_root=args.project_root,
        database=args.database,
        report_directory=args.report_directory,
        log_path=args.log_path,
        force=args.force,
        retries=args.retries,
    )
    print(json.dumps({
        key: value
        for key, value in result.items()
        if key not in ("issues", "sources_by_kind", "changed_sources")
    }, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
