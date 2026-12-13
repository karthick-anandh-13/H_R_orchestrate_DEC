import csv
import hashlib
import json
import sqlite3
import sys
import tempfile
import unittest

from contextlib import closing
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code"))

from data_pipeline import pipeline
from data_pipeline import eda


OUTPUT_COLUMNS = [
    "case_id",
    "allocations_json",
    "unallocated_budget_usd",
    "decision_metrics_json",
    "creative_recommendations_json",
    "comparisons_json",
    "evidence_refs_json",
    "rationale",
]


def _create_source_databases(dataset):
    examples = {
        "ads": {
            "ad_id": "ad_test",
            "campaign_id": "campaign_test",
            "ad_copy": "Test offer",
            "cta": "Learn more",
            "media_path": "",
            "ad_source": "campaign",
            "brand": "Test",
        },
        "case_scopes": {
            "scope_id": "scope_test",
            "case_id": "case_test",
            "country": "US",
            "region": "Test",
            "audience": "Adults",
            "platform": "web",
            "channel": "search",
            "device": "desktop",
            "os": "web",
            "language": "en",
            "age_band": "18+",
            "eligible": 1,
            "max_spend_usd": 50.0,
        },
        "delivery_report": {
            "delivery_id": "delivery_test",
            "scope_id": "scope_test",
            "delivery_date": "2026-01-02",
            "impressions": 100,
            "clicks": 10,
            "interactions": 10,
            "video_starts": 0,
            "spend_usd": 20.0,
            "ad_id": "ad_test",
        },
        "outcome_reports": {
            "report_id": "outcome_test",
            "delivery_id": "delivery_test",
            "event": "qualified_order",
            "stage": "outcome",
            "count": 4,
            "reported_on": "2026-01-03",
            "settles_on": None,
            "measurement_definition": "One qualified order",
        },
        "secondary_reports": {
            "report_id": "secondary_test",
            "delivery_id": "delivery_test",
            "metric": "return_rate",
            "numerator": 1,
            "denominator": 10,
            "window_days": 7,
            "reported_on": "2026-01-03",
            "settles_on": None,
        },
        "ab_tests": {
            "comparison_id": "comparison_test",
            "arm_id": "arm_a",
            "delivery_id": "delivery_test",
            "assignment_method": "random",
            "changed_element": "headline",
            "held_fixed": "audience, placement",
            "reported_on": "2026-01-03",
        },
        "video_segment_metrics": {
            "segment_report_id": "segment_test",
            "delivery_id": "delivery_test",
            "segment_start_ms": 0,
            "segment_end_ms": 1000,
            "playbacks_at_start": 100,
            "playbacks_at_end": 80,
            "cta_clicks": 2,
            "reported_on": "2026-01-03",
        },
        "ad_limits": {
            "limit_id": "limit_test",
            "scope_id": "scope_test",
            "ad_id": "ad_test",
            "max_spend_usd": 30.0,
            "remaining_capacity": 5,
            "effective_on": "2026-01-01",
            "reported_on": "2026-01-01",
            "reason": "inventory",
        },
    }
    primary_keys = {
        "ads": ("ad_id",),
        "case_scopes": ("scope_id",),
        "delivery_report": ("delivery_id",),
        "outcome_reports": ("report_id",),
        "secondary_reports": ("report_id",),
        "ab_tests": ("comparison_id", "arm_id", "delivery_id"),
        "video_segment_metrics": ("segment_report_id",),
        "ad_limits": ("limit_id",),
    }
    for filename, tables in pipeline.DATABASE_TABLES.items():
        table = next(iter(tables))
        database = dataset / filename
        columns = pipeline.SQLITE_SCHEMAS[table]
        primary = primary_keys[table]
        definitions = []
        for column, kind in columns.items():
            definition = f'"{column}" {kind}'
            if column in primary:
                definition += " NOT NULL"
            definitions.append(definition)
        definitions.append(
            "PRIMARY KEY(" + ",".join(f'"{item}"' for item in primary) + ")"
        )
        with closing(sqlite3.connect(database)) as connection:
            connection.execute(
                f'CREATE TABLE "{table}"({",".join(definitions)})'
            )
            example = examples.get(table)
            if example:
                names = list(columns)
                connection.execute(
                    f'INSERT INTO "{table}"({",".join(names)}) '
                    f'VALUES({",".join("?" for _ in names)})',
                    [example.get(name) for name in names],
                )
                if table == "ab_tests":
                    second_arm = dict(example, arm_id="arm_b")
                    second_arm["delivery_id"] = "delivery_test_b"
                    connection.execute(
                        f'INSERT INTO "{table}"({",".join(names)}) '
                        f'VALUES({",".join("?" for _ in names)})',
                        [second_arm.get(name) for name in names],
                    )
                if table == "delivery_report":
                    second_delivery = dict(
                        example,
                        delivery_id="delivery_test_b",
                        impressions=120,
                        clicks=12,
                        interactions=12,
                        spend_usd=25.0,
                    )
                    connection.execute(
                        f'INSERT INTO "{table}"({",".join(names)}) '
                        f'VALUES({",".join("?" for _ in names)})',
                        [second_delivery.get(name) for name in names],
                    )
                if table == "outcome_reports":
                    second_outcome = dict(
                        example,
                        report_id="outcome_test_b",
                        delivery_id="delivery_test_b",
                        count=5,
                    )
                    connection.execute(
                        f'INSERT INTO "{table}"({",".join(names)}) '
                        f'VALUES({",".join("?" for _ in names)})',
                        [second_outcome.get(name) for name in names],
                    )
                if table == "secondary_reports":
                    second_secondary = dict(
                        example,
                        report_id="secondary_test_b",
                        delivery_id="delivery_test_b",
                        numerator=10,
                        denominator=20,
                    )
                    connection.execute(
                        f'INSERT INTO "{table}"({",".join(names)}) '
                        f'VALUES({",".join("?" for _ in names)})',
                        [second_secondary.get(name) for name in names],
                    )
            connection.commit()


def _write_csv(path, headers, rows):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=headers)
        writer.writeheader()
        writer.writerows(rows)


class PipelineFixture(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.dataset = self.root / "dataset"
        (self.dataset / "campaign_briefs").mkdir(parents=True)
        (self.dataset / "media" / "test").mkdir(parents=True)
        _create_source_databases(self.dataset)

        request = {
            "case_id": "case_test",
            "campaign_id": "campaign_test",
            "question": "Fund qualified orders",
            "as_of": "2026-01-04",
            "decision_deadline": "2026-01-07",
            "budget_usd": "100",
            "objective": "cost_per_outcome",
            "success_event": "qualified_order",
            "outcome_value_usd": "",
            "incentive_cost_usd": "",
            "secondary_metric": "return_rate",
            "secondary_operator": "<=",
            "secondary_limit_pct": "15",
        }
        request_headers = list(request)
        _write_csv(
            self.dataset / "marketing_requests.csv",
            request_headers,
            [request],
        )
        sample_request = dict(request, case_id="sample_case")
        _write_csv(
            self.dataset / "sample_marketing_requests.csv",
            request_headers,
            [sample_request],
        )
        output_row = {column: "" for column in OUTPUT_COLUMNS}
        _write_csv(
            self.dataset / "output.csv",
            OUTPUT_COLUMNS,
            [],
        )
        _write_csv(
            self.dataset / "sample_output.csv",
            OUTPUT_COLUMNS,
            [dict(output_row, case_id="sample_case")],
        )
        (self.dataset / "campaign_briefs" / "test.md").write_text(
            "# Test campaign\n\n- **Campaign ID** `campaign_test`\n",
            encoding="utf-8",
        )
        self.database = self.root / "artifacts" / "warehouse.sqlite"
        self.report_directory = self.root / "artifacts" / "quality"
        self.log_path = self.root / "artifacts" / "logs" / "pipeline.log"

    def tearDown(self):
        self.temporary.cleanup()

    def run_pipeline(self, mode="elt", **overrides):
        options = {
            "mode": mode,
            "dataset_root": self.dataset,
            "project_root": self.root,
            "database": self.database,
            "report_directory": self.report_directory,
            "log_path": self.log_path,
        }
        options.update(overrides)
        return pipeline.run_pipeline(**options)

    def test_unassigned_general_scope_is_valid(self):
        issues = pipeline._validate_record(
            "case_scopes",
            {
                "scope_id": "shared_scope",
                "case_id": None,
                "eligible": None,
                "max_spend_usd": None,
            },
        )
        self.assertFalse(issues)

    def test_compound_primary_keys_are_not_false_duplicate_ids(self):
        self.run_pipeline("elt")
        with closing(sqlite3.connect(self.database)) as connection:
            distinct_ids = connection.execute(
                "SELECT COUNT(DISTINCT entity_id) FROM processed_records "
                "WHERE entity_type='ab_tests'"
            ).fetchone()[0]
            duplicate_ids = connection.execute(
                "SELECT COUNT(*) FROM (SELECT entity_id FROM processed_records "
                "WHERE entity_type='ab_tests' GROUP BY entity_id HAVING COUNT(*)>1)"
            ).fetchone()[0]
        self.assertEqual(distinct_ids, 2)
        self.assertEqual(duplicate_ids, 0)

    def test_elt_is_idempotent_and_reference_rows_are_excluded(self):
        first = self.run_pipeline("elt")
        with closing(sqlite3.connect(self.database)) as connection:
            raw_before = connection.execute(
                "SELECT COUNT(*) FROM raw_records"
            ).fetchone()[0]
            output_eligible = connection.execute(
                "SELECT analysis_eligible FROM processed_records "
                "WHERE source_path='dataset/sample_output.csv' LIMIT 1"
            ).fetchone()[0]
            request_rows = connection.execute(
                "SELECT COUNT(*) FROM fact_requests WHERE analysis_eligible=1"
            ).fetchone()[0]
        second = self.run_pipeline("elt")
        with closing(sqlite3.connect(self.database)) as connection:
            raw_after = connection.execute(
                "SELECT COUNT(*) FROM raw_records"
            ).fetchone()[0]
        self.assertEqual(raw_before, raw_after)
        self.assertEqual(output_eligible, 0)
        self.assertEqual(request_rows, 1)
        self.assertEqual(first["processed_records"], second["processed_records"])
        self.assertEqual(second["changed_source_count"], 0)

    def test_etl_reprocesses_change_and_preserves_old_raw_version(self):
        self.run_pipeline("etl")
        request_path = self.dataset / "marketing_requests.csv"
        with request_path.open(encoding="utf-8", newline="") as stream:
            rows = list(csv.DictReader(stream))
        rows[0]["budget_usd"] = "125"
        _write_csv(request_path, list(rows[0]), rows)
        result = self.run_pipeline("etl")
        with closing(sqlite3.connect(self.database)) as connection:
            budget = connection.execute(
                "SELECT budget_usd FROM fact_requests "
                "WHERE case_id='case_test' AND analysis_eligible=1"
            ).fetchone()[0]
            versions = connection.execute(
                "SELECT COUNT(*) FROM source_versions "
                "WHERE source_path='dataset/marketing_requests.csv'"
            ).fetchone()[0]
            raw_versions = connection.execute(
                "SELECT COUNT(DISTINCT record_hash) FROM raw_records "
                "WHERE source_path='dataset/marketing_requests.csv'"
            ).fetchone()[0]
            connection.commit()
        self.assertEqual(result["changed_source_count"], 1)
        self.assertEqual(budget, 125)
        self.assertEqual(versions, 2)
        self.assertEqual(raw_versions, 2)

    def test_invalid_record_is_quarantined_but_preserved(self):
        request_path = self.dataset / "marketing_requests.csv"
        with request_path.open(encoding="utf-8", newline="") as stream:
            rows = list(csv.DictReader(stream))
        rows[0]["budget_usd"] = "-1"
        _write_csv(request_path, list(rows[0]), rows)
        result = self.run_pipeline("elt")
        with closing(sqlite3.connect(self.database)) as connection:
            staged = connection.execute(
                "SELECT validation_status,record_json FROM stg_records "
                "WHERE source_path='dataset/marketing_requests.csv'"
            ).fetchone()
            raw_count = connection.execute(
                "SELECT COUNT(*) FROM raw_records "
                "WHERE source_path='dataset/marketing_requests.csv'"
            ).fetchone()[0]
            processed_count = connection.execute(
                "SELECT COUNT(*) FROM fact_requests WHERE analysis_eligible=1"
            ).fetchone()[0]
        self.assertEqual(result["staging_invalid_records"], 1)
        self.assertEqual(staged[0], "invalid")
        self.assertEqual(json.loads(staged[1])["budget_usd"], "-1")
        self.assertEqual(raw_count, 1)
        self.assertEqual(processed_count, 0)
        rows[0]["budget_usd"] = "100"
        _write_csv(request_path, list(rows[0]), rows)
        self.run_pipeline("elt")
        with closing(sqlite3.connect(self.database)) as connection:
            issue_status = connection.execute(
                "SELECT status FROM quality_issues "
                "WHERE source_path='dataset/marketing_requests.csv' "
                "AND issue_code='negative_measure'"
            ).fetchone()[0]
        self.assertEqual(issue_status, "resolved")
        repeated = self.run_pipeline("elt")
        self.assertNotIn("error", repeated["issue_counts"])
        self.assertNotIn("warning", repeated["issue_counts"])

    def test_duplicate_csv_ids_are_preserved_and_reported(self):
        request_path = self.dataset / "marketing_requests.csv"
        with request_path.open(encoding="utf-8", newline="") as stream:
            rows = list(csv.DictReader(stream))
        rows.append(dict(rows[0], question="duplicate source row"))
        _write_csv(request_path, list(rows[0]), rows)
        self.run_pipeline("elt")
        with closing(sqlite3.connect(self.database)) as connection:
            staged_count = connection.execute(
                "SELECT COUNT(*) FROM stg_records "
                "WHERE source_path='dataset/marketing_requests.csv' "
                "AND is_present=1"
            ).fetchone()[0]
            issue_count = connection.execute(
                "SELECT COUNT(*) FROM quality_issues "
                "WHERE issue_code='duplicate_csv_identifier'"
            ).fetchone()[0]
        self.assertEqual(staged_count, 2)
        self.assertEqual(issue_count, 1)

    def test_orphan_relationship_is_warned_and_retained(self):
        with closing(sqlite3.connect(
            self.dataset / "delivery_report.sqlite"
        )) as connection:
            connection.execute(
                "UPDATE delivery_report SET scope_id='missing_scope' "
                "WHERE delivery_id='delivery_test'"
            )
            connection.commit()
        self.run_pipeline("elt")
        with closing(sqlite3.connect(self.database)) as connection:
            delivery_count = connection.execute(
                "SELECT COUNT(*) FROM fact_deliveries "
                "WHERE delivery_id='delivery_test'"
            ).fetchone()[0]
            issue_count = connection.execute(
                "SELECT COUNT(*) FROM quality_issues "
                "WHERE issue_code='orphan_reference' "
                "AND record_id=?",
                (json.dumps(["delivery_test"]),),
            ).fetchone()[0]
        self.assertEqual(delivery_count, 1)
        self.assertEqual(issue_count, 1)

    def test_corrupt_json_retries_without_partial_load(self):
        (self.dataset / "broken.json").write_text(
            '{"invalid": ',
            encoding="utf-8",
        )
        with self.assertRaises(pipeline.PipelineError):
            self.run_pipeline("elt", retries=1)
        with closing(sqlite3.connect(self.database)) as connection:
            attempts = connection.execute(
                "SELECT COUNT(*) FROM pipeline_runs WHERE status='failed'"
            ).fetchone()[0]
            raw_count = connection.execute(
                "SELECT COUNT(*) FROM raw_records"
            ).fetchone()[0]
        self.assertEqual(attempts, 2)
        self.assertEqual(raw_count, 0)

    def test_missing_required_source_database_stops_ingestion(self):
        (self.dataset / "ads.sqlite").unlink()
        with self.assertRaisesRegex(
            pipeline.PipelineError,
            "Required SQLite source databases are missing",
        ):
            self.run_pipeline("elt")

    def test_elt_and_etl_have_same_processed_domain_values(self):
        self.run_pipeline("elt")
        elt_database = self.database
        self.database = self.root / "artifacts" / "etl.sqlite"
        self.run_pipeline("etl")
        with closing(sqlite3.connect(elt_database)) as first, closing(
            sqlite3.connect(self.database)
        ) as second:
            for table in pipeline.DOMAIN_TABLES:
                columns = [
                    row[1]
                    for row in first.execute(f'PRAGMA table_info("{table}")')
                    if row[1] != "pipeline_run_id"
                ]
                selection = ",".join(f'"{column}"' for column in columns)
                first_rows = first.execute(
                    f'SELECT {selection} FROM "{table}" '
                    "ORDER BY source_path,source_record_id"
                ).fetchall()
                second_rows = second.execute(
                    f'SELECT {selection} FROM "{table}" '
                    "ORDER BY source_path,source_record_id"
                ).fetchall()
                self.assertEqual(first_rows, second_rows, table)

    def test_eda_obeys_cutoff_and_materializes_context(self):
        self.run_pipeline("elt")
        output = self.root / "artifacts" / "eda"
        result = eda.run_eda(self.database, output)
        self.assertEqual(result["evidence_coverage"]["delivery_rows"], 2)
        self.assertTrue(result["reference_output_records_excluded_from_analysis"])
        self.assertEqual(len(result["budget_scope_utilization"]), 1)
        self.assertEqual(
            result["budget_scope_utilization"][0][
                "historical_campaign_delivery_spend_usd"
            ],
            45,
        )
        self.assertEqual(
            result["report_cutoff_exclusions"]["outcome_reports_published_after_cutoff"],
            0,
        )
        context = eda.request_context(self.database, "case_test")
        self.assertEqual(context["status"], "available")
        self.assertEqual(context["records"][0]["confirmed_outcomes"], 9)
        self.assertAlmostEqual(
            context["records"][0]["secondary_rate_pct"],
            100 * 11 / 30,
        )
        self.assertIn("delivery_test", context["source_ids"])
        self.assertIn("delivery_test_b", context["source_ids"])
        arms = result["ab_test_design_summaries"]
        self.assertEqual(len(arms), 2)
        self.assertEqual(
            sorted(item["confirmed_outcomes"] for item in arms),
            [4, 5],
        )
        self.assertEqual(
            sorted(item["secondary_rate_pct"] for item in arms),
            [10, 50],
        )
        self.assertTrue((output / "eda_latest.json").exists())
        self.assertTrue((output / "campaign_outcomes.png").exists())
        self.run_pipeline("elt")
        stale_context = eda.request_context(
            self.database,
            "case_test",
            "2026-01-04",
        )
        self.assertEqual(stale_context["status"], "unavailable")

    def test_late_reports_are_not_used_as_confirmed_evidence(self):
        self.run_pipeline("elt")
        with closing(sqlite3.connect(
            self.dataset / "outcome_reports.sqlite"
        )) as connection:
            connection.execute(
                "UPDATE outcome_reports SET reported_on='2026-01-05'"
            )
            connection.commit()
        self.run_pipeline("elt")
        result = eda.run_eda(
            self.database,
            self.root / "artifacts" / "eda_late",
        )
        self.assertEqual(
            result["report_cutoff_exclusions"]["outcome_reports_published_after_cutoff"],
            2,
        )
        self.assertEqual(
            result["evidence_coverage"]["with_confirmed_primary_report"],
            0,
        )

    def test_source_database_hashes_are_unchanged(self):
        before = {
            path.name: hashlib.sha256(path.read_bytes()).hexdigest()
            for path in self.dataset.glob("*.sqlite")
        }
        self.run_pipeline("elt")
        after = {
            path.name: hashlib.sha256(path.read_bytes()).hexdigest()
            for path in self.dataset.glob("*.sqlite")
        }
        self.assertEqual(before, after)


if __name__ == "__main__":
    unittest.main()
