import re
import unittest
import uuid
from contextlib import closing
from datetime import date, datetime
from pathlib import Path

try:
    import pyodbc
except ImportError:  # pragma: no cover
    pyodbc = None

ROOT = Path(__file__).resolve().parents[1]
DB_SRC = ROOT / "src" / "Config_Database"
MODEL = ROOT / "src" / "SM_FMD_DATA_QUALITY.SemanticModel" / "definition"

TABLES = [
    "integration/Tables/Workspace.sql",
    "integration/Tables/Lakehouse.sql",
    "integration/Tables/DataSource.sql",
    "integration/Tables/LandingzoneEntity.sql",
    "integration/Tables/BronzeLayerEntity.sql",
    "integration/Tables/SilverLayerEntity.sql",
    "integration/Tables/SilverLayerDataQualityRule.sql",
    "logging/Tables/DataQualityExecution.sql",
]
VIEWS = [
    "reporting/Views/vw_DataQualityEvaluation.sql",
    "reporting/Views/vw_DataQualityEntity.sql",
    "reporting/Views/vw_DataQualityRule.sql",
    "reporting/Views/vw_DataQualityRuleCoverage.sql",
    "reporting/Views/vw_DataQualityDate.sql",
]
SCHEMAS = ["integration", "logging", "reporting"]


def batches(path):
    text = (DB_SRC / path).read_text(encoding="utf-8-sig")
    return [b for b in re.split(r"^\s*GO\s*$", text, flags=re.M | re.I) if b.strip()]


def connect(database="master"):
    for driver in ("ODBC Driver 18 for SQL Server", "ODBC Driver 17 for SQL Server"):
        try:
            return pyodbc.connect(
                f"DRIVER={{{driver}}};SERVER=(localdb)\\MSSQLLocalDB;DATABASE={database};"
                "Trusted_Connection=yes;TrustServerCertificate=yes",
                autocommit=True,
                timeout=30,
            )
        except pyodbc.Error:
            continue
    return None


T1 = datetime(2023, 5, 1, 10, 0, 0)
T2 = datetime(2023, 5, 2, 10, 0, 0)
T3 = datetime(2024, 2, 29, 8, 30, 0)


class ReportingViews(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if pyodbc is None:
            raise unittest.SkipTest("pyodbc is not installed")
        master = connect()
        if master is None:
            raise unittest.SkipTest("SQL Server LocalDB is not available")
        cls.name = "FMD_DQ_TEST_" + uuid.uuid4().hex[:12]
        master.execute(f"CREATE DATABASE [{cls.name}]")
        master.close()
        cls.db = connect(cls.name)
        for schema in SCHEMAS:
            cls.db.execute(f"CREATE SCHEMA [{schema}]")
        for path in TABLES + VIEWS:
            for batch in batches(path):
                cls.db.execute(batch)
        cls.seed()

    @classmethod
    def tearDownClass(cls):
        db = getattr(cls, "db", None)
        if db is not None:
            db.close()
            master = connect()
            master.execute(f"ALTER DATABASE [{cls.name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
            master.execute(f"DROP DATABASE [{cls.name}]")
            master.close()

    @classmethod
    def seed(cls):
        x = cls.db.execute
        ws = str(uuid.uuid4())
        x("INSERT INTO integration.Workspace (WorkspaceGuid, Name) VALUES (?, 'Data WS')", ws)
        x("INSERT INTO integration.Lakehouse (LakehouseGuid, WorkspaceGuid, Name) VALUES (?, ?, 'LH_SILVER_LAYER')", str(uuid.uuid4()), ws)
        x("INSERT INTO integration.DataSource (ConnectionId, Name, Namespace, Type) VALUES (1, 'ERP', 'erp', 'SQL')")
        for i, active in ((1, 1), (2, 1), (3, 1)):
            x(
                "INSERT INTO integration.LandingzoneEntity (DataSourceId, LakehouseId, SourceSchema, SourceName, FileName, FileType, FilePath, IsActive) "
                f"VALUES (1, 1, 'dbo', 'src{i}', 'src{i}', 'parquet', 'p', {1 if i != 3 else 0})"
            )
            x(f"INSERT INTO integration.BronzeLayerEntity (LandingzoneEntityId, LakehouseId, [Schema], Name, PrimaryKeys) VALUES ({i}, 1, 'dbo', 'b{i}', 'id')")
        # Entity 1 active, 2 active (same display text as 1 to force disambiguation), 3 inactive through landing zone.
        x("INSERT INTO integration.SilverLayerEntity (BronzeLayerEntityId, LakehouseId, [Schema], Name) VALUES (1, 1, 'dbo', 'orders')")
        x("INSERT INTO integration.SilverLayerEntity (BronzeLayerEntityId, LakehouseId, [Schema], Name) VALUES (2, 1, 'sales', 'orders')")
        x("INSERT INTO integration.SilverLayerEntity (BronzeLayerEntityId, LakehouseId, [Schema], Name) VALUES (3, 1, 'dbo', 'archive')")
        rules = [
            (1, "not_null_id", "not_null", 1),   # rule 1: evaluated several times
            (1, "min_rows", "row_count", 1),     # rule 2: row_count breach
            (1, "unique_id", "unique", 1),       # rule 3: never evaluated
            (2, "not_null_id", "not_null", 1),   # rule 4: tied conflicting latest outcomes
            (3, "unique_id", "unique", 0),       # rule 5: inactive rule
            (1, "range_x", "range", 1),         # rule 6: latest Passed with invalid counters
        ]
        for entity, name, rtype, active in rules:
            x(
                "INSERT INTO integration.SilverLayerDataQualityRule (SilverLayerEntityId, RuleName, RuleType, IsActive, Description, [Columns]) "
                "VALUES (?, ?, ?, ?, 'desc', 'id')", entity, name, rtype, active,
            )
        run = str(uuid.uuid4())
        audit = [
            # entity, rule, name, type, severity, total, failed, status, time
            (1, 1, "not_null_id", "not_null", "Warn", 100, 3, "Warned", T1),
            (1, 1, "not_null_id", "not_null", "Warn", 100, 0, "Passed", T2),
            (1, 1, "not_null_id", "not_null", "Warn", 100, 0, "Passed", T2),  # identical duplicate stays
            (1, 2, "min_rows", "row_count", "Fail", 0, 1, "Failed", T2),
            (2, 4, "not_null_id", "not_null", "Warn", 50, 0, "Passed", T3),
            (2, 4, "not_null_id", "not_null", "Warn", 50, 5, "Failed", T3),
            (1, 1, "not_null_id", "not_null", "Warn", 10, 20, "Failed", T1),  # failed > total: invalid counters
            (999, 999, "old_rule", "range", "Fail", 40, 4, "Quarantined", T1),  # deleted entity and rule
            (1, 6, "range_x", "range", "Warn", 10, 20, "Passed", T3),
            (None, None, None, None, None, None, None, None, None),            # nothing but a row
        ]
        for a in audit:
            x(
                "INSERT INTO logging.DataQualityExecution (PipelineRunGuid, SilverLayerEntityId, DataQualityRuleId, RuleName, RuleType, "
                "Severity, TotalRows, FailedRows, Status, LogDateTime) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                run, *a,
            )

    def rows(self, sql):
        with closing(self.db.cursor()) as cur:
            cur.execute(sql)
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]

    def test_fact_keeps_one_row_per_audit_row_with_stable_keys(self):
        rows = self.rows("SELECT * FROM reporting.vw_DataQualityEvaluation")
        self.assertEqual(len(rows), 10)
        self.assertEqual(sum(1 for r in rows if r["Rule Key"] == 1 and r["Evaluation Time"] == T2), 2)
        null_row = [r for r in rows if r["Entity Key"] == -1][0]
        self.assertEqual((null_row["Rule Key"], null_row["Status"], null_row["Audit Issue Flag"]), (-1, "Unknown", 1))
        self.assertIsNone(null_row["Evaluation Date"])
        self.assertEqual([r["Evaluation Date"] for r in rows if r["Evaluation Time"] == T3][0], date(2024, 2, 29))

    def test_row_check_sums_exclude_row_count_and_invalid_rows(self):
        rows = self.rows("SELECT * FROM reporting.vw_DataQualityEvaluation")
        checks = sum(r["Row Check Total Rows"] or 0 for r in rows)
        failed = sum(r["Row Check Failed Rows"] or 0 for r in rows)
        # rule1 3 rows valid (100x3 -> 300... one duplicate pair) + rule4 two rows + removed rule row
        self.assertEqual(checks, 100 + 100 + 100 + 50 + 50 + 40)
        self.assertEqual(failed, 3 + 0 + 0 + 0 + 5 + 4)
        invalid = [r for r in rows if r["Total Rows"] == 10][0]
        self.assertIsNone(invalid["Row Check Total Rows"])
        self.assertIn("Invalid row counters", invalid["Audit Issue"])
        breach = [r for r in rows if r["Rule Type"] == "row_count"][0]
        self.assertIsNone(breach["Row Check Failed Rows"])
        self.assertEqual(breach["Audit Issue Flag"], 0)

    def test_entity_dimension_flattens_chain_and_keeps_historical_members(self):
        rows = {r["Entity Key"]: r for r in self.rows("SELECT * FROM reporting.vw_DataQualityEntity")}
        self.assertEqual(sorted(rows), [-1, 1, 2, 3, 999])
        self.assertEqual(rows[1]["Data Source"], "ERP")
        self.assertEqual(rows[1]["Workspace"], "Data WS")
        self.assertEqual(rows[1]["Table"], "orders")
        self.assertTrue(rows[1]["Is Active"])
        self.assertTrue(rows[3]["Is Active"])  # active Silver entity with inactive Bronze/landing parents
        self.assertFalse(rows[999]["Is Active"])
        self.assertEqual(len({r["Entity"] for r in rows.values()}), len(rows))

    def test_rule_dimension_has_unique_labels_and_historical_members(self):
        rows = {r["Rule Key"]: r for r in self.rows("SELECT * FROM reporting.vw_DataQualityRule")}
        self.assertEqual(sorted(rows), [-1, 1, 2, 3, 4, 5, 6, 999])
        self.assertEqual(len({r["Rule"] for r in rows.values()}), len(rows))
        self.assertIn("old_rule", rows[999]["Rule"])

    def test_coverage_snapshot_latest_never_evaluated_and_ambiguous(self):
        rows = {r["Rule Key"]: r for r in self.rows("SELECT * FROM reporting.vw_DataQualityRuleCoverage")}
        self.assertEqual(sorted(rows), [1, 2, 3, 4, 5, 6])
        self.assertEqual(rows[1]["Latest Status"], "Passed")  # identical duplicate rows are not ambiguous
        self.assertEqual(rows[1]["Last Recorded Evaluation"], T2)
        self.assertEqual(rows[2]["Latest Status"], "Failed")
        self.assertEqual(rows[3]["Latest Status"], "Never Evaluated")
        self.assertIsNone(rows[3]["Last Recorded Evaluation"])
        self.assertEqual(rows[4]["Latest Status"], "Ambiguous")
        self.assertFalse(rows[5]["Is Active"])
        self.assertEqual(rows[6]["Latest Status"], "Unknown")  # invalid counters never show as Passed

    def test_date_calendar_covers_full_years_through_current_year(self):
        rows = self.rows("SELECT MIN([Date]) AS lo, MAX([Date]) AS hi, COUNT(*) AS n, COUNT(DISTINCT [Date]) AS d FROM reporting.vw_DataQualityDate")[0]
        this_year = date.today().year
        self.assertEqual(rows["lo"], date(2023, 1, 1))
        self.assertEqual(rows["hi"], date(this_year, 12, 31))
        self.assertEqual(rows["n"], (rows["hi"] - rows["lo"]).days + 1)
        self.assertEqual(rows["n"], rows["d"])


class ModelDefinition(unittest.TestCase):
    def test_partition_names_with_spaces_are_quoted(self):
        for name in ("Quality Evaluations", "Rule Coverage"):
            text = (MODEL / "tables" / f"{name}.tmdl").read_text(encoding="utf-8")
            self.assertIn(f"\tpartition '{name}' = m", text)

    def test_required_report_binding_names_exist(self):
        if not MODEL.exists():
            self.skipTest("semantic model not present")
        text = "\n".join(p.read_text(encoding="utf-8") for p in MODEL.rglob("*.tmdl"))
        for name in (
            "Active Entities", "Entities With Active Rules", "Rule Coverage (%)", "Entities Without Active Rules",
            "Active Rules", "Active Rules Without Results", "Latest Rule Pass Rate (%)", "Latest Evaluation Time",
            "Configured Rules", "Latest Status Color", "Rule Rule Evaluations".replace("Rule Rule", "Rule"),
            "Passed Evaluations", "Nonpassing Evaluations", "Evaluation Pass Rate (%)", "Row-Rule Checks",
            "Row-Rule Violations", "Row-Rule Check Pass Rate (%)", "Row-Count Breaches", "Last Recorded Evaluation",
            "Recorded Evaluations", "Audit Data Issues", "Evaluation Status Color",
        ):
            self.assertRegex(text, rf"measure '?{re.escape(name)}'? =", name)

    def test_passed_evaluations_exclude_audit_issue_rows(self):
        if not MODEL.exists():
            self.skipTest("semantic model not present")
        text = (MODEL / "tables" / "Quality Evaluations.tmdl").read_text(encoding="utf-8")
        passed = re.search(r"measure 'Passed Evaluations' = (.+)", text).group(1)
        self.assertIn("KEEPFILTERS ( 'Quality Evaluations'[Audit Issue Flag] = 0 )", passed)
        color = re.search(r"measure 'Evaluation Status Color' = (.+)", text).group(1)
        self.assertTrue(color.startswith('IF ( [Audit Data Issues] > 0, "#596579", SWITCH ('))
        total = re.search(r"measure 'Rule Evaluations' = (.+)", text).group(1)
        self.assertNotIn("Audit Issue Flag", total)


if __name__ == "__main__":
    unittest.main()