"""Exercise cleansing SQL views against LocalDB when available."""

from contextlib import closing
from datetime import date
import hashlib
import json
import re
import unittest
import uuid

from test_data_quality_model import DB_SRC, TABLES, batches, connect, pyodbc


class CleansingReportingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if pyodbc is None:
            raise unittest.SkipTest("pyodbc is not installed")
        master = connect()
        if master is None:
            raise unittest.SkipTest("SQL Server LocalDB is not available")
        cls.name = "FMD_CLEANSING_TEST_" + uuid.uuid4().hex[:12]
        master.execute(f"CREATE DATABASE [{cls.name}]")
        master.close()
        cls.db = connect(cls.name)
        try:
            for schema in ("integration", "logging", "reporting"):
                cls.db.execute(f"CREATE SCHEMA [{schema}]")
            files = TABLES[:6] + [
                "integration/Tables/CleansingObservability.sql",
                "logging/Tables/CleansingExecution.sql",
                "logging/StoredProcedures/sp_AuditCleansing.sql",
                "reporting/Views/vw_CleansingExecution.sql",
                "reporting/Views/vw_CleansingEntity.sql",
                "reporting/Views/vw_CleansingRule.sql",
                "reporting/Views/vw_CleansingDate.sql",
            ]
            for path in files:
                for batch in batches(path):
                    cls.db.execute(batch)
            cls.seed()
        except Exception:
            cls.tearDownClass()
            raise

    @classmethod
    def tearDownClass(cls):
        cls.db.close()
        with closing(connect()) as master:
            master.execute(f"ALTER DATABASE [{cls.name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
            master.execute(f"DROP DATABASE [{cls.name}]")

    @classmethod
    def seed(cls):
        x = cls.db.execute
        x("INSERT INTO integration.DataSource (ConnectionId, Name, Namespace, Type) VALUES (1, 'ERP', 'erp', 'SQL')")
        x("INSERT INTO integration.LandingzoneEntity (DataSourceId, LakehouseId, SourceSchema, SourceName, FileName, FileType, FilePath) VALUES (1, 1, 'dbo', 'orders', 'orders', 'parquet', 'p')")
        x("INSERT INTO integration.BronzeLayerEntity (LandingzoneEntityId, LakehouseId, [Schema], Name, PrimaryKeys) VALUES (1, 1, 'dbo', 'orders', 'id')")
        x("INSERT INTO integration.SilverLayerEntity (BronzeLayerEntityId, LakehouseId, [Schema], Name) VALUES (1, 1, 'dbo', 'orders')")
        for layer, entity, case, status, duration in (
                ("Bronze", 1, "upper", "Applied", 10),
                ("Bronze", 1, "upper", "Applied", 20),
                ("Bronze", 1, "lower", "Error", 30),
                ("Silver", 1, "upper", "Applied", 40),
                ("Silver", 999, "upper", "Error", 50),
                ("Silver", None, "upper", "Error", 60)):
            rule = json.dumps({"function": "normalize_text", "columns": "name",
                               "parameters": {"case": case}}, sort_keys=True)
            x("EXEC logging.sp_AuditCleansing @EntityLayer=?, @EntityId=?, @RuleOrdinal=1, "
              "@ConfigurationHash=?, @RuleJson=?, @FunctionName='normalize_text', "
              "@Status=?, @DurationMs=?",
              layer, entity, hashlib.sha256(rule.encode()).hexdigest(), rule, status, duration)
        x("UPDATE logging.CleansingExecution SET LogDateTime='2024-02-29T10:00:00'")

    def test_measurement_and_snapshot_contract_columns_are_nullable_and_exact(self):
        expected = {
            "Domain", "Measurement Status", "Measurement Details", "Records Evaluated",
            "Affected Records", "Corrected Records", "Unresolved Records",
            "Failed Records Before", "Failed Records After", "Validation Rules",
            "Measurement Configuration",
        }
        row = self.rows("SELECT TOP (1) * FROM reporting.vw_CleansingExecution")[0]
        self.assertTrue(expected.issubset(row))
        self.assertEqual(row["Measurement Status"], "NotEnabled")
        self.assertTrue(all(row[column] is None for column in (
            "Records Evaluated", "Affected Records", "Corrected Records",
            "Unresolved Records", "Failed Records Before", "Failed Records After")))
        self.assertEqual(json.loads(row["Validation Rules"]), [])
        self.assertEqual(json.loads(row["Measurement Configuration"]), {})

    def rows(self, sql):
        with closing(self.db.cursor()) as cursor:
            cursor.execute(sql)
            names = [c[0] for c in cursor.description]
            return [dict(zip(names, row)) for row in cursor.fetchall()]

    def test_audit_attempts_remain_separate_and_layer_keys_cannot_collide(self):
        rows = self.rows("SELECT * FROM reporting.vw_CleansingExecution")
        self.assertEqual(len(rows), 6)
        self.assertEqual(len({r["Execution Id"] for r in rows}), 6)
        self.assertEqual({r["Entity Key"] for r in rows},
                         {"Bronze:1", "Silver:1", "Silver:999", "Silver:Unknown"})
        self.assertEqual(rows[0]["Application Date"], date(2024, 2, 29))

    def test_rule_snapshots_survive_configuration_changes_and_keep_unique_keys(self):
        rules = self.rows("SELECT * FROM reporting.vw_CleansingRule")
        self.assertEqual(len(rules), 5)
        self.assertEqual(len({r["Rule Key"] for r in rules}), 5)
        self.assertEqual(len({r["Rule Configuration"] for r in rules}), 2)
        orphans = self.rows(
            "SELECT E.[Rule Key] FROM reporting.vw_CleansingExecution E "
            "LEFT JOIN reporting.vw_CleansingRule R ON R.[Rule Key]=E.[Rule Key] "
            "WHERE R.[Rule Key] IS NULL")
        self.assertEqual(orphans, [])

    def test_entity_inventory_includes_historical_and_unknown_members_once(self):
        rows = self.rows("SELECT * FROM reporting.vw_CleansingEntity")
        self.assertEqual(len(rows), 4)
        self.assertEqual(len({r["Entity Key"] for r in rows}), len(rows))
        self.assertEqual(len({r["Entity"] for r in rows}), len(rows))
        self.assertEqual({r["Layer"] for r in rows}, {"Bronze", "Silver"})

    def test_incomplete_applied_observation_is_visible_but_not_classified_as_applied(self):
        cursor = self.db.execute(
            "INSERT logging.CleansingExecution "
            "(EntityLayer, RuleOrdinal, ConfigurationHash, RuleJson, Status, DurationMs) "
            "OUTPUT inserted.CleansingExecutionId VALUES ('Bronze',0,?,N'null','Applied',0)",
            "0" * 64)
        execution_id = cursor.fetchone()[0]
        cursor.close()
        try:
            row = self.rows(
                f"SELECT * FROM reporting.vw_CleansingExecution WHERE [Execution Id]={execution_id}")[0]
            self.assertEqual(row["Status"], "Unknown")
            self.assertEqual(row["Entity Key"], "Bronze:Unknown")
        finally:
            self.db.execute("DELETE logging.CleansingExecution WHERE CleansingExecutionId=?", execution_id)

    def test_calendar_is_contiguous_and_unique_across_leap_and_nonleap_years(self):
        r = self.rows(
            "SELECT MIN([Date]) lo, MAX([Date]) hi, COUNT(*) n, "
            "COUNT(DISTINCT [Date]) d FROM reporting.vw_CleansingDate")[0]
        self.assertEqual(r["lo"], date(2024, 1, 1))
        self.assertGreaterEqual(r["hi"], date(date.today().year, 12, 31))
        self.assertEqual(r["n"], r["d"])
        self.assertEqual(r["n"], (r["hi"] - r["lo"]).days + 1)

    def test_reference_totals_and_sql_to_model_column_contract(self):
        r = self.rows(
            "SELECT COUNT(*) n, SUM(CASE WHEN Status='Applied' THEN 1 ELSE 0 END) applied, "
            "AVG(CAST([Duration (ms)] AS FLOAT)) duration FROM reporting.vw_CleansingExecution")[0]
        self.assertEqual((r["n"], r["applied"], r["duration"]), (6, 3, 35))
        model = DB_SRC.parent / "SM_FMD_DATA_CLEANSING.SemanticModel" / "definition" / "tables"
        for path in model.glob("*.tmdl"):
            text = path.read_text(encoding="utf-8")
            view = re.search(r'Item="([^"]+)"', text)[1]
            actual = set(self.rows(f"SELECT TOP (1) * FROM reporting.[{view}]")[0])
            expected = set(re.findall(r"^\t\tsourceColumn: (.+)$", text, re.M))
            self.assertEqual(expected, actual, path.name)


if __name__ == "__main__":
    unittest.main()
