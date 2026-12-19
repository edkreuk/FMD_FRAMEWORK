"""Sales order demo data and real SQL registration/rerun checks."""

import ast
from contextlib import closing
import csv
from datetime import datetime
import json
from pathlib import Path
import re
import unittest
import uuid

from test_data_quality_model import TABLES, batches, connect, pyodbc


ROOT = Path(__file__).resolve().parents[1]
DEMO_SQL = (ROOT / "demodata" / "CleansingRules_demo_Sales_Orders.sql").read_text(encoding="utf-8")
SETUP = json.loads((ROOT / "setup" / "NB_SETUP_FMD.ipynb").read_text(encoding="utf-8"))
SETUP_CELLS = ["".join(c.get("source", [])) for c in SETUP["cells"] if c["cell_type"] == "code"]


def registration_queries():
    cell = next(c for c in SETUP_CELLS if 'demo_sql_deployment = {"queries_stored_procedures": []}' in c)
    namespace = {"load_demo_data": True}
    exec(cell, namespace)
    return [q for q in namespace["demo_sql_deployment"]["queries_stored_procedures"]
            if "'demo_Sales'" in q]


class SalesOrdersDemoTests(unittest.TestCase):
    def test_csv_has_wwi_header_columns_unique_keys_and_cleanseable_dirty_values(self):
        with (ROOT / "demodata" / "demo_Sales_Orders.csv").open(newline="", encoding="utf-8") as file:
            reader = csv.DictReader(file)
            rows = list(reader)
        self.assertEqual(reader.fieldnames, [
            "OrderID", "CustomerID", "SalespersonPersonID", "PickedByPersonID",
            "ContactPersonID", "BackorderOrderID", "OrderDate", "ExpectedDeliveryDate",
            "CustomerPurchaseOrderNumber", "IsUndersupplyBackordered", "Comments",
            "DeliveryInstructions", "InternalComments", "PickingCompletedWhen",
            "LastEditedBy", "LastEditedWhen"])
        self.assertEqual(len(rows), 12)
        self.assertTrue(all(None not in row and None not in row.values() for row in rows))
        self.assertEqual(len({r["OrderID"] for r in rows}), len(rows))
        self.assertTrue(any(r["Comments"] and not r["Comments"].strip() for r in rows))
        self.assertTrue(any(not r["Comments"] for r in rows))
        self.assertTrue(any(not r["IsUndersupplyBackordered"] for r in rows))
        self.assertTrue(any("  " in r["DeliveryInstructions"].strip() for r in rows))
        self.assertTrue(any(r["CustomerPurchaseOrderNumber"] != r["CustomerPurchaseOrderNumber"].upper()
                            for r in rows))
        for row in rows:
            self.assertGreater(int(row["OrderID"]), 0)
            for name in ("OrderDate", "ExpectedDeliveryDate"):
                datetime.strptime(row[name].strip(), "%Y-%m-%d")
            for name in ("PickingCompletedWhen", "LastEditedWhen"):
                if row[name].strip():
                    datetime.strptime(row[name].strip(), "%Y-%m-%d %H:%M:%S")

    def test_demo_rules_use_registered_functions_existing_columns_and_safe_formats(self):
        source = (ROOT / "src" / "NB_FMD_DQ_CLEANSING.Notebook" / "notebook-content.py").read_text(encoding="utf-8")
        functions = set(re.findall(r'register_cleansing_function\("([^"]+)"', source))
        with (ROOT / "demodata" / "demo_Sales_Orders.csv").open(newline="", encoding="utf-8") as file:
            columns = set(next(csv.reader(file)))
        for layer, count in (("Bronze", 5), ("Silver", 2)):
            rules = json.loads(re.search(
                rf"DECLARE @{layer}Rules NVARCHAR\(MAX\) = N'(.+?)';", DEMO_SQL, re.S)[1])
            self.assertEqual(len(rules), count)
            for rule in rules:
                self.assertIn(rule["function"], functions)
                self.assertTrue(set(rule["columns"].split(";")).issubset(columns))
                if rule["function"] == "parse_datetime":
                    self.assertEqual(len(rule["parameters"]["formats"]), 1)

    def test_setup_wires_registered_sales_orders_and_preserves_dates_for_cleansing(self):
        queries = registration_queries()
        self.assertEqual(len(queries), 3)
        self.assertIn("@PrimaryKeys = 'OrderID'", "\n".join(queries))
        code = next(c for c in SETUP_CELLS if "demodata/CleansingRules_demo_Sales_Orders.sql" in c)
        self.assertLess(code.index('demo_sql_deployment["queries_stored_procedures"]'),
                        code.index("demodata/CleansingRules_demo_Sales_Orders.sql"))
        loader = (ROOT / "src" / "NB_FMD_LOAD_DEMO_DATA.Notebook" / "notebook-content.py").read_text(encoding="utf-8")
        self.assertIn("('demo_Sales_Orders.csv', 'demo_Sales', 'Orders')", loader)
        tree = ast.parse(loader)
        block = next(n for n in ast.walk(tree) if isinstance(n, ast.If)
                     and ast.unparse(n.test) == "table_name == 'Orders'")
        casts = [n for n in ast.walk(block) if isinstance(n, ast.Call)
                 and isinstance(n.func, ast.Attribute) and n.func.attr == "cast"]
        self.assertTrue(casts)
        self.assertTrue(all(n.args[0].value == "int" for n in casts))


class SalesOrdersDemoSqlTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if pyodbc is None:
            raise unittest.SkipTest("pyodbc is not installed")
        master = connect()
        if master is None:
            raise unittest.SkipTest("SQL Server LocalDB is not available")
        cls.name = "FMD_SALES_DEMO_TEST_" + uuid.uuid4().hex[:12]
        master.execute(f"CREATE DATABASE [{cls.name}]")
        master.close()
        cls.db = connect(cls.name)
        try:
            cls.db.execute("CREATE SCHEMA [integration]")
            files = TABLES[:6] + [
                "integration/Tables/SilverLayerDataQualityRule.sql",
                "integration/StoredProcedures/sp_UpsertSilverDataQualityRule.sql",
                "integration/Tables/CleansingObservability.sql",
                "integration/StoredProcedures/sp_UpsertCleansingObservability.sql",
                "integration/Tables/ScheduleGroup.sql",
                "integration/Tables/ScheduleGroupEntity.sql",
                "integration/StoredProcedures/sp_UpsertScheduleGroup.sql",
                "integration/StoredProcedures/sp_UpsertScheduleGroupEntity.sql",
                "integration/StoredProcedures/sp_InitializeDefaultScheduleGroup.sql",
                "integration/StoredProcedures/sp_UpsertLandingzoneEntity.sql",
                "integration/StoredProcedures/sp_UpsertBronzeLayerEntity.sql",
                "integration/StoredProcedures/sp_UpsertSilverLayerEntity.sql",
                "integration/StoredProcedures/sp_UpsertBronzeCleansingRule.sql",
                "integration/StoredProcedures/sp_UpsertSilverCleansingRule.sql"]
            for path in files:
                for batch in batches(path):
                    cls.db.execute(batch)
            cls.workspace = str(uuid.uuid4())
            cls.db.execute("INSERT integration.Workspace (WorkspaceGuid, Name) VALUES (?,N'Demo DATA')", cls.workspace)
            for name in ("LH_DATA_LANDINGZONE", "LH_BRONZE_LAYER", "LH_SILVER_LAYER"):
                cls.db.execute("INSERT integration.Lakehouse (LakehouseGuid, WorkspaceGuid, Name) VALUES (?,?,?)",
                               str(uuid.uuid4()), cls.workspace, name)
            cls.db.execute(
                "INSERT integration.DataSource (ConnectionId, Name, Namespace, Type) "
                "VALUES (1,N'LH_DATA_LANDINGZONE',N'fmd',N'ONELAKE_TABLES_01')")
            for query in registration_queries():
                cls.execute(query)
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
    def execute(cls, sql):
        with closing(cls.db.cursor()) as cursor:
            cursor.execute(sql)
            while cursor.nextset():
                pass

    def setUp(self):
        self.db.execute("BEGIN TRANSACTION")

    def tearDown(self):
        self.db.execute("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION")

    def rules(self, layer):
        return json.loads(self.db.execute(
            f"SELECT CleansingRules FROM integration.{layer}LayerEntity WHERE {layer}LayerEntityId=1").fetchone()[0])

    def test_setup_and_rules_reruns_preserve_ids_and_isolated_schedule_membership(self):
        for _ in range(2):
            for query in registration_queries():
                self.execute(query)
            self.execute(DEMO_SQL)
        self.assertEqual([r["function"] for r in self.rules("Bronze")],
                         ["normalize_text", "normalize_text", "fill_nulls", "parse_datetime", "parse_datetime"])
        self.assertEqual([r["function"] for r in self.rules("Silver")], ["normalize_text", "fill_nulls"])
        count = self.db.execute(
            "SELECT COUNT(*) FROM integration.ScheduleGroupEntity E JOIN integration.ScheduleGroup G "
            "ON G.ScheduleGroupId=E.ScheduleGroupId WHERE G.ScheduleGroupName=N'Demo Sales Cleansing'").fetchone()[0]
        self.assertEqual(count, 1)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM integration.LandingzoneEntity").fetchone()[0], 1)

    def test_error_scenario_is_opt_in_and_default_script_restores_normal_rules(self):
        self.execute(DEMO_SQL.replace("DECLARE @IncludeErrorDemo BIT = 0;", "DECLARE @IncludeErrorDemo BIT = 1;"))
        self.assertEqual(self.rules("Silver")[-1]["function"], "demo_missing_function")
        self.execute(DEMO_SQL)
        self.assertEqual(len(self.rules("Silver")), 2)

    def test_demo_explicit_observability_associates_supported_validations(self):
        self.execute(DEMO_SQL)
        rows = self.db.execute(
            "SELECT EntityLayer, Enabled, DomainName, ValidationRules "
            "FROM integration.CleansingObservability ORDER BY EntityLayer").fetchall()
        self.assertEqual([(r[0], bool(r[1]), r[2]) for r in rows],
                         [("Bronze", True, "Sales"), ("Silver", True, "Sales")])
        bronze = json.loads(rows[0][3])
        silver = json.loads(rows[1][3])
        self.assertEqual(bronze[0]["ordinal"], 1)
        self.assertEqual(bronze[0]["rules"][0]["RuleType"], "not_null")
        self.assertIsInstance(silver[0]["rules"][0]["DataQualityRuleId"], int)

    def test_missing_silver_is_rejected_before_bronze_rules_change(self):
        self.db.execute("DELETE integration.SilverLayerEntity")
        with self.assertRaisesRegex(pyodbc.Error, "Expected one linked demo Silver"):
            self.execute(DEMO_SQL)
        value = self.db.execute("SELECT CleansingRules FROM integration.BronzeLayerEntity").fetchone()[0]
        self.assertIsNone(value)

    def add_second_workspace_entity(self):
        workspace = str(uuid.uuid4())
        self.db.execute("INSERT integration.Workspace (WorkspaceGuid, Name) VALUES (?,N'Other DATA')", workspace)
        self.db.execute(
            "INSERT integration.Lakehouse (LakehouseGuid, WorkspaceGuid, Name) VALUES (?,?,N'LH_BRONZE_LAYER')",
            str(uuid.uuid4()), workspace)
        self.db.execute(
            "INSERT integration.BronzeLayerEntity (LandingzoneEntityId, LakehouseId, [Schema], Name, PrimaryKeys) "
            "SELECT 1, LakehouseId, N'demo_Sales', N'Orders', N'OrderID' FROM integration.Lakehouse WHERE WorkspaceGuid=?",
            workspace)

    def test_ambiguous_environment_is_rejected_before_rules_change(self):
        self.add_second_workspace_entity()
        with self.assertRaisesRegex(pyodbc.Error, "Expected one demo Bronze"):
            self.execute(DEMO_SQL)
        self.assertIsNone(self.db.execute(
            "SELECT CleansingRules FROM integration.BronzeLayerEntity WHERE BronzeLayerEntityId=1").fetchone()[0])

    def test_workspace_selection_leaves_other_environment_rules_untouched(self):
        self.add_second_workspace_entity()
        self.execute(DEMO_SQL.replace("DECLARE @DataWorkspaceGuid UNIQUEIDENTIFIER = NULL;",
                                     f"DECLARE @DataWorkspaceGuid UNIQUEIDENTIFIER = '{self.workspace}';"))
        self.assertEqual(len(self.rules("Bronze")), 5)
        self.assertIsNone(self.db.execute(
            "SELECT CleansingRules FROM integration.BronzeLayerEntity WHERE BronzeLayerEntityId<>1").fetchone()[0])


if __name__ == "__main__":
    unittest.main()
