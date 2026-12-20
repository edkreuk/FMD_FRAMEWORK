import csv
import json
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
CSV_PATH = ROOT / "demodata" / "demo_Purchasing_PurchaseOrders.csv"
RULES_PATH = ROOT / "demodata" / "SilverDataQualityRules_demo_PurchaseOrders.sql"
SETUP_PATH = ROOT / "setup" / "NB_SETUP_FMD.ipynb"
LOADER_PATH = ROOT / "src" / "NB_FMD_LOAD_DEMO_DATA.Notebook" / "notebook-content.py"
UTILITIES_PATH = ROOT / "src" / "NB_UTILITIES_SETUP_FMD.Notebook" / "notebook-content.py"


class PurchaseOrderDemoTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with CSV_PATH.open(newline="", encoding="utf-8-sig") as file:
            reader = csv.DictReader(file)
            cls.columns = reader.fieldnames
            cls.rows = list(reader)
        cls.rules = RULES_PATH.read_text(encoding="utf-8")
        cls.setup = json.loads(SETUP_PATH.read_text(encoding="utf-8"))
        cls.setup_code = "\n".join(
            "".join(cell.get("source", []))
            for cell in cls.setup["cells"]
            if cell["cell_type"] == "code"
        )
        cls.loader = LOADER_PATH.read_text(encoding="utf-8")
        cls.utilities = UTILITIES_PATH.read_text(encoding="utf-8")

    def test_csv_matches_wide_world_importers_purchase_order_columns(self):
        self.assertEqual(self.columns, [
            "PurchaseOrderID", "SupplierID", "OrderDate", "DeliveryMethodID",
            "ContactPersonID", "ExpectedDeliveryDate", "SupplierReference",
            "IsOrderFinalized", "Comments", "InternalComments", "LastEditedBy",
            "LastEditedWhen",
        ])
        self.assertEqual(len(self.rows), 12)

    def test_demo_rows_exercise_each_documented_rule_failure(self):
        self.assertTrue(any(not row["SupplierID"] for row in self.rows))
        self.assertTrue(any(int(row["SupplierID"] or 0) < 0 for row in self.rows))
        self.assertTrue(any(int(row["DeliveryMethodID"]) < 1 for row in self.rows))
        self.assertTrue(any(len(row["SupplierReference"]) > 20 for row in self.rows))
        self.assertTrue(any(
            row["ExpectedDeliveryDate"] and row["ExpectedDeliveryDate"] < row["OrderDate"]
            for row in self.rows
        ))
        self.assertTrue(any(row["LastEditedBy"] not in {"1", "2", "3"} for row in self.rows))

    def test_both_demo_order_files_have_unique_primary_keys(self):
        for file_name, primary_key in (
                ("demo_Purchasing_PurchaseOrders.csv", "PurchaseOrderID"),
                ("demo_Sales_Orders.csv", "OrderID")):
            with self.subTest(file_name=file_name):
                with (ROOT / "demodata" / file_name).open(newline="", encoding="utf-8-sig") as file:
                    keys = [int(row[primary_key]) for row in csv.DictReader(file)]
                self.assertTrue(keys)
                self.assertEqual(len(keys), len(set(keys)),
                                 "Bronze rejects duplicate primary keys before demo rules can execute")

    def test_rules_target_registered_entity_and_cover_demo_issues(self):
        self.assertIn("@Schema NVARCHAR(100) = 'demo_Purchasing'", self.rules)
        self.assertIn("@Name   NVARCHAR(200) = 'PurchaseOrders'", self.rules)
        for rule_type in ("custom_expression", "unique", "range", "length",
                          "accepted_values", "row_count"):
            with self.subTest(rule_type=rule_type):
                self.assertIn(f"@RuleType = '{rule_type}'", self.rules)
        self.assertIn("PurchaseOrderID IS NOT NULL", self.rules)
        self.assertIn("ExpectedDeliveryDate >= OrderDate", self.rules)

    def test_setup_registers_entity_and_loader_writes_typed_lakehouse_table(self):
        self.assertIn("SourceSchema = 'demo_Purchasing' and SourceName = 'PurchaseOrders'",
                      self.setup_code)
        self.assertIn("@PrimaryKeys = 'PurchaseOrderID'", self.setup_code)
        self.assertIn("demodata/SilverDataQualityRules_demo_PurchaseOrders.sql", self.setup_code)
        self.assertLess(self.setup_code.index("demo_sql_deployment[\"queries_stored_procedures\"]):"),
                        self.setup_code.index("SilverDataQualityRules_demo_PurchaseOrders.sql"))
        self.assertNotIn("def create_demo_data_table", self.setup_code)
        self.assertIn("%run NB_UTILITIES_SETUP_FMD", self.setup_code)
        self.assertIn("create_demo_data_table(", self.setup_code)
        self.assertIn("def create_demo_data_table", self.utilities)
        self.assertIn("jobs/execute/instances?beta=false", self.utilities)
        self.assertIn("'executionData': {'compute': 'Spark'}", self.utilities)
        self.assertIn("('demo_Purchasing_PurchaseOrders.csv', 'demo_Purchasing', 'PurchaseOrders')",
                      self.loader)
        for cast_type in ("'int'", "'date'", "'timestamp'"):
            with self.subTest(cast_type=cast_type):
                self.assertIn(f".cast({cast_type})", self.loader)


if __name__ == "__main__":
    unittest.main()
