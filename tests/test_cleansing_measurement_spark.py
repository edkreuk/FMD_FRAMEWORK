"""Live-local Spark coverage for exact cleansing measurements."""

import ast
import os
from pathlib import Path
import sys
import unittest

try:
    from jdk4py import JAVA_HOME
except ImportError:
    JAVA_HOME = None

if JAVA_HOME is not None:
    os.environ.setdefault("JAVA_HOME", str(JAVA_HOME))
os.environ.setdefault("PYSPARK_PYTHON", os.sys.executable)

try:
    from pyspark.sql import DataFrame, SparkSession, Window
    from pyspark.sql import functions as F
except ImportError:
    raise unittest.SkipTest("PySpark is not installed; live-local Spark tests are optional")

from functools import reduce
import json


ROOT = Path(__file__).resolve().parents[1]
CLEANSING = ROOT / "src" / "NB_FMD_DQ_CLEANSING.Notebook" / "notebook-content.py"
UTILITY = ROOT / "src" / "NB_FMD_UTILITY_FUNCTIONS.Notebook" / "notebook-content.py"


def load_functions(path, names, namespace):
    source = "\n".join(line for line in path.read_text(encoding="utf-8").splitlines()
                       if not line.startswith("%"))
    tree = ast.parse(source)
    selected = [
        node for node in tree.body
        if (isinstance(node, ast.FunctionDef) and node.name in names)
        or (isinstance(node, ast.ClassDef) and node.name in names)
    ]
    exec(compile(ast.Module(body=selected, type_ignores=[]), str(path), "exec"), namespace)


class CleansingMeasurementSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if sys.version_info >= (3, 13) or JAVA_HOME is None:
            raise unittest.SkipTest(
                "Live Spark requires a supported Python/JDK pair; logic still covered "
                "by SQL and orchestration tests."
            )
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("fmd-cleansing-measurement-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.ns = {
            "DataFrame": DataFrame, "F": F, "Window": Window,
            "reduce": reduce, "json": json,
        }
        load_functions(
            UTILITY,
            {"_validation_parameters", "_validation_columns",
             "_validation_any", "_validation_row_violation"},
            cls.ns,
        )
        load_functions(
            CLEANSING,
            {"CleansingMeasurementUnsupported", "CleansingMeasurementConfigurationError",
             "_cleansing_observability_enabled", "_parse_cleansing_validation_rules",
             "_resolve_cleansing_validation_rules", "_cleansing_measurement",
             "_cleansing_key_columns", "register_cleansing_function",
             "dynamic_call_cleansing_function", "normalize_cleansing_rules",
             "handle_cleansing_functions"},
            cls.ns,
        )
        cls.ns["_CLEANSING_FUNCTION_REGISTRY"] = {}

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_exact_union_outcomes_include_null_transitions_and_composite_keys(self):
        before = self.spark.createDataFrame([
            (1, "a", "lower"),
            (2, "b", "UPPER"),
            (3, "c", None),
            (4, "d", "123"),
            (5, "e", " mixed "),
        ], ["key1", "key2", "value"])
        after = self.spark.createDataFrame([
            (1, "a", "LOWER"),
            (2, "b", "UPPER"),
            (3, "c", "FILLED"),
            (4, "d", "123"),
            (5, "e", "MIXED"),
        ], ["key1", "key2", "value"])
        rules = [
            {"RuleName": "value present", "RuleType": "not_null",
             "Columns": "value", "Parameters": None},
            {"RuleName": "value letters", "RuleType": "regex",
             "Columns": "value", "Parameters": {"pattern": "^[A-Z]+$"}},
        ]
        result = self.ns["_cleansing_measurement"](
            before, after, ["value"], ["key1", "key2"], rules,
            self.ns["_validation_row_violation"])
        self.assertEqual(result, {
            "MeasurementStatus": "Measured",
            "MeasurementDetails":
                "Exact before/after comparison on the same non-null unique-key population.",
            "RecordsEvaluated": 5,
            "AffectedRecords": 3,
            "CorrectedRecords": 3,
            "UnresolvedRecords": 1,
            "FailedRecordsBefore": 4,
            "FailedRecordsAfter": 1,
        })

    def test_no_associations_measure_only_affected_records(self):
        before = self.spark.createDataFrame([(1, "a"), (2, "B")], ["id", "value"])
        after = self.spark.createDataFrame([(1, "A"), (2, "B")], ["id", "value"])
        result = self.ns["_cleansing_measurement"](
            before, after, ["value"], ["id"], [], self.ns["_validation_row_violation"])
        self.assertEqual(result["AffectedRecords"], 1)
        for name in ("CorrectedRecords", "UnresolvedRecords",
                     "FailedRecordsBefore", "FailedRecordsAfter"):
            self.assertIsNone(result[name])

    def test_key_type_changes_are_unsupported_and_value_type_changes_are_affected(self):
        before = self.spark.createDataFrame([(1, "1")], ["id", "value"])
        key_type_changed = self.spark.createDataFrame([("1", "1")], ["id", "value"])
        with self.assertRaisesRegex(
                self.ns["CleansingMeasurementUnsupported"], "key types"):
            self.ns["_cleansing_measurement"](
                before, key_type_changed, ["value"], ["id"], [],
                self.ns["_validation_row_violation"])

        value_type_changed = self.spark.createDataFrame([(1, 1)], ["id", "value"])
        result = self.ns["_cleansing_measurement"](
            before, value_type_changed, ["value"], ["id"], [],
            self.ns["_validation_row_violation"])
        self.assertEqual(result["AffectedRecords"], 1)

    def test_handler_freezes_baseline_before_eager_custom_side_effect(self):
        source = "cleansing_measurement_source"
        self.spark.createDataFrame([(1, " lower ")], ["id", "value"]).createOrReplaceTempView(source)
        frame = self.spark.sql(f"SELECT * FROM {source}")

        def mutate_source_and_transform(df, columns, parameters):
            self.assertEqual(df.count(), 1)
            self.spark.catalog.dropTempView(source)
            return df.withColumn("value", F.upper(F.trim(F.col("value"))))

        self.ns["register_cleansing_function"](
            "eager_mutation", mutate_source_and_transform, overwrite=True)
        audit = []
        result = self.ns["handle_cleansing_functions"](
            frame,
            [{"function": "eager_mutation", "columns": "value"}],
            audit_fn=lambda **row: audit.append(row),
            observability={
                "ObservabilityEnabled": True,
                "DomainName": "Sales",
                "PrimaryKeys": "id",
                "ValidationRules": [],
            },
            validation_rule_library=[],
            validation_evaluator=self.ns["_validation_row_violation"],
        )
        self.assertEqual(result.collect()[0]["value"], "LOWER")
        self.assertEqual(audit[0]["MeasurementStatus"], "Measured")
        self.assertEqual(audit[0]["AffectedRecords"], 1)

    def test_same_dataframe_is_not_unpersisted_twice(self):
        frame = self.spark.createDataFrame([(1, "same")], ["id", "value"])
        result = self.ns["_cleansing_measurement"](
            frame, frame, ["value"], ["id"], [], self.ns["_validation_row_violation"])
        self.assertEqual(result["AffectedRecords"], 0)
        self.assertEqual(frame.select("value").collect()[0]["value"], "same")

    def test_unsupported_populations_never_materialize_counts(self):
        before = self.spark.createDataFrame(
            [(1, "a"), (2, "b")], ["id", "value"])
        cases = {
            "missing": (before, self.spark.createDataFrame(
                [(1, "a"), (2, "b")], ["other", "value"]), ["id"]),
            "duplicate": (self.spark.createDataFrame(
                [(1, "a"), (1, "b")], ["id", "value"]), self.spark.createDataFrame(
                    [(1, "A"), (1, "B")], ["id", "value"]), ["id"]),
            "cardinality": (before, self.spark.createDataFrame(
                [(1, "A")], ["id", "value"]), ["id"]),
            "key mutation": (before, self.spark.createDataFrame(
                [(1, "A"), (3, "B")], ["id", "value"]), ["id"]),
            "null key": (self.spark.createDataFrame(
                [(1, "a"), (None, "b")], ["id", "value"]), self.spark.createDataFrame(
                    [(1, "A"), (None, "B")], ["id", "value"]), ["id"]),
        }
        for name, (left, right, keys) in cases.items():
            with self.subTest(name=name), self.assertRaises(
                    self.ns["CleansingMeasurementUnsupported"]):
                self.ns["_cleansing_measurement"](
                    left, right, ["value"], keys, [], self.ns["_validation_row_violation"])

    def test_shared_predicate_keeps_cleansing_observation_separate_from_silver_dq(self):
        before = self.spark.createDataFrame([(1, None), (2, "BAD")], ["id", "value"])
        after = self.spark.createDataFrame([(1, "GOOD"), (2, "BAD")], ["id", "value"])
        rule = {"DataQualityRuleId": 17, "RuleName": "allowed value",
                "RuleType": "accepted_values", "Columns": "value",
                "Parameters": {"values": ["GOOD"]}, "Severity": "Quarantine"}
        measurement = self.ns["_cleansing_measurement"](
            before, after, ["value"], ["id"], [rule],
            self.ns["_validation_row_violation"])
        self.assertEqual(measurement["CorrectedRecords"], 1)
        self.assertEqual(measurement["UnresolvedRecords"], 1)
        self.assertEqual(after.count(), 2)

        dq = ROOT / "src" / "NB_FMD_DQ_SILVER.Notebook" / "notebook-content.py"
        namespace = dict(self.ns)
        load_functions(dq, {"_dq_result", "run_data_quality_rules"}, namespace)
        clean, quarantine, results = namespace["run_data_quality_rules"](after, [rule])
        self.assertEqual(clean.collect()[0]["id"], 1)
        self.assertEqual(quarantine.collect()[0]["id"], 2)
        self.assertEqual(results[0]["status"], "Quarantined")


if __name__ == "__main__":
    unittest.main()
