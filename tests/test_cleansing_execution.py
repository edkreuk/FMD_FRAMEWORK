"""Cleansing orchestration without requiring a Spark session."""

import ast
from contextlib import redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import unittest
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / "src" / "NB_FMD_DQ_CLEANSING.Notebook" / "notebook-content.py"


class Frame:
    def localCheckpoint(self, eager=False):
        return self


def runner():
    source = "\n".join(line for line in NOTEBOOK.read_text(encoding="utf-8").splitlines()
                       if not line.startswith("%"))
    tree = ast.parse(source)
    names = {"register_cleansing_function", "dynamic_call_cleansing_function",
             "normalize_cleansing_rules", "handle_cleansing_functions",
             "_cleansing_observability_enabled", "_parse_cleansing_validation_rules",
             "_resolve_cleansing_validation_rules", "_cleansing_key_columns",
             "_cleansing_measurement"}
    classes = {"CleansingMeasurementUnsupported",
               "CleansingMeasurementConfigurationError"}
    nodes = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in names]
    nodes = [node for node in tree.body if isinstance(node, ast.ClassDef) and node.name in classes] + nodes
    ns = {"DataFrame": Frame, "json": json, "_CLEANSING_FUNCTION_REGISTRY": {}}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(NOTEBOOK), "exec"), ns)
    return ns


class CleansingExecutionTests(unittest.TestCase):
    def setUp(self):
        self.ns = runner()
        self.frame = Frame()
        self.audit = Mock()
        self.context = dict(EntityLayer="Bronze", EntityId=1, PipelineRunGuid="run")

    def apply(self, rules, **kwargs):
        return self.ns["handle_cleansing_functions"](
            self.frame, rules, audit_fn=self.audit, **self.context, **kwargs)

    def test_order_return_contract_snapshot_and_layer_context_without_spark_actions(self):
        second = Frame()
        first_fn = Mock(return_value=second)
        next_fn = Mock(side_effect=lambda frame, columns, params: frame)
        self.ns["register_cleansing_function"]("first", first_fn)
        self.ns["register_cleansing_function"]("next", next_fn)
        rules = [{"function": "first", "columns": " a ; b ", "parameters": {"x": "é"}},
                 {"function": "next", "columns": "c"}]
        self.assertIs(self.apply(json.dumps(rules)), second)
        first_fn.assert_called_once_with(self.frame, ["a", "b"], {"x": "é"})
        next_fn.assert_called_once_with(second, ["c"], {})
        self.assertEqual(self.audit.call_count, 2)
        for i, call in enumerate(self.audit.call_args_list):
            row = call.kwargs
            self.assertEqual(row["RuleOrdinal"], i + 1)
            self.assertEqual(row["Status"], "Applied")
            self.assertEqual(row["EntityLayer"], "Bronze")
            self.assertEqual(row["EntityId"], 1)
            self.assertEqual(json.loads(row["RuleJson"]), rules[i])
            self.assertEqual(row["ConfigurationHash"],
                             hashlib.sha256(row["RuleJson"].encode()).hexdigest())
            self.assertGreaterEqual(row["DurationMs"], 0)
            self.assertNotIn("TotalRows", row)
            self.assertEqual(row["MeasurementStatus"], "NotEnabled")
            self.assertIsNone(row["RecordsEvaluated"])

    def test_empty_rules_and_legacy_no_audit_callers_preserve_dataframe(self):
        for empty in (None, "", " ", "[]", []):
            self.assertIs(self.apply(empty), self.frame)
        self.audit.assert_not_called()
        fn = Mock(return_value=self.frame)
        self.ns["register_cleansing_function"]("custom", fn)
        self.assertIs(self.ns["handle_cleansing_functions"](
            self.frame, {"function": "custom"}), self.frame)

    def test_error_is_audited_then_raised_and_later_rules_are_not_called(self):
        failure = RuntimeError("invalid input")
        self.ns["register_cleansing_function"]("bad", Mock(side_effect=failure))
        later = Mock()
        self.ns["register_cleansing_function"]("later", later)
        with self.assertRaisesRegex(ValueError, "invalid input"):
            self.apply([{"function": "bad"}, {"function": "later"}])
        self.assertEqual(self.audit.call_count, 1)
        row = self.audit.call_args.kwargs
        self.assertEqual(row["Status"], "Error")
        self.assertIn("invalid input", row["Details"])
        later.assert_not_called()

    def test_invalid_configuration_is_audited_and_never_classified_as_applied(self):
        for rules, ordinal in (("{bad", 0), ([None], 0), ([{}], 1),
                               ([{"function": "unknown"}], 1),
                               ([{"function": "x", "parameters": []}], 1),
                               ([{"function": "x", "columns": ["a"]}], 1)):
            self.audit.reset_mock()
            with self.subTest(rules=rules), self.assertRaises((ValueError, TypeError)):
                self.apply(rules)
            self.assertEqual(self.audit.call_args.kwargs["Status"], "Error")
            self.assertEqual(self.audit.call_args.kwargs["RuleOrdinal"], ordinal)

    def test_non_dataframe_return_is_not_logged_as_applied(self):
        self.ns["register_cleansing_function"]("bad", lambda *args: None)
        with self.assertRaisesRegex(TypeError, "must return a DataFrame"):
            self.apply([{"function": "bad"}])
        self.assertEqual(self.audit.call_args.kwargs["Status"], "Error")

    def test_audit_failure_is_explicit_and_does_not_replace_original_rule_failure(self):
        self.ns["register_cleansing_function"]("ok", lambda *args: self.frame)
        self.audit.side_effect = ConnectionError("SQL unavailable")
        with self.assertRaisesRegex(RuntimeError, "Cleansing audit logging failed"):
            self.apply([{"function": "ok"}])
        with redirect_stdout(io.StringIO()) as output:
            with self.assertRaisesRegex(ValueError, "not a registered") as caught:
                self.apply([{"function": "missing"}])
        self.assertIn("SQL unavailable", output.getvalue())
        self.assertIn("SQL unavailable", caught.exception.__notes__[0])

    def test_each_loader_passes_raw_configuration_and_correct_layer_entity(self):
        for suffix, entity in (("LANDING_BRONZE", "BronzeLayerEntityId"),
                               ("BRONZE_SILVER", "SilverLayerEntityId")):
            path = ROOT / "src" / f"NB_FMD_LOAD_{suffix}.Notebook" / "notebook-content.py"
            source = "\n".join(line for line in path.read_text(encoding="utf-8").splitlines()
                               if not line.startswith("%"))
            call = next(n for n in ast.walk(ast.parse(source))
                        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
                        and n.func.id == "handle_cleansing_functions")
            self.assertEqual(call.args[1].id, "rules_str")
            keywords = {kw.arg: kw.value for kw in call.keywords}
            self.assertEqual(keywords["EntityId"].id, entity)
            self.assertIn("[logging].[sp_AuditCleansing]", source)
            self.assertNotIn("json.loads(rules_str)", source)
            self.assertEqual(keywords["validation_evaluator"].id, "_validation_row_violation")

    def test_bronze_never_imports_or_executes_silver_dq(self):
        path = ROOT / "src" / "NB_FMD_LOAD_LANDING_BRONZE.Notebook" / "notebook-content.py"
        source = path.read_text(encoding="utf-8")
        self.assertNotIn("NB_FMD_DQ_SILVER", source)
        self.assertNotIn("run_data_quality_rules", source)
        self.assertNotIn("sp_AuditDataQuality", source)
        self.assertNotIn("_dq_row_violation", source)
        self.assertLess(source.index("%run NB_FMD_UTILITY_FUNCTIONS"),
                        source.index("handle_cleansing_functions("))

    def test_silver_cleansing_and_dq_have_independent_rule_loading_and_audits(self):
        path = ROOT / "src" / "NB_FMD_LOAD_BRONZE_SILVER.Notebook" / "notebook-content.py"
        source = path.read_text(encoding="utf-8")
        self.assertLess(source.index("handle_cleansing_functions("),
                        source.index("%run NB_FMD_DQ_SILVER"))
        segment = source[source.index("CleansingRules=execute_with_outputs"):
                         source.index("non_key_columns =")]
        segment = "\n".join(line for line in segment.splitlines()
                            if not line.startswith("%"))

        for enabled in (True, False):
            with self.subTest(measurement_enabled=enabled):
                associations = [{"DataQualityRuleId": 17, "Severity": "Fail"}]
                dq_rules = [{"DataQualityRuleId": 18, "Severity": "Quarantine"}]
                events = []
                loads = iter([associations, dq_rules] if enabled else [dq_rules])

                def execute(procedure, *args, **kwargs):
                    if procedure == "cleansing config":
                        return {"result_sets": [[{
                            "CleansingRules": "[]", "ObservabilityEnabled": enabled,
                            "ValidationRules": "[]", "PrimaryKeys": "id",
                        }]]}
                    if procedure == "[execution].[sp_GetSilverDataQualityRule]":
                        events.append("load definitions")
                        return {"result_sets": [next(loads)]}
                    events.append(procedure)

                def cleanse(frame, rules, **kwargs):
                    events.append("cleansing")
                    self.assertIs(kwargs["validation_rule_library"],
                                  associations if enabled else ns["cleansing_validation_rules"])
                    kwargs["audit_fn"](Status="Applied")
                    return frame

                def quality(frame, rules):
                    events.append("DQ")
                    self.assertIs(rules, dq_rules)
                    return frame, None, []

                def log_quality(results, execute_fn, procedure, *args, **kwargs):
                    execute_fn(procedure)

                ns = dict(
                    execute_with_outputs=execute, SP_GET_CLEANSING_RULE="cleansing config",
                    driver=None, connstring=None, database=None, SilverLayerEntityId=1,
                    handle_cleansing_functions=cleanse, dfDataChanged=self.frame,
                    _validation_row_violation=Mock(), SourceWorkspace="workspace",
                    PipelineRunGuid="run", NotebookExecutionId="notebook",
                    EntityLayer="Silver", run_data_quality_rules=quality,
                    log_data_quality_results=log_quality,
                )
                exec(compile(segment, str(path), "exec"), ns)
                expected = (["load definitions"] if enabled else []) + [
                    "cleansing", "[logging].[sp_AuditCleansing]",
                    "load definitions", "DQ", "[logging].[sp_AuditDataQuality]",
                ]
                self.assertEqual(events, expected)

    def test_invocation_duration_excludes_snapshot_serialization_and_logging(self):
        elapsed = [0.0]
        dumps = json.dumps

        def transform(*args):
            elapsed[0] += 0.125
            return self.frame

        def serialize(*args, **kwargs):
            elapsed[0] += 20
            return dumps(*args, **kwargs)

        self.ns["register_cleansing_function"]("timed", transform)
        with patch("time.perf_counter", side_effect=lambda: elapsed[0]), patch("json.dumps", side_effect=serialize):
            self.apply([{"function": "timed"}])
        self.assertEqual(self.audit.call_args.kwargs["DurationMs"], 125)

    def test_snapshot_failure_does_not_replace_an_immediate_rule_error(self):
        self.ns["register_cleansing_function"]("bad", lambda *args: self.frame)
        with redirect_stdout(io.StringIO()) as output:
            with self.assertRaisesRegex(TypeError, "not JSON serializable") as caught:
                self.apply([{"function": "bad", "parameters": {"x": object()}}])
        self.assertIn("audit logging failed", output.getvalue())
        self.assertIn("not JSON serializable", caught.exception.__notes__[0])
        self.audit.assert_not_called()

    def test_snapshot_preserves_configured_parameters_if_custom_function_mutates_them(self):
        def custom(frame, columns, parameters):
            parameters["case"] = "lower"
            return frame

        self.ns["register_cleansing_function"]("custom", custom)
        self.apply([{"function": "custom", "parameters": {"case": "upper"}}])
        row = self.audit.call_args.kwargs
        self.assertEqual(json.loads(row["RuleJson"])["parameters"], {"case": "upper"})
        self.assertEqual(json.loads(row["Parameters"]), {"case": "upper"})

    def test_disabled_measurement_never_invokes_spark_measurement(self):
        measurement = Mock(side_effect=AssertionError("must not run"))
        self.ns["_cleansing_measurement"] = measurement
        self.ns["register_cleansing_function"]("custom", lambda frame, columns, params: frame)
        self.apply([{"function": "custom", "columns": "value"}],
                   observability={"ObservabilityEnabled": False, "PrimaryKeys": "id"})
        measurement.assert_not_called()
        row = self.audit.call_args.kwargs
        self.assertEqual(row["MeasurementStatus"], "NotEnabled")
        self.assertEqual(json.loads(row["ValidationRules"]), [])

    def test_explicit_association_configuration_errors_are_audited_and_raised(self):
        self.ns["register_cleansing_function"]("custom", lambda frame, columns, params: frame)
        error = {"ObservabilityEnabled": True, "DomainName": "Sales",
                 "PrimaryKeys": "id", "ValidationRules": [{"ordinal": 1, "rules": "bad"}]}
        with self.assertRaisesRegex(
                self.ns["CleansingMeasurementConfigurationError"],
                "must contain a rules array"):
            self.apply([{"function": "custom", "columns": "value"}],
                       observability=error)
        row = self.audit.call_args.kwargs
        self.assertEqual(row["Status"], "Error")
        self.assertEqual(row["MeasurementStatus"], "Error")
        self.assertIn("must contain a rules array", row["MeasurementDetails"])

    def test_unsupported_measurement_keeps_all_count_fields_unknown(self):
        measurement_error = self.ns["CleansingMeasurementUnsupported"](
            "duplicate stable keys")
        self.ns["_cleansing_measurement"] = Mock(side_effect=measurement_error)
        self.ns["register_cleansing_function"]("custom", lambda frame, columns, params: frame)
        self.apply(
            [{"function": "custom", "columns": "value"}],
            observability={"ObservabilityEnabled": True, "DomainName": "Sales",
                           "PrimaryKeys": "id", "ValidationRules": []},
        )
        row = self.audit.call_args.kwargs
        self.assertEqual(row["Status"], "Applied")
        self.assertEqual(row["MeasurementStatus"], "Unsupported")
        self.assertEqual(row["MeasurementDetails"], "duplicate stable keys")
        for name in ("RecordsEvaluated", "AffectedRecords", "CorrectedRecords",
                     "UnresolvedRecords", "FailedRecordsBefore", "FailedRecordsAfter"):
            self.assertIsNone(row[name])

    def test_measurement_runtime_error_is_explicit_and_preserved(self):
        self.ns["_cleansing_measurement"] = Mock(side_effect=RuntimeError("Spark failed"))
        self.ns["register_cleansing_function"]("custom", lambda frame, columns, params: frame)
        with self.assertRaisesRegex(RuntimeError, "Spark failed"):
            self.apply(
                [{"function": "custom", "columns": "value"}],
                observability={"ObservabilityEnabled": True, "DomainName": "Sales",
                               "PrimaryKeys": "id", "ValidationRules": []},
            )
        row = self.audit.call_args.kwargs
        self.assertEqual(row["Status"], "Applied")
        self.assertEqual(row["MeasurementStatus"], "Error")
        self.assertEqual(row["MeasurementDetails"], "Spark failed")


if __name__ == "__main__":
    unittest.main()
