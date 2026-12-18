"""Cleansing deployment contracts using a stateful, paginated Fabric fake."""

import ast
import base64
import io
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile

from test_data_quality_deployment import Clock, Fabric, response


ROOT = Path(__file__).resolve().parents[1]
UTILITY = ROOT / "src" / "NB_UTILITIES_SETUP_FMD.Notebook" / "notebook-content.py"


class CleansingDeploymentTests(unittest.TestCase):
    def setUp(self):
        names = {"_CleansingFabricClient", "deploy_data_cleansing_reporting_items"}
        nodes = [n for n in ast.parse(UTILITY.read_text(encoding="utf-8-sig")).body
                 if isinstance(n, (ast.ClassDef, ast.FunctionDef)) and n.name in names]
        self.fabric = Fabric()
        self.ns = {
            "requests": SimpleNamespace(request=Mock(side_effect=self.fabric.request)),
            "notebookutils": SimpleNamespace(credentials=SimpleNamespace(getToken=Mock(return_value="test-token"))),
        }
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(UTILITY), "exec"), self.ns)
        self.archive = io.BytesIO()
        with ZipFile(self.archive, "w") as archive:
            for name in ("SM_FMD_DATA_CLEANSING.SemanticModel", "RPT_FMD_DATA_CLEANSING.Report"):
                for path in (ROOT / "src" / name).rglob("*"):
                    if path.is_file():
                        archive.write(path, path.relative_to(ROOT).as_posix())
        self.tasks = []

    def deploy(self, **overrides):
        args = dict(workspace_name="CONFIG", workspace_id="workspace-id",
                    server="sql.fabric", database="actual-database",
                    source_archive=self.archive, tasks=self.tasks)
        args.update(overrides)
        return self.ns["deploy_data_cleansing_reporting_items"](**args)

    def test_create_and_rerun_use_actual_sources_preserve_ids_and_verify_report_binding(self):
        original = self.archive.getvalue()
        self.assertEqual(self.deploy(workspace_id=None),
                         {"semantic_model_id": "model-id", "report_id": "report-id"})
        parts = {p["path"]:base64.b64decode(p["payload"]).decode()
                 for p in self.fabric.definitions["model-id"]["parts"]}
        self.assertIn('"sql.fabric"', parts["definition/expressions.tmdl"])
        self.assertIn('"actual-database"', parts["definition/expressions.tmdl"])
        self.assertNotIn(".platform", parts)
        self.assertEqual(self.archive.getvalue(), original)
        self.fabric.calls.clear()
        self.deploy()
        writes = [p for method,p,_,_ in self.fabric.calls if method == "POST"]
        self.assertEqual(writes, [
            "workspaces/workspace-id/semanticModels/model-id/updateDefinition",
            "workspaces/workspace-id/reports/report-id/updateDefinition",
            "workspaces/workspace-id/reports/report-id/getDefinition"])
        self.assertEqual(len(self.fabric.items), 3)
        self.assertEqual(len(self.tasks), 2)

    def test_m_literals_escape_quotes_hashes_and_newlines_only_in_transport(self):
        self.deploy(server='host"one#(lf)\r\n', database='db"two')
        expr = next(base64.b64decode(p["payload"]).decode()
                    for p in self.fabric.definitions["model-id"]["parts"]
                    if p["path"] == "definition/expressions.tmdl")
        self.assertIn('"host""one#(#)(lf)#(cr)#(lf)"', expr)
        self.assertIn('"db""two"', expr)

    def test_duplicate_items_permission_errors_and_wrong_bindings_fail_explicitly(self):
        self.deploy()
        self.fabric.items.append({"id":"duplicate", "type":"SemanticModel",
                                  "displayName":"SM_FMD_DATA_CLEANSING"})
        with self.assertRaisesRegex(RuntimeError, "Duplicate"):
            self.deploy()
        self.fabric.items.pop()
        self.fabric.bad_report_binding = True
        with self.assertRaisesRegex(RuntimeError, "not bound"):
            self.deploy()
        self.ns["requests"].request.side_effect = None
        self.ns["requests"].request.return_value = response(403, {"error":"Forbidden"})
        with self.assertRaisesRegex(RuntimeError, "403"):
            self.deploy()

    def test_async_operations_preserve_telemetry_and_finish_before_success(self):
        self.fabric.async_paths = {
            "workspaces/workspace-id/semanticModels",
            "workspaces/workspace-id/reports",
            "workspaces/workspace-id/reports/report-id/getDefinition"}
        clock = Clock()
        with patch("time.monotonic", clock.monotonic), patch("time.sleep", clock.sleep):
            self.deploy()
        self.assertEqual(len(self.fabric.operations), 3)
        self.assertEqual(self.tasks[-1]["status"], "success")
        for _, _, _, options in self.fabric.calls:
            self.assertIn(options["headers"]["x-ms-fabric-skill"],
                          ("semantic-model-authoring", "powerbi-report-cli"))
            self.assertFalse(options["allow_redirects"])

    def test_untrusted_continuations_and_missing_artifacts_cannot_trigger_writes(self):
        client = self.ns["_CleansingFabricClient"]()
        with self.assertRaisesRegex(RuntimeError, "Untrusted"):
            client.request("GET", "https://attacker.example/v1/items")
        self.assertEqual(self.fabric.calls, [])
        empty = io.BytesIO()
        with ZipFile(empty, "w"):
            pass
        with self.assertRaisesRegex(RuntimeError, "Missing"):
            self.deploy(source_archive=empty)
        self.assertFalse(any(method == "POST" for method, *_ in self.fabric.calls))

    def test_failed_or_stalled_operations_never_report_success(self):
        for state, exception in (("Failed", RuntimeError), ("Running", TimeoutError)):
            with self.subTest(state=state):
                client = self.ns["_CleansingFabricClient"](timeout_seconds=2)
                self.ns["requests"].request.side_effect = [
                    response(202, headers={"Location":"https://api.fabric.microsoft.com/v1/operations/1",
                                           "Retry-After":"0"}),
                    response(body={"status":state}, headers={"Retry-After":"30"})]
                clock = Clock()
                with patch("time.monotonic", clock.monotonic), patch("time.sleep", clock.sleep):
                    with self.assertRaises(exception):
                        client.request("POST", "workspaces/workspace-id/reports", skill="powerbi-report-cli")
                self.assertEqual(self.tasks, [])

    def test_repeated_continuation_is_rejected(self):
        self.ns["requests"].request.side_effect = None
        self.ns["requests"].request.return_value = response(body={
            "value":[], "continuationUri":"https://api.fabric.microsoft.com/v1/workspaces"})
        with self.assertRaisesRegex(RuntimeError, "repeated continuation"):
            self.ns["_CleansingFabricClient"]().items("workspaces")

    def test_setup_toggle_runs_after_database_deployment_once(self):
        notebook = json.loads((ROOT / "setup" / "NB_SETUP_FMD.ipynb").read_text(encoding="utf-8"))
        cells = ["".join(c.get("source", [])) for c in notebook["cells"]]
        calls = [s for s in cells if "data_cleansing_reporting = deploy_data_cleansing_reporting_items(" in s]
        self.assertEqual(len(calls), 1)
        self.assertIn("if deploy_data_cleansing_reporting:", calls[0])
        self.assertLess(calls[0].index("server, database_name=deploy_item("),
                        calls[0].index("deploy_data_cleansing_reporting_items("))

    def test_manifest_items_match_artifact_logical_ids_and_are_not_deployed_twice(self):
        manifest = json.loads((ROOT / "config" / "item_deployment.json").read_text(encoding="utf-8"))
        for folder in ("SM_FMD_DATA_CLEANSING.SemanticModel", "RPT_FMD_DATA_CLEANSING.Report"):
            metadata = json.loads((ROOT / "src" / folder / ".platform").read_text(encoding="utf-8"))
            items = [item for item in manifest if item["name"] == folder]
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0]["id"], metadata["config"]["logicalId"])
            self.assertEqual(items[0]["type"], metadata["metadata"]["type"])

        notebook = json.loads((ROOT / "setup" / "NB_SETUP_FMD.ipynb").read_text(encoding="utf-8"))
        cells = ["".join(c.get("source", [])) for c in notebook["cells"]]
        sql_cell = next(c for c in cells if "data_cleansing_reporting = deploy_data_cleansing_reporting_items(" in c)
        item_cells = [next(c for c in cells if f"if it['type'] in ('{kind}')" in c)
                      for kind in ("SemanticModel", "Report")]
        for enabled in (True, False):
            with self.subTest(reporting_enabled=enabled):
                generic = Mock(return_value=("sql.fabric", "actual-database"))
                cleansing = Mock()
                namespace = dict(
                    item_deployment=manifest, data_deployment=[{"type": "SQLDatabase"}],
                    configuration={"workspace": {"name": "CONFIG"}, "DatabaseName": "SQL_ALIAS"},
                    environment={"environment_name": "config"}, mapping_table=[], tasks=[],
                    lakehouse_schema_enabled=True, deploy_data_cleansing_reporting=enabled,
                    variable_parameters={"fmd_config_workspace_guid": "workspace-id"},
                    deploy_item=generic, deploy_data_cleansing_reporting_items=cleansing)
                exec(sql_cell, namespace)
                for cell in item_cells:
                    exec(cell, namespace)
                self.assertEqual(cleansing.call_count, int(enabled))
                self.assertEqual(
                    [call.kwargs["name"] if "name" in call.kwargs else call.args[1]
                     for call in generic.call_args_list],
                    ["SQL_ALIAS.SQLDatabase", "SM_FMD_DATA_QUALITY.SemanticModel",
                     "RPT_FMD_DATA_QUALITY.Report"])
                if enabled:
                    self.assertEqual(cleansing.call_args.kwargs["server"], "sql.fabric")
                    self.assertEqual(cleansing.call_args.kwargs["database"], "actual-database")


if __name__ == "__main__":
    unittest.main()
