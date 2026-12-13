"""Offline contract tests for the setup notebook's Fabric reporting deployment."""

import ast
import base64
import io
import json
from pathlib import Path
import re
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.parse import urlsplit
from zipfile import ZipFile
from contextlib import redirect_stdout


ROOT = Path(__file__).resolve().parents[1]
UTILITY = ROOT / "src" / "NB_UTILITIES_SETUP_FMD.Notebook" / "notebook-content.py"
NOTEBOOK = ROOT / "setup" / "NB_SETUP_FMD.ipynb"


def helpers():
    tree = ast.parse(UTILITY.read_text(encoding="utf-8-sig"))
    nodes = [node for node in tree.body
             if isinstance(node, (ast.ClassDef, ast.FunctionDef))
             and (node.name.startswith("_dq_") or node.name in (
                 "_DataQualityFabricClient", "deploy_data_quality_reporting_items"))]
    namespace = {
        "base64": base64, "json": json, "re": re,
        "notebookutils": SimpleNamespace(credentials=SimpleNamespace(getToken=Mock(return_value="test-token"))),
        "requests": SimpleNamespace(request=Mock(), RequestException=ConnectionError),
    }
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(UTILITY), "exec"), namespace)
    return namespace


def source_archive():
    buffer = io.BytesIO()
    files = {
        "SM_FMD_DATA_QUALITY.SemanticModel/definition.pbism": '{"version":"4.0"}',
        "SM_FMD_DATA_QUALITY.SemanticModel/definition/database.tmdl": "database Model\n",
        "SM_FMD_DATA_QUALITY.SemanticModel/definition/expressions.tmdl": (
            'expression SqlServer = "FMD_SQL_SERVER_PLACEHOLDER"\n'
            'expression SqlDatabase = "FMD_SQL_DATABASE_PLACEHOLDER"\n'),
        "SM_FMD_DATA_QUALITY.SemanticModel/definition/tables/Entity.tmdl": "table Entity\n",
        "SM_FMD_DATA_QUALITY.SemanticModel/.platform": "{}",
        "SM_FMD_DATA_QUALITY.SemanticModel/.pbi/cache.abf": "not a service part",
        "RPT_FMD_DATA_QUALITY.Report/definition.pbir": json.dumps({
            "version": "4.0", "datasetReference": {
                "byPath": {"path": "../SM_FMD_DATA_QUALITY.SemanticModel"}}}),
        "RPT_FMD_DATA_QUALITY.Report/definition/report.json": "{}",
        "RPT_FMD_DATA_QUALITY.Report/definition/pages/overview/page.json": "{}",
        "RPT_FMD_DATA_QUALITY.Report/StaticResources/theme.json": "{}",
        "RPT_FMD_DATA_QUALITY.Report/.platform": "{}",
        "RPT_FMD_DATA_QUALITY.Report/.pbi/localSettings.json": "{}",
        "RPT_FMD_DATA_QUALITY.Report.Other/definition.pbir": "wrong folder",
    }
    with ZipFile(buffer, "w") as archive:
        for name, value in files.items():
            archive.writestr("src/" + name, value)
    return buffer


def response(status=200, body=None, headers=None):
    content = b"" if body is None else json.dumps(body).encode()
    return SimpleNamespace(status_code=status, content=content, text=content.decode(),
                           headers=headers or {}, json=lambda: body)


class Clock:
    def __init__(self):
        self.now = 0
        self.delays = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.delays.append(seconds)
        self.now += seconds


class Fabric:
    """Small stateful Fabric fake, including paged inventory and service readback."""

    def __init__(self):
        self.items = [{"id": "sql-id", "type": "SQLDatabase", "displayName": "SQL_ALIAS",
                       "workspaceId": "workspace-id"}]
        self.connections = [{
            "id": "connection-id", "connectivityType": "ShareableCloud",
            "connectionDetails": {"type": "SQL", "path": "sql.fabric;actual-database"}}]
        self.definitions = {}
        self.bound = False
        self.calls = []
        self.bad_report_binding = False
        self.ignore_bind = False
        self.async_paths = set()
        self.operations = {}

    def request(self, method, url, json=None, **kwargs):
        path = urlsplit(url).path.removeprefix("/v1/")
        query = urlsplit(url).query
        self.calls.append((method, path, json, kwargs))
        if path.startswith("operations/"):
            result = self.operations[path.split("/")[1]]
            if path.endswith("/result"):
                return response(body=result)
            return response(body={"status": "Succeeded"}, headers={"Retry-After": "0"})
        if path == "workspaces" and method == "GET":
            body = ({"value": [{"displayName": "CONFIG", "id": "workspace-id"}]} if query
                    else {"value": [], "continuationToken": "workspaces-page-two"})
        elif path == "workspaces/workspace-id" and method == "GET":
            body = {"displayName": "CONFIG", "id": "workspace-id"}
        elif path == "connections":
            body = ({"value": self.connections} if query else {
                "value": [], "continuationUri":
                "https://api.fabric.microsoft.com/v1/connections?continuationToken=second"})
        elif path == "workspaces/workspace-id/items":
            body = ({"value": list(self.items)} if query else
                    {"value": [], "continuationToken": "items-page-two"})
        elif path.endswith("/connections"):
            source = {"connectivityType": "Automatic",
                      "connectionDetails": {"type": "SQL", "path": "sql.fabric;actual-database"}}
            if self.bound:
                source.update(id="connection-id", connectivityType="ShareableCloud")
            body = ({"value": [source]} if query else
                    {"value": [], "continuationToken": "source-page-two"})
        elif path.endswith("/bindConnection"):
            if not self.ignore_bind:
                self.bound = True
            body = None
        elif method == "GET" and "/items/" in path:
            body = next(item for item in self.items if item["id"] == path.split("/")[-1])
        elif path.endswith("/getDefinition"):
            definition = self.definitions["report-id"]
            if self.bad_report_binding:
                definition = {"parts": [{
                    "path": "definition.pbir", "payload": base64.b64encode(json_module_dumps({
                        "datasetReference": {"byPath": {"path": "../wrong.SemanticModel"}}})).decode()}]}
            body = {"definition": definition}
        elif method == "POST":
            collection = path.split("/")[2]
            item_id = "model-id" if collection == "semanticModels" else "report-id"
            if path.endswith("/updateDefinition"):
                body = None
            else:
                body = {"id": item_id, "displayName": json["displayName"],
                        "workspaceId": "workspace-id",
                        "type": "SemanticModel" if collection == "semanticModels" else "Report"}
                self.items.append(body)
            self.definitions[item_id] = json["definition"]
        else:
            raise AssertionError(f"Unexpected request: {method} {url}")
        if path in self.async_paths:
            operation_id = str(len(self.operations))
            self.operations[operation_id] = body
            return response(202, headers={
                "Location": f"https://api.fabric.microsoft.com/v1/operations/{operation_id}",
                "Retry-After": "0"})
        return response(201 if body and method == "POST" and "id" in body else 200, body)


def json_module_dumps(value):
    return json.dumps(value).encode()


class DataQualityDeployment(unittest.TestCase):
    def setUp(self):
        self.output = redirect_stdout(io.StringIO())
        self.output.__enter__()
        self.addCleanup(self.output.__exit__, None, None, None)
        self.ns = helpers()
        self.fabric = Fabric()
        self.ns["requests"].request.side_effect = self.fabric.request
        self.tasks = []
        self.archive = source_archive()

    def deploy(self, **overrides):
        args = dict(
            workspace_name="CONFIG", workspace_id="workspace-id", sql_item_name="SQL_ALIAS",
            server="sql.fabric", database="actual-database", source_archive=self.archive,
            tasks=self.tasks)
        args.update(overrides)
        return self.ns["deploy_data_quality_reporting_items"](**args)

    def test_create_order_actual_database_parts_binding_and_scoped_paging(self):
        result = self.deploy(workspace_id=None)
        writes = [(path, body) for method, path, body, _ in self.fabric.calls if method == "POST"]
        self.assertEqual([path for path, _ in writes], [
            "workspaces/workspace-id/semanticModels",
            "workspaces/workspace-id/reports",
            "workspaces/workspace-id/reports/report-id/getDefinition"])
        self.assertEqual(result["semantic_model_id"], "model-id")
        model = {part["path"]: base64.b64decode(part["payload"]).decode()
                 for part in self.fabric.definitions["model-id"]["parts"]}
        self.assertIn('"actual-database"', model["definition/expressions.tmdl"])
        self.assertNotIn("SQL_ALIAS", model["definition/expressions.tmdl"])
        self.assertIn("definition/tables/Entity.tmdl", model)
        self.assertNotIn(".platform", model)
        self.assertFalse(any(".pbi" in path.split("/") for path in model))
        self.assertFalse(any(path == "connections" or path.endswith("/connections")
                             or path.endswith("/bindConnection")
                             for _, path, _, _ in self.fabric.calls))
        report_parts = {part["path"]: base64.b64decode(part["payload"])
                        for part in self.fabric.definitions["report-id"]["parts"]}
        self.assertEqual(json.loads(report_parts["definition.pbir"])["datasetReference"], {
            "byConnection": {"connectionString": "semanticmodelid=model-id"}})
        self.assertIn("StaticResources/theme.json", report_parts)
        self.assertIn("definition/pages/overview/page.json", report_parts)
        self.assertNotIn(".platform", report_parts)
        self.assertEqual(self.tasks[-1]["status"], "success")
        for _, path, _, options in self.fabric.calls:
            skill = "powerbi-report-cli" if "/reports" in path or "/items/report-id" in path else "semantic-model-authoring"
            self.assertEqual(options["headers"]["x-ms-fabric-skill"], skill)
            self.assertFalse(options["allow_redirects"])

    def test_rerun_updates_same_ids_and_preserves_existing_binding_and_other_items(self):
        self.deploy()
        self.fabric.items.append({"id": "unrelated", "type": "Report", "displayName": "Other report"})
        self.fabric.calls.clear()
        self.deploy()
        writes = [path for method, path, _, _ in self.fabric.calls if method == "POST"]
        self.assertEqual(writes, [
            "workspaces/workspace-id/semanticModels/model-id/updateDefinition",
            "workspaces/workspace-id/reports/report-id/updateDefinition",
            "workspaces/workspace-id/reports/report-id/getDefinition"])
        self.assertEqual(len(self.fabric.items), 4)

    def test_all_create_update_bind_and_definition_lros_finish_before_success(self):
        self.fabric.async_paths = {
            "workspaces/workspace-id/semanticModels",
            "workspaces/workspace-id/reports",
            "workspaces/workspace-id/reports/report-id/getDefinition",
            "workspaces/workspace-id/semanticModels/model-id/updateDefinition",
            "workspaces/workspace-id/reports/report-id/updateDefinition",
        }
        self.deploy()
        self.deploy()
        self.assertEqual(len(self.fabric.operations), 6)
        self.assertTrue(all(task["status"] == "success" for task in self.tasks))
        for _, path, _, options in self.fabric.calls:
            if path.startswith("operations/"):
                self.assertIn(options["headers"]["x-ms-fabric-skill"],
                              ("semantic-model-authoring", "powerbi-report-cli"))

    def test_safe_m_escaping_only_changes_transport_copy(self):
        before = self.archive.getvalue()
        definition = self.ns["_dq_definition"](
            self.archive, "SM_FMD_DATA_QUALITY.SemanticModel",
            'host"one#(lf)\r\n\t', 'database"two')
        expression = next(base64.b64decode(part["payload"]).decode()
                          for part in definition["parts"] if part["path"].endswith("expressions.tmdl"))
        self.assertIn('"host""one#(#)(lf)#(cr)#(lf)#(tab)"', expression)
        self.assertIn('"database""two"', expression)
        self.assertEqual(before, self.archive.getvalue())
        definition = self.ns["_dq_definition"](
            self.archive, "SM_FMD_DATA_QUALITY.SemanticModel",
            "FMD_SQL_DATABASE_PLACEHOLDER.fabric", "actual-database")
        expression = next(base64.b64decode(part["payload"]).decode()
                          for part in definition["parts"] if part["path"].endswith("expressions.tmdl"))
        self.assertIn('"FMD_SQL_DATABASE_PLACEHOLDER.fabric"', expression)

    def test_deployment_does_not_require_accessible_cloud_connections(self):
        original = self.fabric.connections[0]
        for connections in [
                [], [original, dict(original, id="second")],
                [dict(original, connectivityType="OnPremisesGateway")],
                [dict(original, connectionDetails={"type": "SQL", "path": "sql.fabric;SQL_ALIAS"})]]:
            with self.subTest(connections=connections):
                self.fabric.connections = connections
                self.fabric.calls.clear()
                self.deploy()
                self.assertEqual(self.tasks[-1]["status"], "success")
                self.assertFalse(any(path == "connections" or path.endswith("/connections")
                                     or path.endswith("/bindConnection")
                                     for _, path, _, _ in self.fabric.calls))

    def test_wrong_report_binding_fails_readback(self):
        self.fabric.bad_report_binding = True
        with self.assertRaisesRegex(RuntimeError, "did not retain its binding"):
            self.deploy()
        self.assertEqual(self.tasks[-1]["status"], "failed")

    def test_missing_sql_or_duplicate_model_never_creates_items(self):
        for items in ([], self.fabric.items + [
                {"id": "a", "type": "SemanticModel", "displayName": "SM_FMD_DATA_QUALITY"},
                {"id": "b", "type": "SemanticModel", "displayName": "SM_FMD_DATA_QUALITY"}]):
            with self.subTest(items=items):
                self.fabric.items = items
                self.fabric.calls.clear()
                with self.assertRaisesRegex(RuntimeError, "Expected exactly one"):
                    self.deploy()
                self.assertFalse(any(method == "POST" for method, _, _, _ in self.fabric.calls))

    def test_operation_failure_records_model_stage_and_does_not_publish_report(self):
        original = self.fabric.request

        def failed(method, url, **kwargs):
            if url.endswith("/operations/failed"):
                return response(body={"status": "Failed", "error": {"message": "Invalid model"}})
            if method == "POST" and url.endswith("/semanticModels"):
                return response(202, headers={"x-ms-operation-id": "failed", "Retry-After": "0"})
            return original(method, url, **kwargs)

        self.ns["requests"].request.side_effect = failed
        with self.assertRaisesRegex(RuntimeError, "Invalid model"):
            self.deploy()
        self.assertEqual(self.tasks[-1]["status"], "failed")
        self.assertFalse(self.fabric.definitions)

    def test_operation_timeout_is_recorded_and_never_publishes_report(self):
        clock = Clock()
        client_class = self.ns["_DataQualityFabricClient"]
        original_init = client_class.__init__
        original_request = self.fabric.request

        def initialize(client, timeout_seconds):
            original_init(client, timeout_seconds)
            client.clock = clock

        def timed_out(method, url, **kwargs):
            if url.endswith("/semanticModels"):
                return response(202, headers={"x-ms-operation-id": "slow", "Retry-After": "1000"})
            return original_request(method, url, **kwargs)

        self.ns["requests"].request.side_effect = timed_out
        with patch.object(client_class, "__init__", initialize):
            with self.assertRaises(TimeoutError):
                self.deploy(timeout_seconds=5)
        self.assertEqual(self.tasks[-1]["status"], "failed")
        self.assertEqual(self.tasks[-1]["task_duration"], 5)
        self.assertFalse(self.fabric.definitions)

    def test_setup_cells_syntax_and_single_config_deployment_after_sql(self):
        notebook = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
        sources = ["".join(cell["source"]) for cell in notebook["cells"]]
        for index, cell in enumerate(notebook["cells"]):
            if cell["cell_type"] == "code":
                source = "\n".join(line for line in sources[index].splitlines()
                                   if not line.lstrip().startswith(("%", "!")))
                with self.subTest(cell=index):
                    ast.parse(source)
        calls = [(index, source) for index, source in enumerate(sources)
                 if "data_quality_reporting = deploy_data_quality_reporting_items(" in source]
        self.assertEqual(len(calls), 1)
        index, source = calls[0]
        self.assertIn("database=database_name", source)
        self.assertIn("if deploy_data_quality_reporting:", source)
        self.assertNotIn("for environment", source)
        sql_index = next(i for i, text in enumerate(sources) if "cursor.execute(\"SELECT 1\")" in text)
        self.assertGreater(index, sql_index)


class FabricOperationHandling(unittest.TestCase):
    def setUp(self):
        self.ns = helpers()
        self.client = self.ns["_DataQualityFabricClient"](timeout_seconds=5)
        self.clock = Clock()
        self.client.clock = self.clock
        self.request = self.ns["requests"].request

    def test_running_lro_honors_each_retry_after_and_fetches_create_result(self):
        self.request.side_effect = [
            response(202, headers={"Location": "https://api.fabric.microsoft.com/v1/operations/op", "Retry-After": "1"}),
            response(body={"status": "Running"}, headers={"Retry-After": "2"}),
            response(body={"status": "Succeeded"}),
            response(body={"id": "model-id"}),
        ]
        self.assertEqual(self.client.call("POST", "workspaces/w/semanticModels",
                                         result_required=True), {"id": "model-id"})
        self.assertEqual(self.clock.delays, [1, 2])
        self.assertTrue(all(call.kwargs["headers"]["x-ms-fabric-skill"] == "semantic-model-authoring"
                            for call in self.request.call_args_list))

    def test_timeout_has_no_result_fetch_or_destructive_retry(self):
        self.request.side_effect = [
            response(202, headers={"x-ms-operation-id": "op", "Retry-After": "3"}),
            response(body={"status": "Running"}, headers={"Retry-After": "3"}),
        ]
        with self.assertRaisesRegex(TimeoutError, "Check the operation and workspace"):
            self.client.call("POST", "workspaces/w/semanticModels", result_required=True)
        self.assertEqual(self.request.call_count, 2)
        self.assertEqual(self.clock.delays, [3, 2])

    def test_regional_operation_and_result_use_public_fabric_endpoint(self):
        path = "/v1/operations/b7660317-b687-450b-89b6-584582f9ed30"
        regional = "https://wabi-west-europe-e-primary-redirect.analysis.windows.net"
        self.request.side_effect = [
            response(202, headers={"Location": regional + path, "Retry-After": "0"}),
            response(body={"status": "Succeeded"},
                     headers={"Location": regional + path + "/result"}),
            response(body={"id": "model-id"}),
        ]
        self.assertEqual(self.client.call("POST", "workspaces/w/semanticModels",
                                         result_required=True), {"id": "model-id"})
        self.assertEqual([call.args[1] for call in self.request.call_args_list][1:], [
            "https://api.fabric.microsoft.com" + path,
            "https://api.fabric.microsoft.com" + path + "/result"])

    def test_regional_url_rewrite_is_limited_to_operation_locations(self):
        regional = "https://wabi-west-europe-e-primary-redirect.analysis.windows.net"
        path = "/v1/operations/b7660317-b687-450b-89b6-584582f9ed30"
        for url in [regional + "/v1/connections", regional + path + "?token=x",
                    regional + path + "#fragment",
                    regional.replace(".net", ".net.evil.example") + path,
                    regional.replace("https:", "http:") + path]:
            with self.subTest(url=url):
                with self.assertRaisesRegex(RuntimeError, "Refusing Fabric"):
                    self.client.call("GET", url)
        self.request.assert_not_called()

    def test_failed_cancelled_unknown_and_missing_lro_state_raise(self):
        for status in ("Failed", "Cancelled", "Canceled", "Unknown", None):
            with self.subTest(status=status):
                self.request.side_effect = [
                    response(202, headers={"x-ms-operation-id": "op", "Retry-After": "0"}),
                    response(body={"status": status, "error": {"message": "service failure"}}),
                ]
                with self.assertRaisesRegex(RuntimeError, "service failure"):
                    self.client.call("POST", "workspaces/w/reports", skill="powerbi-report-cli")
        self.request.side_effect = [response(202)]
        with self.assertRaisesRegex(RuntimeError, "without an operation ID"):
            self.client.call("POST", "workspaces/w/reports")

    def test_429_retries_with_header_and_403_fails_actionably_without_retry(self):
        self.request.side_effect = [
            response(429, headers={"Retry-After": "2"}),
            response(body={"value": []}),
        ]
        self.assertEqual(self.client.list_all("connections"), [])
        self.assertEqual(self.clock.delays, [2])
        self.request.reset_mock(side_effect=True)
        self.request.return_value = response(403, {"message": "Forbidden"})
        with self.assertRaisesRegex(RuntimeError, "model ownership, connection Use"):
            self.client.call("POST", "workspaces/w/semanticModels/m/bindConnection")
        self.assertEqual(self.request.call_count, 1)

    def test_external_continuation_does_not_receive_identity(self):
        self.request.return_value = response(body={
            "value": [], "continuationUri": "https://untrusted.example/v1/connections"})
        with self.assertRaisesRegex(RuntimeError, "Refusing Fabric"):
            self.client.list_all("connections")
        self.assertEqual(self.request.call_count, 1)


if __name__ == "__main__":
    unittest.main()
