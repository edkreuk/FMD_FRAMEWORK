import ast
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call, patch


NOTEBOOK = (Path(__file__).resolve().parents[1] / "src"
            / "NB_UTILITIES_SETUP_FMD.Notebook" / "notebook-content.py")


def response(status_code=200, data=None, headers=None):
    result = Mock(status_code=status_code, headers=headers or {})
    result.json.return_value = data
    return result


class WorkspaceIconTests(unittest.TestCase):
    def setUp(self):
        names = {"invoke_fabric_api_request", "invoke_fabric_request",
                 "get_workspace_metadata", "set_workspace_icon"}
        tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8"))
        nodes = [node for node in tree.body
                 if isinstance(node, ast.FunctionDef) and node.name in names]
        self.assertEqual(len(nodes), len(names))
        self.session = Mock()
        manager = Mock()
        manager.__enter__ = Mock(return_value=self.session)
        manager.__exit__ = Mock(return_value=False)
        self.requests = SimpleNamespace(Session=Mock(return_value=manager), request=Mock())
        self.namespace = {
            "requests": self.requests, "Retry": Mock(), "HTTPAdapter": Mock(),
            "notebookutils": SimpleNamespace(credentials=SimpleNamespace(
                getToken=Mock(return_value="test-token"))),
            "FABRIC_API_BASE_URL": "https://api.fabric.microsoft.com/v1/",
            "cluster_base_url": "https://example.analysis.windows.net/",
        }
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(NOTEBOOK), "exec"),
             self.namespace)

    def test_public_api_helper_uses_relative_path_without_polling(self):
        result = response(202)
        self.requests.request.return_value = result
        actual = self.namespace["invoke_fabric_api_request"]("get", "/operations/test")
        self.assertIs(actual, result)
        self.requests.request.assert_called_once_with(
            "get", "https://api.fabric.microsoft.com/v1/operations/test",
            headers={"Authorization": "Bearer test-token", "Content-Type": "application/json"},
            json=None, timeout=240)
        self.requests.Session.assert_not_called()

    def test_running_operation_returns_result_after_success(self):
        self.session.request.return_value = response(202, headers={"x-ms-operation-id": "test"})
        result = response(data={"iconUrl": "icon.png"})
        poll = Mock(side_effect=[response(data={"status": "Running"}),
                                 response(data={"status": "Succeeded"}), result])
        self.namespace["invoke_fabric_api_request"] = poll
        with patch("time.sleep") as sleep:
            actual = self.namespace["get_workspace_metadata"]("workspace")
        self.assertEqual(actual, {"iconUrl": "icon.png"})
        sleep.assert_called_once_with(2)
        self.assertEqual(poll.call_args_list, [
            call("get", "operations/test"), call("get", "operations/test"),
            call("get", "operations/test/result")])

    def test_failed_operation_and_missing_id_raise(self):
        for headers, error in [({}, "without x-ms-operation-id"),
                               ({"x-ms-operation-id": "test"}, "did not succeed")]:
            with self.subTest(headers=headers):
                self.session.request.return_value = response(202, headers=headers)
                self.namespace["invoke_fabric_api_request"] = Mock(
                    return_value=response(data={"status": "Failed", "error": "test failure"}))
                with self.assertRaisesRegex(RuntimeError, error):
                    self.namespace["invoke_fabric_request"]("put", "https://example/", {})

    def test_http_error_is_not_swallowed(self):
        failed = response(403)
        failed.raise_for_status.side_effect = RuntimeError("Forbidden")
        self.session.request.return_value = failed
        with self.assertRaisesRegex(RuntimeError, "Forbidden"):
            self.namespace["get_workspace_metadata"]("workspace")

    def test_operation_timeout_is_bounded(self):
        self.session.request.return_value = response(202, headers={"x-ms-operation-id": "test"})
        poll = Mock()
        self.namespace["invoke_fabric_api_request"] = poll
        with patch("time.monotonic", side_effect=[0, 1200]):
            with self.assertRaisesRegex(TimeoutError, "within 20 minutes"):
                self.namespace["invoke_fabric_request"]("put", "https://example/", {})
        poll.assert_not_called()

    def test_icon_unchanged_deleted_or_replaced(self):
        request = Mock(return_value=response(data={"updated": True}))
        self.namespace["invoke_fabric_request"] = request
        self.assertIsNone(self.namespace["set_workspace_icon"]("workspace", None))
        request.assert_not_called()
        for image, expected in [("", ""), ("png-data", "data:image/png;base64,png-data")]:
            with self.subTest(image=image):
                self.assertEqual(self.namespace["set_workspace_icon"]("workspace", image),
                                 {"updated": True})
                self.assertEqual(request.call_args.args, (
                    "put", "https://example.analysis.windows.net/metadata/folders/workspace",
                    {"icon": expected}))


if __name__ == "__main__":
    unittest.main()
