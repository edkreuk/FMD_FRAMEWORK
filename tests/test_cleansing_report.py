"""Offline report bindings, grain, accessibility and geometry contracts."""

from pathlib import Path
import unittest

from test_data_quality_report import model_objects, read_json, walk


ROOT = Path(__file__).resolve().parents[1]
MODEL = ROOT / "src" / "SM_FMD_DATA_CLEANSING.SemanticModel"
REPORT = ROOT / "src" / "RPT_FMD_DATA_CLEANSING.Report"


class CleansingReportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = REPORT / "definition" / "pages"
        cls.pages = [
            (read_json(folder / page / "page.json"),
             [read_json(v) for v in (folder / page / "visuals").glob("*/visual.json")])
            for page in read_json(folder / "pages.json")["pageOrder"]]

    def test_project_and_every_visual_binding_resolve_to_new_model(self):
        project = read_json(ROOT / "src" / "RPT_FMD_DATA_CLEANSING.pbip")
        self.assertEqual(project["artifacts"][0]["report"]["path"], REPORT.name)
        ref = read_json(REPORT / "definition.pbir")["datasetReference"]
        self.assertEqual((REPORT / ref["byPath"]["path"]).resolve(), MODEL)
        available = model_objects(MODEL)
        for page, visuals in self.pages:
            for value in walk([page, visuals]):
                for kind in ("Column", "Measure"):
                    field = value.get(kind)
                    if isinstance(field, dict) and "Property" in field:
                        table = field["Expression"]["SourceRef"]["Entity"]
                        self.assertIn(field["Property"], available[table][kind],
                                      (page["displayName"], table, field["Property"]))

    def test_three_pages_have_nonoverlapping_bound_content_and_invocation_caveats(self):
        self.assertEqual(len(self.pages), 3)
        for page, visuals in self.pages:
            self.assertEqual((page["width"], page["height"]), (1920,1080))
            self.assertGreaterEqual(sum("query" in v["visual"] for v in visuals), 5)
            self.assertTrue(any(v["visual"]["visualType"] == "pageNavigator" for v in visuals))
            for i, first in enumerate(visuals):
                a = first["position"]
                self.assertGreaterEqual(a["x"], 0)
                self.assertGreaterEqual(a["y"], 0)
                self.assertLessEqual(a["x"]+a["width"], page["width"])
                self.assertLessEqual(a["y"]+a["height"], page["height"])
                self.assertIn("altText", first["visual"]["visualContainerObjects"]["general"][0]["properties"])
                if first["visual"]["visualType"]=="slicer":
                    self.assertGreaterEqual(a["height"],104)
                for second in visuals[i+1:]:
                    b=second["position"]
                    self.assertFalse(a["x"] < b["x"]+b["width"] and a["x"]+a["width"] > b["x"]
                                     and a["y"] < b["y"]+b["height"] and a["y"]+a["height"] > b["y"],
                                     (page["displayName"],first["name"],second["name"]))
            texts = [n["value"] for n in walk(visuals) if isinstance(n.get("value"),str)]
            self.assertTrue(any("Spark" in s or "Repeated attempts" in s for s in texts))

    def test_date_layer_sync_and_audit_identity_preserve_filters_and_attempts(self):
        for _,visuals in self.pages:
            groups=[v["visual"]["syncGroup"]["groupName"] for v in visuals if "syncGroup" in v["visual"]]
            self.assertEqual(sorted(groups), ["Cleansingdates","Cleansinglayer"])
        detail = next(v for p,v in self.pages if p["displayName"]=="Entity and rule detail")
        audit = next(v for v in detail if v["visual"]["visualType"]=="tableEx")
        properties={n.get("Property") for n in walk(audit)}
        self.assertTrue({"Execution Id","Application Time","Configured Columns","Parameters",
                         "Pipeline Run","Details","Rule Ordinal"}.issubset(properties))
        for _,visuals in self.pages:
            for v in visuals:
                if v["visual"]["visualType"]=="pivotTable":
                    self.assertIn("Values",v["visual"]["query"]["queryState"])
                    self.assertTrue(all(not level["isCollapsed"]
                                        for level in v["visual"]["expansionStates"][0]["levels"]))

    def test_status_colors_are_bound_to_categories_and_filter_pane_exposes_context(self):
        filters = read_json(REPORT / "definition" / "report.json")["filterConfig"]["filters"]
        self.assertEqual({f["field"]["Column"]["Property"] for f in filters},
                         {"Function", "Status", "Pipeline Run"})
        for _, visuals in self.pages:
            for v in visuals:
                visual = v["visual"]
                if "Series" not in visual.get("query", {}).get("queryState", {}):
                    continue
                entries = visual["objects"]["dataPoint"]
                colors = {e["selector"]["data"][0]["scopeId"]["Comparison"]["Right"]["Literal"]["Value"]:
                          e["properties"]["fill"]["solid"]["color"]["expr"]["Literal"]["Value"]
                          for e in entries}
                self.assertEqual(colors, {"'Applied'":"'#107C41'", "'Error'":"'#B42318'",
                                          "'Unknown'":"'#0B2A4A'"})


if __name__ == "__main__":
    unittest.main()
