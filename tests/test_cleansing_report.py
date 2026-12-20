"""Offline report bindings, grain, accessibility and geometry contracts."""

from pathlib import Path
import unittest

from test_data_quality_report import model_objects, read_json, walk


ROOT = Path(__file__).resolve().parents[1]
MODEL = ROOT / "src" / "SM_FMD_DATA_CLEANSING.SemanticModel"
REPORT = ROOT / "src" / "RPT_FMD_DATA_CLEANSING.Report"
DQ_REPORT = ROOT / "src" / "RPT_FMD_DATA_QUALITY.Report"


class CleansingReportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = REPORT / "definition" / "pages"
        cls.pages = [
            (read_json(folder / page / "page.json"),
             [read_json(v) for v in (folder / page / "visuals").glob("*/visual.json")])
            for page in read_json(folder / "pages.json")["pageOrder"]]

    def test_theme_backgrounds_and_branding_resources_match_data_quality(self):
        report = read_json(REPORT / "definition" / "report.json")
        dq_report = read_json(DQ_REPORT / "definition" / "report.json")

        def theme(folder, definition):
            name = definition["themeCollection"]["customTheme"]["name"]
            result = read_json(folder / "StaticResources" / "RegisteredResources" / name)
            result.pop("name")
            return result

        self.assertEqual(theme(REPORT, report), theme(DQ_REPORT, dq_report))
        dq_pages = DQ_REPORT / "definition" / "pages"
        dq_page = read_json(dq_pages / read_json(dq_pages / "pages.json")["pageOrder"][0]
                            / "page.json")
        resources = {(p["name"], i["name"]): i for p in report["resourcePackages"]
                     for i in p["items"]}
        for page, visuals in self.pages:
            with self.subTest(page=page["displayName"]):
                for key in ("background", "outspace"):
                    self.assertEqual(page["objects"].get(key), dq_page["objects"][key])
                for value in walk([page, visuals]):
                    if "ResourcePackageItem" not in value:
                        continue
                    reference = value["ResourcePackageItem"]
                    item = resources[reference["PackageName"], reference["ItemName"]]
                    relative = Path("StaticResources") / reference["PackageName"] / item["path"]
                    self.assertEqual(item["type"], "Image")
                    self.assertEqual((REPORT / relative).read_bytes(),
                                     (DQ_REPORT / relative).read_bytes())

    def test_headers_logos_and_navigation_match_data_quality(self):
        dq_pages = DQ_REPORT / "definition" / "pages"
        dq_page = read_json(dq_pages / "pages.json")["pageOrder"][0]
        dq_visuals = [read_json(v) for v in (dq_pages / dq_page / "visuals").glob("*/visual.json")]

        def find(visuals, kind):
            return next(v for v in visuals if v["visual"]["visualType"] == kind)

        dq_header = next(v for v in dq_visuals if v["visual"]["visualType"] == "textbox"
                         and v["position"]["y"] == 32)
        dq_logo = find(dq_visuals, "image")
        dq_nav = find(dq_visuals, "pageNavigator")["visual"]
        for page, visuals in self.pages:
            with self.subTest(page=page["displayName"]):
                logos = [v for v in visuals if v["visual"]["visualType"] == "image"]
                self.assertEqual(len(logos), 1)
                self.assertEqual(logos[0]["position"], dq_logo["position"])
                header = next(v for v in visuals if v["visual"]["visualType"] == "textbox"
                              and v["position"]["y"] == 32)
                self.assertEqual(header["position"]["x"], dq_header["position"]["x"])
                self.assertEqual(header["visual"]["visualContainerObjects"]["background"],
                                 dq_header["visual"]["visualContainerObjects"]["background"])
                styles = [node["textStyle"] for node in walk(header["visual"]["objects"])
                          if "textStyle" in node]
                dq_style = next(n["textStyle"] for n in walk(dq_header) if "textStyle" in n)
                self.assertEqual(styles[0], dict(dq_style, color="#FFFFFF"))
                self.assertEqual(styles[1], dict(dq_style, fontSize="14pt", color="#FFFFFF"))
                nav = find(visuals, "pageNavigator")["visual"]
                for key in ("text", "fill", "outline"):
                    self.assertEqual(nav["objects"].get(key), dq_nav["objects"][key])

    def test_page_text_and_footers_are_white_and_left_aligned(self):
        for page, visuals in self.pages:
            textboxes = [v for v in visuals if v["visual"]["visualType"] == "textbox"]
            self.assertEqual(len(textboxes), 3)
            for container in textboxes:
                with self.subTest(page=page["displayName"], visual=container["name"]):
                    paragraphs = container["visual"]["objects"]["general"][0]["properties"]["paragraphs"]
                    for paragraph in paragraphs:
                        self.assertEqual(paragraph["horizontalTextAlignment"], "left")
                        for run in paragraph["textRuns"]:
                            self.assertEqual(run["textStyle"]["color"], "#FFFFFF")

    def test_kpi_panels_keep_measure_labels_and_matching_color_accents(self):
        for page, visuals in self.pages:
            for container in visuals:
                visual = container["visual"]
                if visual["visualType"] != "cardVisual":
                    continue
                with self.subTest(page=page["displayName"], visual=container["name"]):
                    objects = visual["objects"]
                    projections = visual["query"]["queryState"]["Data"]["projections"]
                    labels = objects["label"][0]["properties"]
                    self.assertEqual(labels["show"]["expr"]["Literal"]["Value"], "true")
                    self.assertNotIn("text", labels)
                    self.assertGreaterEqual(len(projections), 2)
                    self.assertEqual(objects["accentBar"][0]["properties"]["color"],
                                     objects["value"][0]["properties"]["fontColor"])
                    for key in ("label", "accentBar", "fillCustom", "outline"):
                        self.assertEqual(objects[key][0]["selector"], {"id": "default"})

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

    def test_pages_have_nonoverlapping_bound_content_and_invocation_caveats(self):
        self.assertEqual(len(self.pages), 4)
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
        detail = next(v for p,v in self.pages if p["displayName"]=="Cleansing Execution Details")
        audit = next(v for v in detail if v["visual"]["visualType"]=="tableEx")
        properties={n.get("Property") for n in walk(audit)}
        self.assertTrue({"Execution Id","Application Time","Configured Columns","Parameters",
                         "Pipeline Run","Notebook Run","Details","Rule Ordinal"}.issubset(properties))
        for _,visuals in self.pages:
            for v in visuals:
                if v["visual"]["visualType"]=="pivotTable":
                    self.assertIn("Values",v["visual"]["query"]["queryState"])
                    self.assertTrue(all(not level["isCollapsed"]
                                        for level in v["visual"]["expansionStates"][0]["levels"]))

    def test_status_colors_are_bound_to_categories_and_filter_pane_exposes_context(self):
        filters = read_json(REPORT / "definition" / "report.json")["filterConfig"]["filters"]
        self.assertEqual({f["field"]["Column"]["Property"] for f in filters},
                         {"Function", "Status", "Pipeline Run", "Domain", "Measurement Status"})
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

    def test_outcomes_are_bound_to_record_measurements_and_explicit_domain(self):
        page, visuals = next((p, v) for p, v in self.pages
                             if p["displayName"] == "Data Quality and Stewardship")
        properties = {n.get("Property") for n in walk(visuals)}
        self.assertTrue({"Domain", "Measurement Status", "Affected Records",
                         "Corrected Records", "Unresolved Records", "Measurement Coverage (%)",
                         "Quality Before (%)", "Quality After (%)", "Paired Records Evaluated",
                         "Quality Improvement (pp)", "Measured Applications",
                         "Unmeasured Applications"}.issubset(properties))
        quality = next(v for v in visuals if v["visual"]["visualType"] == "lineChart")
        self.assertNotIn("Series", quality["visual"]["query"]["queryState"])
        self.assertEqual({e["selector"]["metadata"] for e in quality["visual"]["objects"]["dataPoint"]},
                         {"Cleansing Executions.Quality Before (%)",
                          "Cleansing Executions.Quality After (%)"})
        coverage = next(v for v in visuals if v["visual"]["visualType"] == "barChart")
        categories = {e["selector"]["data"][0]["scopeId"]["Comparison"]["Right"]["Literal"]["Value"]
                      for e in coverage["visual"]["objects"]["dataPoint"]}
        self.assertEqual(categories, {"'Measured'", "'NotEnabled'", "'Unsupported'", "'Error'"})
        texts = [n["value"] for n in walk(visuals) if isinstance(n.get("value"), str)]
        self.assertTrue(any("Blank means unmeasured" in text for text in texts))
        detail = next(v for p, v in self.pages if p["displayName"] == "Cleansing Execution Details")
        audit = next(v for v in detail if v["visual"]["visualType"] == "tableEx")
        self.assertTrue({"Execution Id", "Domain", "Measurement Status", "Measurement Details",
                         "Validation Rules", "Measurement Configuration", "Affected Records",
                         "Unresolved Records"}.issubset({n.get("Property") for n in walk(audit)}))

    def test_requested_page_order_uses_available_metrics_without_inventing_issues(self):
        self.assertEqual([p["displayName"] for p, _ in self.pages], [
            "Cleansing Overview", "Cleansing Rule Analysis",
            "Data Quality and Stewardship", "Cleansing Execution Details"])
        overview = self.pages[0][1]
        properties = {n.get("Property") for n in walk(overview)}
        self.assertTrue({"Records Evaluated", "Affected Records", "Cleansing Rate (%)",
                         "Failed Cleansing Runs", "Quality Before (%)", "Quality After (%)",
                         "Domain", "Entity", "Function"}.issubset(properties))
        ranked = next(v for v in overview if v["visual"]["visualType"] == "pivotTable")
        sort = ranked["visual"]["query"]["sortDefinition"]["sort"][0]
        self.assertEqual(sort["direction"], "Descending")
        self.assertEqual(sort["field"]["Measure"]["Property"], "Cleansing Rate (%)")

        rules = self.pages[1][1]
        properties = {n.get("Property") for n in walk(rules)}
        self.assertTrue({"Rule Ordinal", "Rule Applications", "Affected Records",
                         "Corrected Records", "Correction Rate (%)", "Error Applications",
                         "Average Invocation Duration (ms)"}.issubset(properties))
        limitations = [
            ["Rejected records are not tracked", "not distinct records processed"],
            ["repeated corrections are not tracked"],
            ["severity", "SLA compliance", "not distinct open issues", "Silver DQ is separate"],
            ["Rejected-record references", "full pipeline activity details", "not collected"],
        ]
        unsupported_fields = {"Rejected Records", "Open Issues", "Severity", "SLA Compliance",
                              "Repeated Corrections", "Rejected Record References"}
        for (page, visuals), required in zip(self.pages, limitations):
            with self.subTest(page=page["displayName"]):
                texts = " ".join(n["value"] for n in walk(visuals)
                                 if isinstance(n.get("value"), str))
                for phrase in required:
                    self.assertIn(phrase, texts)
                fields = {n.get("Property") for n in walk(visuals)}
                self.assertFalse(fields & unsupported_fields)


if __name__ == "__main__":
    unittest.main()
