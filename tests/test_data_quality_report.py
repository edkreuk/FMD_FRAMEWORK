import json
import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / "src" / "RPT_FMD_DATA_QUALITY.Report"
MODEL = ROOT / "src" / "SM_FMD_DATA_QUALITY.SemanticModel"


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def walk(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from walk(child)
    elif isinstance(value, list):
        for child in value:
            yield from walk(child)


def model_objects(model=MODEL):
    objects = {}
    for path in (model / "definition" / "tables").glob("*.tmdl"):
        text = path.read_text(encoding="utf-8")
        table = re.search(r"^table (?:'((?:[^']|'')+)'|([^\r\n]+))", text, re.MULTILINE)
        name = (table[1] or table[2]).replace("''", "'").strip()
        objects[name] = {"Column": set(), "Measure": set()}
        for kind, quoted, plain in re.findall(
            r"^\t(column|measure) (?:'((?:[^']|'')+)'|([^\s=]+))",
            text,
            re.MULTILINE,
        ):
            objects[name]["Column" if kind == "column" else "Measure"].add(
                (quoted or plain).replace("''", "'")
            )
    return objects


class DataQualityReportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        page_root = REPORT / "definition" / "pages"
        index = read_json(page_root / "pages.json")
        cls.pages = []
        for page_id in index["pageOrder"]:
            folder = page_root / page_id
            page = read_json(folder / "page.json")
            visuals = [
                read_json(child / "visual.json")
                for child in sorted((folder / "visuals").iterdir())
                if (child / "visual.json").is_file()
            ]
            cls.pages.append((page, visuals))

    def test_project_opens_report_with_colocated_model(self):
        project = read_json(ROOT / "src" / "RPT_FMD_DATA_QUALITY.pbip")
        self.assertEqual(
            project["artifacts"][0]["report"]["path"], REPORT.name
        )
        reference = read_json(REPORT / "definition.pbir")["datasetReference"]
        self.assertNotIn("byConnection", reference)
        self.assertEqual((REPORT / reference["byPath"]["path"]).resolve(), MODEL)
        self.assertTrue((MODEL / "definition.pbism").is_file())

    def test_every_bound_field_resolves_with_correct_model_object_type(self):
        available = model_objects()
        self.assertTrue(available, "Semantic model must exist before report validation")
        for page, visuals in self.pages:
            for value in walk([page, visuals]):
                for kind in ("Column", "Measure"):
                    reference = value.get(kind)
                    if not isinstance(reference, dict) or "Property" not in reference:
                        continue
                    table = reference["Expression"]["SourceRef"]["Entity"]
                    with self.subTest(page=page["displayName"], table=table,
                                      field=reference["Property"], kind=kind):
                        self.assertIn(table, available)
                        self.assertIn(reference["Property"], available[table][kind])

    def test_pages_have_nonoverlapping_data_bound_visuals_and_accessible_controls(self):
        self.assertEqual(len(self.pages), 3)
        for page, visuals in self.pages:
            with self.subTest(page=page["displayName"]):
                self.assertGreaterEqual(
                    sum(bool(v["visual"].get("query")) for v in visuals), 5
                )
                self.assertTrue(any(v["visual"]["visualType"] == "pageNavigator"
                                    for v in visuals))
                for visual in visuals:
                    position = visual["position"]
                    self.assertGreaterEqual(position["x"], 0)
                    self.assertGreaterEqual(position["y"], 0)
                    self.assertLessEqual(position["x"] + position["width"], page["width"])
                    self.assertLessEqual(position["y"] + position["height"], page["height"])
                    self.assertIn(
                        "altText",
                        visual["visual"]["visualContainerObjects"]["general"][0]["properties"],
                    )
                    if visual["visual"]["visualType"] == "slicer":
                        self.assertGreaterEqual(position["height"], 104)
                for index, first in enumerate(visuals):
                    a = first["position"]
                    for second in visuals[index + 1:]:
                        b = second["position"]
                        overlap = (
                            a["x"] < b["x"] + b["width"]
                            and a["x"] + a["width"] > b["x"]
                            and a["y"] < b["y"] + b["height"]
                            and a["y"] + a["height"] > b["y"]
                        )
                        self.assertFalse(
                            overlap, f"{first['name']} overlaps {second['name']}"
                        )

    def test_snapshot_is_not_filtered_by_historical_date_selection(self):
        page, visuals = next(p for p in self.pages
                             if p[0]["displayName"] == "Entity and rule detail")
        date_slicer = next(v for v in visuals
                          if v["visual"]["visualType"] == "slicer"
                          and any(n.get("SourceRef", {}).get("Entity") == "Date"
                                  for n in walk(v)))
        snapshot = next(v for v in visuals
                        if any(n.get("Property") == "Configured Rules"
                               for n in walk(v)))
        self.assertIn(
            {"source": date_slicer["name"], "target": snapshot["name"],
             "type": "NoFilter"},
            page["visualInteractions"],
        )

    def test_branding_is_applied_to_every_page(self):
        report = read_json(REPORT / "definition" / "report.json")
        resources = {item["name"]: item for package in report["resourcePackages"]
                     if package["name"] == "RegisteredResources"
                     for item in package["items"]}
        for page, visuals in self.pages:
            with self.subTest(page=page["displayName"]):
                background = page["objects"]["background"][0]["properties"]
                self.assertEqual(background["transparency"]["expr"]["Literal"]["Value"], "30D")
                self.assertEqual(background["color"]["solid"]["color"]["expr"]
                                 ["Literal"]["Value"], "'#0F766E'")
                wallpaper = page["objects"]["outspace"][0]["properties"]
                name = wallpaper["image"]["image"]["url"]["expr"]
                item = resources[name["ResourcePackageItem"]["ItemName"]]
                self.assertTrue((REPORT / "StaticResources" / "RegisteredResources"
                                 / item["path"]).is_file())
                logo = next(v for v in visuals if v["visual"]["visualType"] == "image")
                self.assertEqual(logo["position"]["width"], 104)
                self.assertEqual(logo["position"]["height"], 104)
                self.assertEqual(logo["position"]["x"], 8)
                self.assertEqual(logo["position"]["y"], 8)
                for value in walk(visuals):
                    if "fontSize" in value:
                        size = value["fontSize"]
                        if isinstance(size, dict):
                            size = size["expr"]["Literal"]["Value"].removesuffix("D")
                        else:
                            size = size.removesuffix("pt")
                        self.assertGreaterEqual(float(size), 14)
                self.assertNotIn("#596579", json.dumps([page, visuals]))

    def test_detail_grains_are_fact_backed_and_preserve_logged_multiplicity(self):
        for _, visuals in self.pages:
            for visual in visuals:
                if visual["visual"]["visualType"] != "pivotTable":
                    continue
                query = visual["visual"]["query"]["queryState"]
                self.assertIn("Rows", query)
                self.assertIn("Values", query)
                levels = visual["visual"]["expansionStates"][0]["levels"]
                self.assertTrue(all(not level["isCollapsed"] for level in levels))
                properties = [n.get("Property") for n in walk(query)]
                if "Logged Rule Name" in properties:
                    self.assertIn("Recorded Evaluations", properties)
                    self.assertIn("Audit Data Issues", properties)
                if "Latest Status" in properties:
                    self.assertIn("Configured Rules", properties)

    def test_theme_resource_resolves_and_status_colors_have_text_contrast(self):
        report = read_json(REPORT / "definition" / "report.json")
        name = report["themeCollection"]["customTheme"]["name"]
        item = next(i for r in report["resourcePackages"]
                    for i in r["items"] if i["name"] == name)
        theme = read_json(REPORT / "StaticResources" / "RegisteredResources" / item["path"])

        def luminance(color):
            channels = [int(color[n:n + 2], 16) / 255 for n in (1, 3, 5)]
            linear = [c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4
                      for c in channels]
            return sum(c * weight for c, weight in zip(linear, (0.2126, 0.7152, 0.0722)))

        for color in theme["dataColors"]:
            with self.subTest(color=color):
                self.assertGreaterEqual(1.05 / (luminance(color) + 0.05), 4.5)


if __name__ == "__main__":
    unittest.main()
