"""Offline test of the D-11 MassDEP rules and the island box; no database, no PDFs.

Proves:
  1. parse_result: ND and "<x" are non-detects (0.0), never the limit as a result;
  2. pfas6_total: a printed total wins; otherwise only compounds at or above the
     reporting limit count (trace values make a Non-detect); soil keeps its sum;
  3. has_trace: a Non-detect total beside a PFAS6 compound value;
  4. sample identity: the earlier import's "(drinking_water)" spelling is the same
     sample; another PDF or date is not;
  5. on_nantucket: Madaket, Siasconset, Great Point and Tuckernuck are in; the
     mainland and Martha's Vineyard are out.
Constants are read from the real app/config.py.
Run: python3 tests/test_d11_massdep_rules_offline.py
"""
import ast
import importlib.util
import sys
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _config_constant(name):
    tree = ast.parse((ROOT / "app/config.py").read_text())
    for node in tree.body:
        if isinstance(node, ast.AnnAssign) and getattr(node.target, "id", None) == name:
            return ast.literal_eval(node.value)
        if isinstance(node, ast.Assign) and any(getattr(t, "id", None) == name for t in node.targets):
            return ast.literal_eval(node.value)
    raise KeyError(name)


cfg = types.ModuleType("app.config")
for name in ("PFAS_COMPOUNDS", "PFAS_REPORTING_LIMIT", "MCL", "GEOCODE_LAT_RANGE", "GEOCODE_LNG_RANGE"):
    setattr(cfg, name, _config_constant(name))
sys.modules["app"] = types.ModuleType("app")
sys.modules["app.config"] = cfg
sys.modules["app.scrapers"] = types.ModuleType("app.scrapers")


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


_load("app.scrapers.report_totals", "app/scrapers/report_totals.py")
rules = _load("app.scrapers.massdep_rules", "app/scrapers/massdep_rules.py")
island = _load("app.geo.island", "app/geo/island.py")

passed = failed = 0


def check(label, cond):
    global passed, failed
    if cond:
        passed += 1
        print(f"  ok   {label}")
    else:
        failed += 1
        print(f"  FAIL {label}")


print("1. parse_result")
check("'<1.62' is a non-detect", rules.parse_result("<1.62") == 0.0)
check("'< 2.0' is a non-detect", rules.parse_result("< 2.0") == 0.0)
check("'ND' is a non-detect", rules.parse_result("ND") == 0.0)
check("'45.5' is 45.5", rules.parse_result("45.5") == 45.5)
check("'>100' is 100", rules.parse_result(">100") == 100.0)
check("None stays None", rules.parse_result(None) is None)

print("2. pfas6_total")
six = {"PFOS": 45.5, "PFOA": 264.0, "PFHxS": 25.9, "PFNA": 22.1, "PFHpA": 69.2, "PFDA": 0.0}
check("6 Toms Way 2023: 426.7", rules.pfas6_total(six, None, "drinking_water") == 426.7)
check("printed total wins", rules.pfas6_total(six, 430.0, "drinking_water") == 430.0)
check("trace values only -> 0 (Non-detect)",
      rules.pfas6_total({"PFOS": 0.92, "PFOA": 1.08}, None, "drinking_water") == 0.0)
check("values under the limit are left out",
      rules.pfas6_total({"PFOS": 1.22, "PFOA": 0.93, "PFHxS": 5.0}, None, "groundwater") == 5.0)
check("a value at the limit counts",
      rules.pfas6_total({"PFOS": cfg.PFAS_REPORTING_LIMIT}, None, "drinking_water") == cfg.PFAS_REPORTING_LIMIT)
check("other compounds never count",
      rules.pfas6_total({"PFBS": 293.0, "PFOS": 0.0}, None, "drinking_water") == 0.0)
check("soil keeps the reported sum (ng/g, own limits)",
      rules.pfas6_total({"PFOS": 0.28, "PFOA": 0.24}, None, "soil") == 0.52)
check("no compounds and no printed total -> None", rules.pfas6_total({}, None, "drinking_water") is None)

print("3. has_trace")
check("ND with a trace compound", rules.has_trace(0.0, {"PFOS": 0.64}))
check("None total with a trace compound", rules.has_trace(None, {"PFOA": 1.2}))
check("plain ND", not rules.has_trace(0.0, {"PFOS": 0.0}))
check("a Detect is not trace", not rules.has_trace(5.0, {"PFOS": 5.0}))

print("4. sample identity")
doc = "https://example.test/get-file/aeaajdagj?fileSource=BEAR"
check("medium suffix and case ignored",
      rules.sample_key("12 LONG POND DRIVE (drinking_water)") == rules.sample_key("12 long pond drive"))
check("apostrophe ignored", rules.sample_key("6 TOM'S WAY") == rules.sample_key("6 TOMS WAY"))
check("same PDF, location and date",
      rules.same_sample(doc + "#12 LONG POND DRIVE|drinking_water|None|05/28/24|28",
                        "12 LONG POND DRIVE (drinking_water)", "2024-05-28",
                        doc + "#12 LONG POND DRIVE", "12 LONG POND DRIVE", "2024-05-28"))
check("another date is another sample",
      not rules.same_sample(doc + "#a", "5 TOMS WAY-2", "2024-03-13", doc + "#b", "5 TOMS WAY-2", "2023-09-12"))
check("another PDF is another sample",
      not rules.same_sample(doc + "#a", "5 TOMS WAY", "2024-03-13",
                            "https://example.test/get-file/other?x#b", "5 TOMS WAY", "2024-03-13"))
check("re-sample suffix kept apart", rules.sample_key("16 TOMS WAY-F_2") != rules.sample_key("16 TOMS WAY-F_3"))
check("no PDF never matches", not rules.same_sample(None, "X", None, None, "X", None))

print("4b. sample-point codes (D-12)")
check("-FL dropped", rules.strip_sample_point("8 BAYBERRY-FL") == "8 BAYBERRY")
check("-RL dropped", rules.strip_sample_point("8 BAYBERRY-RL") == "8 BAYBERRY")
check("-R dropped", rules.strip_sample_point("14 TOM'S WAY-R") == "14 TOM'S WAY")
check("a street name is left alone", rules.strip_sample_point("18 SEIKINNOW") == "18 SEIKINNOW")
check("a well id is left alone", rules.strip_sample_point("VDT-4FG-3") == "VDT-4FG-3")

print("5. island box")
for label, lat, lng in (("Madaket, Massasoit Bridge Road", 41.27177, -70.18085),
                        ("Siasconset", 41.2630, -69.9640), ("Great Point", 41.3880, -70.0480),
                        ("Tuckernuck", 41.3000, -70.2600), ("Toms Way", 41.26517, -70.08616)):
    check(f"{label} is on Nantucket", island.on_nantucket(lat, lng))
for label, lat, lng in (("Hyannis", 41.6526, -70.2881), ("Edgartown", 41.3890, -70.5130),
                        ("swapped lat/lng", -70.08, 41.26)):
    check(f"{label} is not", not island.on_nantucket(lat, lng))
check("viewbox is west,south,east,north", island.nominatim_viewbox() ==
      f"{cfg.GEOCODE_LNG_RANGE[0]},{cfg.GEOCODE_LAT_RANGE[0]},{cfg.GEOCODE_LNG_RANGE[1]},{cfg.GEOCODE_LAT_RANGE[1]}")

print(f"\n{passed} passed, {failed} failed")
if failed:
    sys.exit(1)
print("ALL PASS")
