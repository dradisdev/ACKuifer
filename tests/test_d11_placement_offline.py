"""Offline test of D-11 flagged MassDEP row placement; no database, no data files.

Proves decide() (app/geo/flagged_placement.py):
  1. location text parsing: house number + street, suffixes and apostrophes;
  2. field reagent blanks are hidden;
  3. groundwater rows, unknown streets and text without a house number are listed;
  4. a street in one neighborhood gets a street-level point: a parcel on that
     street, nearest the middle;
  5. a street crossing a neighborhood line is never given the midpoint: listed
     without a house-level point, placed only with a checked one;
  6. a house-level point is refused when it is in a neighborhood the street does
     not run through, too far from the street, or at the stand-in point;
  7. nothing is ever placed at the stand-in point.
Constants are read from the real app/config.py.
Run: python3 tests/test_d11_placement_offline.py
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
    raise KeyError(name)


cfg = types.ModuleType("app.config")
for name in ("GEOCODE_STAND_IN_POINT", "GEOCODE_STAND_IN_RADIUS_M", "HOUSE_POINT_MAX_DISTANCE_M",
             "STREET_TYPE_WORDS"):
    setattr(cfg, name, _config_constant(name))
sys.modules["app"] = types.ModuleType("app")
sys.modules["app.config"] = cfg
spec = importlib.util.spec_from_file_location("flagged_placement", ROOT / "app/geo/flagged_placement.py")
fp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fp)

passed = failed = 0


def check(label, cond):
    global passed, failed
    if cond:
        passed += 1
        print(f"  ok   {label}")
    else:
        failed += 1
        print(f"  FAIL {label}")


# A west street in one neighborhood, an east street crossing a line at lng -70.0864.
WEST = [(41.2770, -70.1830), (41.2772, -70.1820), (41.2774, -70.1810)]
EAST = [(41.2650, -70.0855), (41.2652, -70.0858), (41.2649, -70.0866)]
STAND_IN = tuple(cfg.GEOCODE_STAND_IN_POINT)
NEAR_STAND_IN = [(STAND_IN[0] + 0.00001, STAND_IN[1]), (STAND_IN[0] - 0.00001, STAND_IN[1]), STAND_IN]


def hood(lat, lng):
    if lng < -70.15:
        return "Madaket"
    return "Mid-Island" if lng < -70.0864 else "Monomoy"


STREETS = {
    "LONG POND DRIVE": ("Long Pond Drive", WEST),
    "TOMS WAY": ("Toms Way", EAST),
    "MIDDLE ROAD": ("Middle Road", NEAR_STAND_IN),
}

print("1. parsing")
check("12 TOM'S WAY_C_2 -> 12, TOM'S WAY", fp.parse_house_address("12 TOM'S WAY_C_2") == ("12", "TOM'S WAY"))
check("14 TOMS WAY-R_2 (drinking_water)", fp.parse_house_address("14 TOMS WAY-R_2 (drinking_water)") == ("14", "TOMS WAY"))
check("12 LONG POND DRIVE", fp.parse_house_address("12 LONG POND DRIVE") == ("12", "LONG POND DRIVE"))
check("FRB-ACK-4 is not an address", fp.parse_house_address("FRB-ACK-4") is None)
check("street key ignores apostrophe and case", fp.street_key("Tom's  way") == fp.street_key("TOMS WAY"))

print("2. field blanks hidden")
for loc in ("FRB-ACK-4", "FRB_ACK_5", "FRB MADUKET", "FRB-ACK-6 (drinking_water)"):
    check(f"{loc} -> hide", fp.decide(loc, "drinking_water", STREETS, hood).action == fp.HIDE)

print("3. listed, nothing written")
check("groundwater address listed", fp.decide("50 DUKES", "groundwater", STREETS, hood).action == fp.LIST)
check("groundwater well ID listed", fp.decide("73 MILKEXT_H", "groundwater", STREETS, hood).action == fp.LIST)
check("unknown street listed", fp.decide("3 NOWHERE LANE", "drinking_water", STREETS, hood).action == fp.LIST)
check("no house number listed", fp.decide("LONG POND DRIVE", "drinking_water", STREETS, hood).action == fp.LIST)

print("4. one-neighborhood street: street-level point")
d = fp.decide("12 LONG POND DRIVE", "drinking_water", STREETS, hood)
check("placed at street level", d.action == fp.PLACE_STREET)
check("point is the middle parcel on the street", (d.lat, d.lng) == WEST[1])
check("neighborhood from the street", d.neighborhood == "Madaket")
check("same house elsewhere on the street gets the same point",
      (fp.decide("22 LONG POND DRIVE", "drinking_water", STREETS, hood).lat, d.lng) == (d.lat, d.lng))

print("5. street crossing a neighborhood line")
d = fp.decide("6 TOM'S WAY", "drinking_water", STREETS, hood)
check("no house point -> listed, not the midpoint", d.action == fp.LIST and d.lat is None)
check("both neighborhoods reported", d.street_hoods == ["Mid-Island", "Monomoy"])
good = {"6 Toms Way": (41.2651, -70.0857)}
d = fp.decide("6 TOM'S WAY", "drinking_water", STREETS, hood, good)
check("checked house point -> placed", d.action == fp.PLACE_HOUSE and (d.lat, d.lng) == good["6 Toms Way"])
check("neighborhood from the house point", d.neighborhood == "Monomoy")
d = fp.decide("4 TOM'S WAY", "drinking_water", STREETS, hood, {"4 Toms Way": (41.2649, -70.0865)})
check("house point over the line takes that side's neighborhood", d.action == fp.PLACE_HOUSE
      and d.neighborhood == "Mid-Island")

print("6. house points refused")
d = fp.decide("6 TOM'S WAY", "drinking_water", STREETS, hood, {"6 Toms Way": (41.2772, -70.1820)})
check("wrong neighborhood refused", d.action == fp.LIST and "not one the street runs through" in d.reason)
d = fp.decide("6 TOM'S WAY", "drinking_water", STREETS, hood, {"6 Toms Way": (41.2680, -70.0850)})
check("too far from the street refused", d.action == fp.LIST and "from the nearest parcel" in d.reason)
check("stand-in point refused", fp.check_house_point(STAND_IN, EAST, {"Monomoy", "Mid-Island"}, hood)
      == "at the stand-in point")

print("7. never at the stand-in point")
d = fp.decide("1 MIDDLE ROAD", "drinking_water", STREETS, hood)
check("street midpoint at the stand-in -> listed", d.action == fp.LIST and d.lat is None)
check("distance sanity: ~111 m per 0.001 deg lat",
      110 < fp.distance_m((41.0, -70.0), (41.001, -70.0)) < 112)

print("8. D-12: bare street names")
BARE = {"SEIKINNOW PLACE": ("Seikinnow Place", WEST), "BAYBERRY COURT": ("Bayberry Court", WEST),
        "BAYBERRY LANE": ("Bayberry Lane", WEST), "STURGIS PINE LANE": ("Sturgis Pine Lane", WEST)}
d = fp.decide("18 SEIKINNOW", "drinking_water", BARE, hood)
check("bare name with one fitting street is placed", d.action == fp.PLACE_STREET and d.street == "Seikinnow Place")
d = fp.decide("10 BAYBERRY", "drinking_water", BARE, hood)
check("ambiguous bare name listed with both candidates",
      d.action == fp.LIST and "Bayberry Court or Bayberry Lane" in d.reason)
d = fp.decide("6 STURGIS", "drinking_water", BARE, hood)
check("a longer name is not a match (Sturgis is not Sturgis Pine Lane)", d.action == fp.LIST)
check("exact name still wins", fp.find_street("Bayberry Lane", BARE)[0][0] == "Bayberry Lane")

print(f"\n{passed} passed, {failed} failed")
if failed:
    sys.exit(1)
print("ALL PASS")
