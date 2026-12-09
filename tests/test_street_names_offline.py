"""Offline test of D-3 street-name standardization; no database, no browser.

Proves:
  1. normalize_street_name spells out abbreviated suffixes (all the staging
     variants: Rd, RD, Rd., Ave, Ave., Ln, Dr, Dr., St, St.), fixes all-caps,
     removes a leading house-number fraction, a trailing M/P parcel tag, and the
     town name with anything after it (so an owner's name is never shown),
     applies the known corrections (2nd-5th Way) and the operator's D-8
     decisions, and leaves alone what it can't decide (Rainbow's End,
     Polpis Road (A), a leading "St").
  2. Every multi-spelling group that differs only by an abbreviation collapses
     to one name (e.g. "Polpis Rd" and "Polpis Road"), while different real
     streets stay apart (Pochick Avenue in Surfside vs Pochick Street in Sconset).
  3. The crawler's _extract_street_name drops the house number, its fraction,
     and stores the standard spelling.
  4. Search corrections spell out "5th Way" inside a query, and leave house
     numbers and other text alone.
  5. The map API, digest email and SMS all pass street names through it.
  6. D-8 (operator 2026-11-17): every staging spelling in a decided group shows
     one name; the real street pairs stay apart; the D-8 list is display-only,
     so a search for a village name ("Madaket", "Quidnet") is not rewritten.
The suffix map and corrections are read from the real app/config.py.
Run: python3 tests/test_street_names_offline.py
"""
import ast
import importlib.util
import re
import json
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
cfg.STREET_SUFFIXES = _config_constant("STREET_SUFFIXES")
cfg.STREET_NAME_CORRECTIONS = _config_constant("STREET_NAME_CORRECTIONS")
cfg.STREET_NAME_DISPLAY_CORRECTIONS = _config_constant("STREET_NAME_DISPLAY_CORRECTIONS")
cfg.STREET_NAME_BY_NEIGHBORHOOD = _config_constant("STREET_NAME_BY_NEIGHBORHOOD")
cfg.NEIGHBORHOODS = _config_constant("NEIGHBORHOODS")
sys.modules["app"] = types.ModuleType("app")
sys.modules["app.config"] = cfg
# D-14: the suffix rule reads the Town's street list; the same data file, without shapely.
TOWN = frozenset(v for v in json.load(open(ROOT / "data/parcel_streets.json")).values() if v)
geo = types.ModuleType("app.geo")
pl = types.ModuleType("app.geo.parcel_lookup")
pl.town_street_names = lambda: TOWN
sys.modules["app.geo"] = geo
sys.modules["app.geo.parcel_lookup"] = pl
spec = importlib.util.spec_from_file_location("app.geo.street_names", ROOT / "app/geo/street_names.py")
sn = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sn)
norm = sn.normalize_street_name

failures = 0
def check(name, cond, detail=""):
    global failures
    print(("PASS " if cond else "FAIL ") + name + (f"  ({detail})" if detail and not cond else ""))
    failures += 0 if cond else 1

def eq(name, got, want):
    check(name, got == want, f"got {got!r}, want {want!r}")


# 1. The function
CASES = [
    ("Sesachacha RD", "Sesachacha Road"),
    ("SESACHACHA RD", "Sesachacha Road"),
    ("Polpis Rd", "Polpis Road"),
    ("Eel Pond Rd.", "Eel Point Road"),  # D-14: operator, Eel Pond Road -> Eel Point Road
    ("Arkansas Ave", "Arkansas Avenue"),
    ("Tristan Ave.", "Tristan Avenue"),
    ("Roberts Ln", "Roberts Lane"),
    ("Skyline Dr", "Skyline Drive"),
    ("Skyline Dr.", "Skyline Drive"),
    ("Exeter St", "Exeter Street"),
    ("Clarendon St.", "Clarendon Street"),
    ("Polpis Road", "Polpis Road"),
    ("1/2 Skyline Drive", "Skyline Drive"),
    ("Deer Run Rd M/P: 57-13.1", "Deer Run Road"),
    ("Madaket Road m/p:39/13.6", "Madaket Road"),
    ("Polpis Rd Nantucket", "Polpis Road"),
    ("Polpis Rd, Nantucket, MA", "Polpis Road"),
    ("Nantucket", "Nantucket"),
    ("Pochick Avenue Nantucket customer", "Pochick Avenue"),
    ("Millbrook Road Nantucket Jane Doe", "Millbrook Road"),
    ("Nantucket Avenue", "Nantucket Avenue"),
    ("5th Way", "Fifth Way"),
    ("5TH WAY", "Fifth Way"),
    ("2nd Way", "Second Way"),
    ("3rd Way", "Third Way"),
    ("4th Way", "Fourth Way"),
    ("Millbrook", "Millbrook Road"),
    ("MILLBROOK", "Millbrook Road"),
    ("Millbrook Rd", "Millbrook Road"),
    ("Polpis Rd (A)", "Polpis Road (A)"),
    ("Polpis Road (D)", "Polpis Road (D)"),
    ("Rainbow's End", "Rainbows End"),  # D-14: Town spelling
    ("Quidnet", "Quidnet Road"),
    ("St Paul Lane", "St Paul Lane"),
    ("St", "St"),
    ("McKinley Ave", "McKinley Avenue"),
    ("  Polpis   Rd ", "Polpis Road"),
]
for raw, want in CASES:
    eq(f"1 {raw!r}", norm(raw), want)
check("1 None and empty pass through", norm(None) is None and norm("") == "")

# 2. Abbreviation-only spelling groups collapse (from staging, 2026-11-16)
GROUPS = [
    ["Arkansas Ave", "Arkansas Avenue"], ["Berkley St", "Berkley Street"],
    ["Eel Point Rd", "Eel Point Road"], ["Polpis Rd", "Polpis Road"],
    ["Roberts Lane", "Roberts Ln"], ["Sesachacha RD", "Sesachacha Road"],
    ["Skyline Dr", "Skyline Dr.", "Skyline Drive"], ["Surfside Rd", "Surfside Road"],
    ["Western Ave", "Western Avenue"], ["Okorwaw Ave", "Okorwaw Avenue"],
    ["Millbrook", "Millbrook Road"],
]
for g in GROUPS:
    out = {norm(x) for x in g}
    check(f"2 {g} -> one name", len(out) == 1, out)
check("2 different real suffixes stay different",
      norm("Miacomet Avenue") != norm("Miacomet Road"))

# Pochick Avenue (Surfside) and Pochick Street (Siasconset) are different real
# streets and must never be merged, by the suffix map or by a correction.
eq("2 Pochick Ave -> Avenue", norm("Pochick Ave"), "Pochick Avenue")
eq("2 Pochick St -> Street", norm("Pochick St."), "Pochick Street")
eq("2 Pochick Avenue unchanged", norm("Pochick Avenue"), "Pochick Avenue")
eq("2 Pochick Street unchanged", norm("Pochick Street"), "Pochick Street")
pochick = {k.lower(): v for k, v in _config_constant("STREET_NAME_CORRECTIONS").items()}
check("2 no correction maps one Pochick onto the other",
      not any("pochick" in k or "pochick" in v.lower() for k, v in pochick.items()))

# 3. Crawler extraction (function body taken from the real file; the crawler and
# the /admin entry form both use it, D-10)
src = (ROOT / "app/geo/street_names.py").read_text()
fn = next(n for n in ast.parse(src).body
          if isinstance(n, ast.FunctionDef) and n.name == "street_from_address")
ns = {"re": re, "Optional": __import__("typing").Optional, "normalize_street_name": norm}
exec(compile(ast.Module([fn], []), "street_names.py", "exec"), ns)
extract = ns["street_from_address"]
check("3 the crawler uses it",
      "return street_from_address(address)" in (ROOT / "app/scrapers/laserfiche.py").read_text())
eq("3 house number dropped, suffix spelled out", extract("12 Sesachacha RD, Nantucket, MA"), "Sesachacha Road")
eq("3 number with letter", extract("30R Polpis Rd, Nantucket"), "Polpis Road")
eq("3 number with fraction", extract("12 1/2 Skyline Drive, Nantucket"), "Skyline Drive")
eq("3 ordinal street kept", extract("7 5th Way, Nantucket"), "Fifth Way")
check("3 empty address", extract(None) is None and extract("") is None)

# 4. Search corrections
asc = sn.apply_search_corrections
eq("4 ordinal in query", asc("10 5th Way"), "10 Fifth Way")
eq("4 any case", asc("10 5TH way, Nantucket"), "10 Fifth Way, Nantucket")
eq("4 other text untouched", asc("10 Polpis Rd"), "10 Polpis Rd")
eq("4 longer number untouched", asc("105th Way"), "105th Way")
eq("4 bare Millbrook gets its suffix", asc("10 Millbrook"), "10 Millbrook Road")
eq("4 bare Millbrook before town", asc("10 Millbrook, Nantucket"), "10 Millbrook Road, Nantucket")
eq("4 Millbrook Rd not doubled", asc("10 Millbrook Rd"), "10 Millbrook Rd")
eq("4 Millbrook Road not doubled", asc("10 Millbrook Road"), "10 Millbrook Road")
eq("4 ordinal followed by suffix-like word untouched", asc("10 5th Way Extension"), "10 5th Way Extension")

# 6. D-8 operator decisions (2026-11-17), every staging spelling per group
D8_GROUPS = {
    "Dukes Road": ["Dukes Road", "Dukes", "DUKES RD"],
    "Madaket Road": ["Madaket Road", "Madaket", "Madaket Rd"],
    "Okorwaw Avenue": ["Okorwaw Avenue", "Okorwaw"],
    "Quidnet Road": ["Quidnet Road", "Quidnet"],
    "Sesapana Road": ["Sesapana Road", "Sesapana"],
    "Tennessee Avenue": ["Tennessee Avenue", "Tennessee", "Tennessee Ave"],
    "Vestal Street": ["Vestal Street", "Vestal", "Vestal St"],
    "Chuck Hollow Road": ["Chuck Hollow Road", "Chuck Hollow"],
    "Wood Hollow Road": ["Wood Hollow Road", "Wood Hollow"],
    "Hummock Pond Road": ["Hummock Pond Road", "Hummock Pond"],
    "Tom Nevers Road": ["Tom Nevers Road", "Tom Nevers"],
    "Eel Point Road": ["Eel Point Road", "Eel Point", "Eel Point Rd"],
    "Helens Drive": ["Helens Drive", "Helen's Drive", "Helen's Dr"],
    "Lovers Lane": ["Lovers Lane", "Lover's Lane", "LOVER'S LN"],
    "Pippens Way": ["Pippens Way", "Pippen's Way"],
    "Long Pond Drive": ["Long Pond Drive", "Long Pond Road", "Long Pond Rd"],
    "Shawkemo Hills Lane": ["Shawkemo Hills Lane", "Shawkemo Hills Road"],
    # Town assessor spelling (MassGIS: BRIER PATCH RD), as in D-8
    "Brier Patch Road": ["Brier Patch Road", "Brier Patch Rd", "Briar Patch Road"],
    "Camp Richard": ["Camp Richard - well 1"],
    "Rugged Road": ["Rugged Road", "Rugged Road - Main House -"],
}
for want, spellings in D8_GROUPS.items():
    for raw in spellings:
        eq(f"6 {raw!r}", norm(raw), want)
eq("6 town text still removed before a correction", norm("Quidnet Nantucket"), "Quidnet Road")
# Different real streets (operator 2026-11-17): never merged
for a, b in (("Miacomet Avenue", "Miacomet Road"),
             ("West Miacomet Avenue", "West Miacomet Road"),
             ("Somerset Road", "Somerset Lane"),
             ("Pochick Avenue", "Pochick Street")):
    eq(f"6 {a} unchanged", norm(a), a)
    eq(f"6 {b} unchanged", norm(b), b)
d8 = _config_constant("STREET_NAME_DISPLAY_CORRECTIONS")
never = ("miacomet", "somerset", "pochick")
# A correction may spell out a prefix of a never-merge street ("W Miacomet Road" ->
# "West Miacomet Road", D-14) but never swap one real street for another.
check("6 no correction turns one never-merge street into another",
      not [(k, v) for k, v in d8.items() for n in never
           if n in (k + v).lower()
           and not (n in k.lower() and n in v.lower() and k.split()[-1].lower() == v.split()[-1].lower())])
check("6 D-8 list kept out of the search list",
      not set(k.lower() for k in d8) & set(k.lower() for k in _config_constant("STREET_NAME_CORRECTIONS")))
# Polpis (A)/(D) left as they are (operator 2026-11-17)
eq("6 Polpis Road (A) kept", norm("Polpis Road (A)"), "Polpis Road (A)")
# Search: display-only, a village name is not rewritten
for q in ("Madaket", "Quidnet", "Tom Nevers", "10 Long Pond Road", "Eel Point"):
    eq(f"6 search leaves {q!r}", asc(q), q)

# 5. Wiring
api = (ROOT / "app/routers/api.py").read_text()
email = (ROOT / "app/notifications/email.py").read_text()
sms = (ROOT / "app/notifications/sms.py").read_text()
mapr = (ROOT / "app/routers/map.py").read_text()
check("5 map API: Laserfiche and MassDEP names normalized",
      "normalize_street_name(strip_unit_designator(" in api
      and "normalize_street_name(_clean_sd_street_name(" in api)
for label, text in (("email", email), ("SMS", sms)):
    check(f"5 {label}: Laserfiche and MassDEP names normalized",
          "normalize_street_name(strip_unit_designator(result.street_name),\n" in text
          and "normalize_street_name(_clean_sd_street_name(" in text)
check("5 search applies corrections", "apply_search_corrections(address)" in mapr)

# 7. D-14: a well label never lets a house number through, and labels alone show nothing
for raw, want in (("#3 32 Squam Road", "Squam Road"), ("#2 32 Squam Road", "Squam Road"),
                  ("#1 North Swift Rock Road", "North Swift Rock Road"), ("# 4 Polpis Rd", "Polpis Road"),
                  ("#2", None), ("#12", None), ("12", None), ("30R", None), ("12 1/2", None),
                  ("5th Way", "Fifth Way"), ("2nd Way", "Second Way"), ("4Fg.Geothrml", "4Fg.Geothrml")):
    check(f"7 {raw!r} -> {want!r}", norm(raw) == want, norm(raw))
check("7 no Town street starts with a digit or '#' (so stripping them is safe)",
      not [v for v in json.load(open(ROOT / "data/parcel_streets.json")).values() if v[:1].isdigit() or v[:1] == "#"])
check("7 map API falls back to the parcel street when the stored name was only a label",
      "if not street_name:" in api and "parcel_street_name(resolved_map, resolved_parcel)" in api)

# 8. D-14 corrections (operator 2026-12-03)
for raw, want in (("N Swift Rock Rd", "North Swift Rock Road"), ("N. Pasture Lane", "North Pasture Lane"),
                  ("S. Valley Road", "South Valley Road"), ("W Miacomet Road", "West Miacomet Road"),
                  ("Scott's Way", "Scotts Way"), ("Rainbow's End", "Rainbows End"),
                  ("R. South Shore Road", "South Shore Road"), ("Fairfield Steet", "Fairfield Street"),
                  ("Old Habor Road", "Old Harbor Road"), ("Poplis Rd", "Polpis Road"),
                  ("Orkorwaw Avenue", "Okorwaw Avenue"), ("Claredon Street", "Clarendon Street"),
                  ("Goldstar Drive", "Gold Star Drive"),
                  ("Pondview Drive", "Pond View Drive"), ("Quaise Pasture Road", "Quaise Pastures Road"),
                  ("Swayze Drive", "Swayzes Drive"), ("B Correia Lane", "Correia Lane"),
                  ("Barret Farm Road", "Barrett Farm Road"),
                  ("Flintrock Road", "Flintlock Road"), ("Golf View Drive", "Golfview Drive"),
                  ("Eel Pond Road", "Eel Point Road")):
    eq(f"8 {raw!r}", norm(raw), want)
check("8 every D-14 correction lands on a Town street",
      all(v in TOWN for k, v in d8.items() if k in (
          "N Swift Rock Road", "N. Pasture Lane", "S. Valley Road", "W Miacomet Road", "Scott's Way",
          "Rainbow's End", "R. South Shore Road", "Fairfield Steet", "Old Habor Road", "Poplis Road",
          "Orkorwaw Avenue", "Claredon Street", "Goldstar Drive", "Pondview Drive",
          "Quaise Pasture Road", "Swayze Drive", "B Correia Lane", "Barret Farm Road",
          "Flintrock Road", "Golf View Drive", "Eel Pond Road")))
# 2026-12-08: D-14's Masaquet and Brier Patch corrections led away from the Town
# assessor's spelling (MassGIS MASAQUET AV, BRIER PATCH RD) to OpenStreetMap's,
# and so did Berkley -> Berkeley (BERKLEY ST).
for raw, want in (("Masaquet Avenue", "Masaquet Avenue"), ("Masaquet Ave", "Masaquet Avenue"),
                  ("MASAQUET AVE", "Masaquet Avenue"), ("Brier Patch Road", "Brier Patch Road"),
                  ("Brier Patch Rd", "Brier Patch Road"), ("Berkley St", "Berkley Street"),
                  ("Berkley Street", "Berkley Street")):
    eq(f"8 assessor spelling kept: {raw!r}", norm(raw), want)
check("8 no correction leads to Massaquet, Briar or Berkeley", not any(
    v in ("Massaquet Avenue", "Briar Patch Road", "Berkeley Street") for v in d8.values()))
eq("8 West Miacomet Avenue kept (operator verified, never-merge)", norm("West Miacomet Avenue"), "West Miacomet Avenue")
# Polchick: settled by neighborhood; any other neighborhood is left for the operator
eq("8 Polchick in Surfside", norm("Polchick Avenue", "Surfside"), "Pochick Avenue")
eq("8 Polchick in Sconset", norm("Polchick Ave", "Sconset"), "Pochick Street")
eq("8 Polchick elsewhere unchanged", norm("Polchick Avenue", "Madaket"), "Polchick Avenue")
eq("8 Polchick with no neighborhood unchanged", norm("Polchick Avenue"), "Polchick Avenue")
# One-match suffix rule
for raw, want in (("Oak Hollow", "Oak Hollow Lane"), ("Toombs", "Toombs Court"), ("Burnt Swamp", "Burnt Swamp Lane"),
                  ("Sesachacha", "Sesachacha Road"), ("Fulling Mill", "Fulling Mill Road"), ("Helens", "Helens Drive")):
    eq(f"8 suffix rule {raw!r}", norm(raw), want)
for raw in ("Miacomet", "Somerset", "Pochick", "Camp Richard", "Nobska", "Young's", "4Fg.Geothrml",
            "Nantucket", "Sconset", "Polpis", "Wauwinet", "Surfside"):
    eq(f"8 suffix rule leaves {raw!r} (none or several Town matches)", norm(raw), raw)
eq("8 suffix rule keeps a well label", norm("Polpis Road (A)"), "Polpis Road (A)")
for label, text in (("map API", api), ("email", email), ("SMS", sms)):
    check(f"8 {label} passes the result's neighborhood",
          text.count(".neighborhood)") + text.count("result.neighborhood) or") >= 2)

print()
if failures:
    print(f"{failures} FAILED")
    sys.exit(1)
print("ALL PASS")
