"""Offline test: address search and email addresses with an apostrophe.

Proves:
  1. search uses the Town list's spelling of a typed street, ignoring apostrophes
     (straight or curly) and case: "Tom's Way" -> "Toms Way", "Annes Lane" ->
     "Anne's Lane"; the house number and the rest of the query are kept
  2. streets already spelled right, and streets not on the list, are left as typed;
     "5th Way" still becomes "Fifth Way"
  3. the /search route sends the corrected spelling to the geocoder (stubbed)
  4. sign-up and feedback accept an apostrophe before the @ and still refuse bad addresses
Run: python3 tests/test_search_apostrophe_offline.py
"""
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
os.chdir(ROOT)  # the routers load templates from app/templates
sys.path.insert(0, str(ROOT))

# A dummy database URL: the engine is created lazily and never connects here.
os.environ["DATABASE_URL"] = "postgresql://offline:offline@127.0.0.1:1/offline"

import logging  # noqa: E402
logging.disable(logging.CRITICAL)

from fastapi.testclient import TestClient  # noqa: E402

from app.geo.parcel_lookup import town_street_names  # noqa: E402
from app.geo.street_names import apply_search_corrections, match_town_street  # noqa: E402
from app.main import app  # noqa: E402
from app.routers import map as map_router  # noqa: E402
from app.routers.signup import _validate_email  # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(f"{'PASS' if ok else 'FAIL'}: {name}" + ("" if ok else f"  {detail}"))
    if not ok:
        failures.append(name)


# The Town list (data/parcel_streets.json) the fix relies on
town = town_street_names()
check("the Town list spells it Toms Way (no apostrophe)", "Toms Way" in town and "Tom's Way" not in town)
check("the Town list spells it Anne's Lane (apostrophe)", "Anne's Lane" in town and "Annes Lane" not in town)

# 1. Apostrophes, either way, and case
CASES = [
    ("Tom's Way", "Toms Way"),
    ("Tom’s Way", "Toms Way"),            # iPhone curly apostrophe
    ("TOM'S WAY", "Toms Way"),
    ("tom's way", "Toms Way"),
    ("10 Tom's Way", "10 Toms Way"),
    ("10 Tom's Way, Nantucket", "10 Toms Way, Nantucket"),
    ("10 Tom's Way, Nantucket, MA", "10 Toms Way, Nantucket, MA"),
    ("10 Tom's Way Nantucket", "10 Toms Way Nantucket"),
    ("12 1/2 Tom's Way", "12 1/2 Toms Way"),
    ("Annes Lane", "Anne's Lane"),
    ("3 Annes Lane, Nantucket", "3 Anne's Lane, Nantucket"),
    ("Anne’s Lane", "Anne's Lane"),
]
for typed, want in CASES:
    got = apply_search_corrections(typed)
    check(f"search {typed!r} -> {want!r}", got == want, got)

# 2. Left as typed
for typed in ["Toms Way", "Anne's Lane", "'Sconset Bluff Walk", "10 Surfside Road",
              "Surfside Road, Nantucket, MA", "1 Nowhere Lane", "Madaket", ""]:
    got = match_town_street(typed)
    check(f"search {typed!r} is left as typed", got == typed, got)
check("search '10 5th Way' still -> '10 Fifth Way'",
      apply_search_corrections("10 5th Way") == "10 Fifth Way", apply_search_corrections("10 5th Way"))

# 3. The route sends the Town spelling to the geocoder
sent = []


def fake_geocoder(address):
    sent.append(address)
    return [{"lat": "41.2652", "lon": "-70.0860"}]


map_router._nominatim_search = fake_geocoder
client = TestClient(app)
resp = client.post("/search", data={"address": "10 Tom's Way"})
check("/search answers 200", resp.status_code == 200, resp.status_code)
check("/search sends '10 Toms Way, Nantucket, MA' to the geocoder",
      sent == ["10 Toms Way, Nantucket, MA"], sent)
check("/search finds a neighborhood (no 'No results found')", "No results found" not in resp.text)

# 4. Email addresses
for good in ["o'brien@example.com", "a@b.co", "first.last+tag@example.org"]:
    check(f"email {good!r} accepted", _validate_email(good))
for bad in ["a@b", "foo", "x y@z.com", "o’brien@example.com", "<b>@x.com", "a@b.c"]:
    check(f"email {bad!r} refused", not _validate_email(bad))
from app.routers import feedback as feedback_router  # noqa: E402
check("the feedback form checks email with the same rule as sign-up",
      feedback_router._validate_email is _validate_email)

print()
if failures:
    print(f"{len(failures)} FAILED")
    sys.exit(1)
print("All search and email apostrophe checks passed")
