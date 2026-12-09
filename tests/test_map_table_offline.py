"""Offline check of the map's results table (F-5). Reads the template only.

Proves the row-click listener is registered once, outside renderMarkers(), which
runs again on every filter change.
Run: python3 tests/test_map_table_offline.py
"""
import re
import sys
from pathlib import Path

html = (Path(__file__).resolve().parent.parent / "app/templates/map.html").read_text()
body = re.search(r"^function renderMarkers\(\) \{\n(.*?)^\}$", html, re.M | re.S)
listener = "document.querySelector('#results-table tbody').addEventListener('click'"
failures = []


def check(name, ok):
    print(("PASS" if ok else "FAIL") + f": {name}")
    if not ok:
        failures.append(name)


check("found renderMarkers()", body is not None)
check("renderMarkers() adds no listener to the table",
      body is not None and "tbody.addEventListener" not in body.group(1)
      and listener not in body.group(1))
check("the row-click listener is registered exactly once", html.count(listener) == 1
      and "tbody.addEventListener" not in html)

print("\nALL PASS" if not failures else f"\nFAILED: {len(failures)}")
sys.exit(1 if failures else 0)
