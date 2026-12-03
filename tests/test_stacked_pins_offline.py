"""F-7 offline test: results at the same spot share one pin and one popup.

Runs the map page's own functions (groupBySpot, makeMarker, buildPopupHtml) in node,
on a stacked spot like the staging Sesachacha Road case (an earlier High result and a
later Detect retest at identical coordinates). Without node, the behaviour checks are
reported as SKIPPED (not passed) and only the static checks run.
Run: python3 tests/test_stacked_pins_offline.py
"""
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
html = (ROOT / "app/templates/map.html").read_text()

failures = 0


def check(name, cond, detail=""):
    global failures
    print(("PASS " if cond else "FAIL ") + name + ("" if cond else f"  {detail}"))
    if not cond:
        failures += 1


def js_function(name):
    m = re.search(rf"^function {name}\(.*?^\}}$", html, re.M | re.S)
    if not m:
        raise SystemExit(f"FAIL map.html has no function {name}")
    return m.group(0)


# Static: one pin per spot, every result in the spot reachable from the table.
render = js_function("renderMarkers")
check("renderMarkers groups the shown results by spot", "groupBySpot(filtered).forEach(spot =>" in render)
check("each result's table row opens its spot's popup", "spot.forEach(r => markerMap.set(r.id, marker))" in render)

css = re.search(r"\.spot-pin \{([^}]*)\}", html)
check("the spot pin leaves positioning to Mapbox (no position: relative)",
      css is not None and "position" not in css.group(1), css and css.group(1))

node = shutil.which("node")
if not node:
    print("SKIPPED behaviour checks: node is not installed")
else:
    script = "\n".join([
        "const STATUS_COLORS = {'NON-DETECT': '#38a169', 'DETECT': '#ECC94B', 'HIGH-DETECT': '#dd6b20', 'HAZARD': '#e53e3e'};",
        "const SOURCE_LABELS = {laserfiche: 'Board of Health', massdep: 'MassDEP Source Discovery'};",
        "const MCL = 20.0; const REPORT_NOTE = 'NOTE';",
        "function isDebugActive() { return false; }",
        # Tiny DOM stand-in, enough for makeShape/makeMarker.
        "const document = { createElement: () => ({ style: {}, children: [], className: '', textContent: '',"
        " appendChild(c) { this.children.push(c); } }) };",
        *(js_function(n) for n in ("makeShape", "makeMarker", "newestFirst", "groupBySpot", "formatValue",
                                   "formatDate", "buildEntryHtml", "buildPopupHtml")),
        "const R = (id, date, pfas, status, extra) => Object.assign({id, lat: 41.304445, lng: -69.97983,",
        " source: 'laserfiche', street_name: 'Sesachacha Road', neighborhood: 'Quidnet', sample_date: date,",
        " pfas6_sum: pfas, result_status: status, source_doc_url: 'https://example.org/' + id}, extra || {});",
        "const out = {};",
        # Feed order puts the earlier result last (it used to be drawn on top).
        "const stacked = [R('retest', '2025-12-02', 19.1, 'DETECT'), R('first', '2025-10-28', 23.7, 'HIGH-DETECT'),",
        " R('alone', '2026-05-12', 0, 'NON-DETECT', {lat: 41.304678, lng: -69.98115})];",
        "const spots = groupBySpot(stacked);",
        "out.spotCount = spots.length;",
        "const s = spots.find(x => x.length === 2);",
        "out.order = s.map(r => r.id);",
        "const pin = makeMarker(s);",
        "out.pinColor = pin.children[0].style.cssText; out.badge = pin.children[1].textContent;",
        "out.popup = buildPopupHtml(s);",
        "const one = spots.find(x => x.length === 1);",
        "const lone = makeMarker(one); out.loneHasBadge = (lone.children || []).length > 0;",
        "out.lonePopup = buildPopupHtml(one);",
        # Filters: with Detect hidden, only the earlier High result is shown at the spot.
        "const filtered = groupBySpot(stacked.filter(r => r.result_status !== 'DETECT'));",
        "out.filteredSizes = filtered.map(x => x.length);",
        "out.filteredPinColor = makeMarker(filtered.find(x => x[0].id === 'first')).style.cssText;",
        # Undated results sort last; different streets each show their own.
        "const mixed = groupBySpot([R('nodate', null, 1, 'DETECT', {street_name: 'A Road'}),",
        " R('dated', '2024-01-01', 1, 'DETECT', {street_name: 'B Road', source_doc_url: null})]);",
        "out.mixedOrder = mixed[0].map(r => r.id); out.mixedPopup = buildPopupHtml(mixed[0]);",
        "console.log(JSON.stringify(out));",
    ])
    res = subprocess.run([node, "-e", script], capture_output=True, text=True, timeout=60)
    check("node ran the map functions", res.returncode == 0, res.stderr[-500:])
    out = json.loads(res.stdout) if res.returncode == 0 else {}
    pop = out.get("popup", "")
    check("two results at one spot make one pin; a lone result its own", out.get("spotCount") == 2, out.get("spotCount"))
    check("newest first (retest before the earlier result)", out.get("order") == ["retest", "first"], out.get("order"))
    check("the pin takes the newest result's colour (Detect yellow)", "#ECC94B" in out.get("pinColor", ""), out.get("pinColor"))
    check("the pin shows a count of 2", out.get("badge") == 2, out.get("badge"))
    check("the popup lists both, newest first",
          pop.find("19.1 ppt") != -1 and pop.find("19.1 ppt") < pop.find("23.7 ppt"), pop)
    check("the popup says how many results are here", "2 results here, newest first" in pop)
    check("the street is shown once", pop.count("Sesachacha Road") == 1)
    check("each result keeps its own report link", pop.count("View report</a>") == 2)
    check("the Public record line appears once, after the list",
          pop.count('class="report-note"') == 1 and pop.rfind("View report") < pop.find('class="report-note"'))
    check("Above MCL still marks the earlier result", pop.count("Above MCL") == 1)
    lone = out.get("lonePopup", "")
    check("a single result: no count, no badge, one note",
          not out.get("loneHasBadge") and "results here" not in lone and lone.count('class="report-note"') == 1
          and "Non-detect" in lone)
    check("filters apply first: with Detect hidden, the spot shows only the earlier result",
          sorted(out.get("filteredSizes", [])) == [1, 1] and "#dd6b20" in out.get("filteredPinColor", ""),
          out.get("filteredSizes"))
    mixed = out.get("mixedPopup", "")
    check("an undated result goes last", out.get("mixedOrder") == ["dated", "nodate"], out.get("mixedOrder"))
    check("different streets at one spot each show their own",
          "A Road" in mixed and "B Road" in mixed and mixed.count("View report") == 1
          and mixed.count('class="report-note"') == 1)

print()
if failures:
    print(f"{failures} FAILED")
    sys.exit(1)
print("All stacked-pin checks passed")
