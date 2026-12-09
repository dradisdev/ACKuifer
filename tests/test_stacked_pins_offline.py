"""F-7 offline test: results at the same spot share one pin and one popup.

Runs the map page's own functions (groupBySpot, makeMarker, buildPopupHtml) in node,
plus the F-7 feedback round: same-day wells, compact lines, popup height, admin-only IDs,
the homepage donut link and well labels.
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

check("no number badge on pins (operator 2026-12-03)", "spot-count" not in html and "badge.textContent" not in html)
check("an open popup highlights its spot's rows in the table",
      "popup.on('open', () => { openSpotIds = ids; markOpenSpot(); });" in render
      and "tr.classList.toggle('spot-open', openSpotIds.includes(tr.dataset.id));" in html
      and "markOpenSpot();" in render)

node = shutil.which("node")
if not node:
    print("SKIPPED behaviour checks: node is not installed")
else:
    def run(debug_admin=False):
        script = "\n".join([
            "const STATUS_COLORS = {'NON-DETECT': '#38a169', 'DETECT': '#ECC94B', 'HIGH-DETECT': '#dd6b20', 'HAZARD': '#e53e3e'};",
            "const SOURCE_LABELS = {laserfiche: 'Board of Health', massdep: 'MassDEP Source Discovery'};",
            "const MCL = 20.0; const REPORT_NOTE = 'NOTE'; const ABOVE_LIMIT = 'Above state limit';",
            f"const IS_ADMIN = {'true' if debug_admin else 'false'}; const DEBUG_MODE = true; let adminDebugMode = true;",
            js_function("isDebugActive"),
            re.search(r"^const STATUS_WORDS = .*?;$", html, re.M).group(0),
            # Tiny DOM stand-in, enough for makeShape/makeMarker.
            "const document = { createElement: () => ({ style: {}, children: [], className: '', textContent: '',"
            " appendChild(c) { this.children.push(c); } }) };",
            *(js_function(n) for n in ("makeShape", "makeMarker", "newestFirst", "groupBySpot", "formatValue",
                                       "formatDate", "spotStreet", "buildLineHtml", "buildPopupHtml")),
            "const R = (id, date, pfas, status, extra) => Object.assign({id, lat: 41.304445, lng: -69.97983,",
            " source: 'laserfiche', street_name: 'Sesachacha Road', neighborhood: 'Quidnet', sample_date: date,",
            " pfas6_sum: pfas, result_status: status, source_doc_url: 'https://example.org/' + id, well_label: null}, extra || {});",
            "const out = {};",
            # Sesachacha: an earlier High and a later Detect retest; feed order puts the earlier last.
            "const stacked = [R('retest', '2025-12-02', 19.1, 'DETECT'), R('first', '2025-10-28', 23.7, 'HIGH-DETECT'),",
            " R('alone', '2026-05-12', 0, 'NON-DETECT', {lat: 41.304678, lng: -69.98115})];",
            "const spots = groupBySpot(stacked); out.spotCount = spots.length;",
            "const s = spots.find(x => x.length === 2); out.order = s.map(r => r.id);",
            "const pin = makeMarker(s); out.pinColor = pin.style.cssText; out.pinChildren = pin.children.length;",
            "out.popup = buildPopupHtml(s);",
            "const one = spots.find(x => x.length === 1);",
            "out.lonePopup = buildPopupHtml(one);",
            "const filtered = groupBySpot(stacked.filter(r => r.result_status !== 'DETECT'));",
            "out.filteredSizes = filtered.map(x => x.length);",
            "out.filteredPinColor = makeMarker(filtered.find(x => x[0].id === 'first')).style.cssText;",
            # Squam Road: three wells sampled the same day (two named in the report).
            "const S = (id, label, pfas, status) => R(id, '2026-06-09', pfas, status, {street_name: 'Squam Road', well_label: label, lat: 41.33, lng: -69.98});",
            "const squam = groupBySpot([S('w3', 'Well #3', 0, 'NON-DETECT'), S('w2', 'Well #2', 0, 'NON-DETECT'), S('w0', null, 0, 'NON-DETECT')])[0];",
            "out.squam = buildPopupHtml(squam);",
            # Wells on the newest date: the highest sets the pin; an older date is history.
            "const mixedWells = groupBySpot([S('a', 'Well #1', 5, 'DETECT'), S('b', 'Well #2', 30, 'HIGH-DETECT'),",
            " R('old', '2024-01-01', 95, 'HAZARD', {street_name: 'Squam Road', lat: 41.33, lng: -69.98})])[0];",
            "out.mixedWellsOrder = mixedWells.map(r => r.id); out.mixedWellsPin = makeMarker(mixedWells).style.cssText;",
            "out.mixedWellsPopup = buildPopupHtml(mixedWells);",
            # MassDEP influent/effluent: samples, not wells; a bracketed well name leaves the street heading.
            "const M = (id, label, pfas, st) => R(id, '2025-12-16', pfas, st, {source: 'massdep', street_name: 'Fulling Mill Road', well_label: label, lat: 41.2, lng: -70.0});",
            "out.sd = buildPopupHtml(groupBySpot([M('i', 'Before treatment', 161.95, 'HAZARD'), M('e', 'After treatment', 80, 'HIGH-DETECT')])[0]);",
            "out.paren = buildPopupHtml([R('g', '2025-09-23', 2.27, 'DETECT', {street_name: 'Fulling Mill Road (Garage Well)', well_label: 'Garage Well'})]);",
            "const undated = groupBySpot([R('nodate', null, 1, 'DETECT', {street_name: 'A Road'}),",
            " R('dated', '2024-01-01', 1, 'DETECT', {street_name: 'B Road', source_doc_url: null})]);",
            "out.undatedOrder = undated[0].map(r => r.id); out.undatedPopup = buildPopupHtml(undated[0]);",
            "console.log(JSON.stringify(out));",
        ])
        res = subprocess.run([node, "-e", script], capture_output=True, text=True, timeout=60)
        check(f"node ran the map functions (admin={debug_admin})", res.returncode == 0, res.stderr[-500:])
        return json.loads(res.stdout) if res.returncode == 0 else {}

    out = run()
    pop = out.get("popup", "")
    check("two results at one spot make one pin; a lone result its own", out.get("spotCount") == 2, out.get("spotCount"))
    check("newest first (retest before the earlier result)", out.get("order") == ["retest", "first"], out.get("order"))
    check("the pin takes the newest result's colour (Detect yellow)", "#ECC94B" in out.get("pinColor", ""), out.get("pinColor"))
    check("the pin has no count badge", out.get("pinChildren") == 0, out.get("pinChildren"))
    check("Sesachacha: one line each, newest first, as a history (no same-day heading)",
          pop.count('class="pp-line"') == 2 and pop.find("19.1 ppt") < pop.find("23.7 ppt") and "Same day" not in pop, pop)
    check("each line has value, status, date and report link",
          "Detect" in pop and "Dec 2, 2025" in pop and '<span class="pp-mcl">Above state limit</span>' in pop and "High" not in pop and pop.count(">Report</a>") == 2, pop)
    check("two lines per result: dot, value, status; then date and Report link in grey (operator 2026-12-03)",
          re.search(r'<div class="pp-main"><span class="dot"[^>]*></span><span class="popup-value">19\.1 ppt</span> Detect</div>\s*'
                    r'<div class="pp-meta">Dec 2, 2025 · <a [^>]*>Report</a></div>', pop) is not None, pop)
    check("plain language: no 'MCL' in the popup text", "MCL" not in re.sub(r'class="pp-mcl"', '', pop), pop)
    check("the street and source are shown once", pop.count("Sesachacha Road") == 1 and pop.count("Board of Health") == 1)
    check("the Public record line appears once, after the list",
          pop.count('class="report-note"') == 1 and pop.rfind(">Report</a>") < pop.find('class="report-note"'))
    check("no ID lines for a visitor (even with the debug flags set)", "popup-debug" not in pop)
    lone = out.get("lonePopup", "")
    check("a single result: no same-day heading, one note",
          "Same day" not in lone and lone.count('class="report-note"') == 1
          and "Non-detect" in lone)
    check("filters apply first: with Detect hidden, the spot shows only the earlier result",
          sorted(out.get("filteredSizes", [])) == [1, 1] and "#dd6b20" in out.get("filteredPinColor", ""),
          out.get("filteredSizes"))
    sq = out.get("squam", "")
    check("Squam Road: same-day results shown as 3 separate wells",
          "Same day, 3 separate wells:" in sq and sq.count('class="pp-line"') == 3, sq)
    check("Squam Road: wells named from the report where available",
          "Well #2" in sq and "Well #3" in sq and sq.count("Jun 9, 2026") == 3)
    check("newest date first, highest well first within it; the highest sets the pin",
          out.get("mixedWellsOrder") == ["b", "a", "old"] and "#dd6b20" in out.get("mixedWellsPin", ""),
          out.get("mixedWellsOrder"))
    mw = out.get("mixedWellsPopup", "")
    check("an older date after the wells reads as history",
          "Same day, 2 separate wells:" in mw and mw.find("Same day") < mw.find("Jan 1, 2024"))
    sd = out.get("sd", "")
    check("Hazard is just red 'Hazard' (operator 2026-12-03)",
          '<span class="pp-mcl">Hazard</span>' in sd and "Hazard ·" not in sd and sd.count("Above state limit") == 1, sd)
    check("Hummock-style High is 'Above state limit'", '<span class="pp-mcl">Above state limit</span>' in sd, sd)
    check("MassDEP same-day results are samples, not wells",
          "Same day, 2 separate samples:" in sd and "Before treatment" in sd and "After treatment" in sd, sd)
    par = out.get("paren", "")
    check("a bracketed well name moves from the heading to the line",
          "<strong>Fulling Mill Road</strong>" in par and "Garage Well" in par and "(Garage Well)" not in par, par)
    check("an undated result goes last", out.get("undatedOrder") == ["dated", "nodate"], out.get("undatedOrder"))
    ud = out.get("undatedPopup", "")
    check("different streets at one spot each show their own",
          "A Road" in ud and "B Road" in ud and ud.count(">Report</a>") == 1 and ud.count('class="report-note"') == 1)
    check("ID lines only for a logged-in admin", "popup-debug" in run(debug_admin=True).get("popup", ""))

# Same-day group has no indent: every result lines up on one left edge.
check("same-day wells are not indented", ".pp-wells {" not in html and "border-left: 2px solid #e2e8f0" not in html)
check("the table uses the same plain-language label",
      "${aboveMCL ? ' ' + ABOVE_LIMIT : ''}</td>" in html and "Above MCL" not in html
      and "const ABOVE_LIMIT = {{ above_limit_label | default('Above state limit') | tojson }};" in html)

# Admin-only ID lines: a logged-out visitor's page says so, whatever the browser remembers.
check("the remembered ID toggle is ignored unless logged in as admin",
      "let adminDebugMode = IS_ADMIN && localStorage.getItem('ackuifer_admin_debug') === 'true';" in html
      and "return IS_ADMIN && (DEBUG_MODE || adminDebugMode);" in js_function("isDebugActive"))
sys.path.insert(0, str(ROOT))
import os  # noqa: E402
os.environ.setdefault("DATABASE_URL", "postgresql://offline:offline@127.0.0.1:1/offline")
from fastapi.testclient import TestClient  # noqa: E402
from app.main import app  # noqa: E402
page = TestClient(app).get("/map?debug=1").text
check("the label reaches the map page from config", 'const ABOVE_LIMIT = "Above state limit";' in page)
check("logged out, /map?debug=1 has no admin or debug flag on",
      "const IS_ADMIN = false;" in page and "const DEBUG_MODE = false;" in page)

# Tall popups fit: capped at half the map's height and scrolling inside.
check("popup capped at half the map's height, scrolling inside",
      ".mapboxgl-popup-content { max-height: var(--popup-max-h, 45vh); overflow-y: auto; }" in html
      and "Math.floor(el.clientHeight / 2) - 24" in html and "map.on('resize', setPopupMaxHeight);" in html)

# Homepage donut opens the map on its area; the map accepts only a box near Nantucket.
home = (ROOT / "app/templates/index.html").read_text()
check("homepage donut links to /map#area=...",
      "'/map#area=' + best.bounds.join(',')" in home and "getClusterLeaves(p.cluster_id, Infinity, 0" in home)
check("map reads #area= only as four numbers near Nantucket",
      "x > -70.5 && x < -69.7" in html and "y > 41.1 && y < 41.5" in html and "map.fitBounds(_area," in html)

# Well labels: from the report, never a house number.
from app.geo.street_names import well_label  # noqa: E402
for raw, src, want in (("#3 32 Squam Road", "laserfiche", "Well #3"), ("Squam Road", "laserfiche", None),
                       ("Fulling Mill Road (Garage Well)", "laserfiche", "Garage Well"),
                       ("Camp Richard - well 1", "laserfiche", "Well 1"), ("Polpis Road (A)", "laserfiche", "Well A"),
                       ("12 Main St (14 Main St)", "laserfiche", None), ("Main St - 14 Orange", "laserfiche", None),
                       ("4 FULLING MILL_INF (drinking_water)", "massdep", "Before treatment"),
                       ("4 FULLING MILL_EFF", "massdep", "After treatment"),
                       ("4 TOMS WAY-C-3 (drinking_water)", "massdep", "Sample C-3"),
                       ("12 TOM'S WAY_C_2", "massdep", "Sample C-2"), ("12 TOM'S WAY", "massdep", None),
                       ("12 TOMS WAY_2", "massdep", None), ("12 TOMS WAY-3", "massdep", None),
                       ("12 TOMS WAY-R_2", "massdep", "Sample R-2"),
                       ("VDT-4FG-1 (groundwater)", "massdep", "Sample VDT-4FG-1"), ("8 TOOMBS", "massdep", None),
                       ("Old South Road, Nantucket, MA", "massdep", None), ("12 1/2 RIDGE LANE", "massdep", None)):
    check(f"well label {raw!r} -> {want!r}", well_label(raw, src) == want, well_label(raw, src))
# About PFAS links (operator 2026-12-03): under the homepage legend, and in the map top bar.
client = TestClient(app)
home_page, map_page = client.get("/").text, client.get("/map").text
check("homepage legend links to About PFAS",
      '<p class="legend-link"><a href="/pfas-info">What do these colors mean? Learn about PFAS</a></p>' in home_page)
check("map top bar has About PFAS next to Get alerts and Home",
      re.search(r'id="get-alerts-link">Get alerts</a>\s*<a href="/pfas-info">About PFAS</a>\s*<a href="/">Home</a>', map_page)
      is not None)
# Pin shapes explained (operator 2026-12-03): grey triangle and square in the filters and note bar.
check("filter bar shows the grey shapes by each source",
      '<span class="sym sym-tri" aria-hidden="true"></span> Board of Health</label>' in map_page
      and '<span class="sym sym-sq" aria-hidden="true"></span> Source Discovery</label>' in map_page)
check("note bar: triangle then Board of Health, square then MassDEP, in the approved words",
      re.search(r'sym-tri" aria-hidden="true"></span> Board of Health results reflect voluntary and pre-sale residential well tests\.\s*'
                r'<span class="sym sym-sq" aria-hidden="true"></span> MassDEP Source Discovery results reflect a targeted contamination investigation\s*'
                r'and are not representative of typical residential well conditions\.', map_page) is not None)
check("note bar: Privacy and Terms on their own line after the MassDEP sentence",
      re.search(r'typical residential well conditions\.\s*<div class="note-links"><a href="/privacy"[^>]*>Privacy</a> &middot; <a href="/terms"[^>]*>Terms</a></div>', map_page)
      is not None)
check("symbols are neutral grey", ".sym-tri { width: 0; height: 0; border-left: 5px solid transparent; border-right: 5px solid transparent; border-bottom: 10px solid #718096; }" in html
      and ".sym-sq { width: 9px; height: 9px; background: #718096;" in html)
api_src = (ROOT / "app/routers/api.py").read_text()
check("feed carries the well label for both sources",
      '"well_label": well_label(r.street_name, "laserfiche")' in api_src
      and '"well_label": well_label(r.sample_location, "massdep")' in api_src)

print()
if failures:
    print(f"{failures} FAILED")
    sys.exit(1)
print("All stacked-pin checks passed")
