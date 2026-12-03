"""Offline test of D-10: certified totals, full-page reading, held reports. No network, no database server.

All report text is made up; it only copies the shape of each lab layout.
  1. each layout publishes the total the lab printed, never a sum of compounds
  2. anything unclear is held: no total, two totals, lab package, ND beside a real detection
  3. every page the viewer shows is read; a short read holds the report
  4. a held report is stored without a result, announced once, entered by hand
  Also: the trace flag behind the map note, and the review sum that leaves out trace values
Run: python3 tests/test_certified_total_offline.py
"""
import logging
import os
import sys
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DATABASE_URL", "postgresql://offline:offline@localhost:1/offline")

from fastapi.testclient import TestClient  # noqa: E402
from playwright.sync_api import sync_playwright  # noqa: E402
from sqlalchemy import create_engine  # noqa: E402
from sqlalchemy.orm import sessionmaker  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

from app import held_reports  # noqa: E402
from app.config import settings  # noqa: E402
from app.database import Base, get_db  # noqa: E402
from app.models.results import PfasResult  # noqa: E402
from app.models.scraper import SeenDocument  # noqa: E402
from app.notifications import email  # noqa: E402
from app.scrapers import laserfiche as lf  # noqa: E402
from app.scrapers import report_totals as rt  # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(f"{'PASS' if ok else 'FAIL'}: {name}" + ("" if ok else f"  {detail}"))
    if not ok:
        failures.append(name)


def barnstable(total, pfoa="ND", qualifier=""):
    return (
        "Barnstable County Health Laboratory\nCollection Address:12 Example Road, Nantucket, MA\n"
        f"{pfoa}{qualifier} ng/L 2.00 0.653 1PERFLUOROOCTANOIC ACID-PFOA\n"
        f"{total} ng/L 2.00 0.653 1PFAS6\n"
    )


STAR = (
    "PERFLUOROOCTANESULFONIC ACID-PFOS * [1]2.42 2.00 PERFLUOROOCTANOIC ACID-PFOA * [1]3.32 2.00\n"
    "PFAS6 * [1]5.74 20 2.00 PERFLUOROBUTANESULFONIC ACID-PFBS * [1]1.78 2.00\n"
)


def dep_form(total, pfos="ND", qualifier=""):
    return (
        "Massachusetts Department of Environmental Protection - Drinking Water Program\n"
        f"1763-23-1 (PFOS) Perfluorooctane Sulfonic Acid {qualifier} 0.575 2.00{pfos}\n"
        "PFAS6 (sum of PFOS, PFOA, PFHxS, PFNA, PFHpA and PFDA; only include\n"
        "Results at or above the MRL; do not include estimated Results as described by\n"
        f"a Result Qualifier in the next column)\n=20{total}\n"
    )


EUROFINS_DEP = (
    "Drinking Water Program\n"
    "1.2 0.51Perfluorooctane Sulfonic Acid (PFOS)1763-23-1 J 1.9-\n"
    "2.0 0.48Perfluorooctanoic Acid (PFOA)335-67-1 1.9-\n"
    "8.1 0.43Perfluorohexane Sulfonic Acid (PFHxS)355-46-4 1.9-\n"
    "ND 0.47Perfluorononanoic Acid (PFNA)375-95-1 1.9-\n"
    "(sum of PFOS, PFOA, PFHxS, PFNA, PFHpA and PFDA; only include\n"
    "described by a Result Qualifier in the next column)\nPFAS6\n2010.1 ----=\n"
)

EUROFINS = (
    "Eurofins Eaton Analytical\nAnalyte Result Qualifier Unit Dil Fac D Method Prep Type\n"
    "Perfluorooctanoic acid (PFOA)1.9 ng/L0.48 Total/NA14.1 537.1\n"
    "Perfluorohexanesulfonic acid (PFHxS)1.9 ng/L0.42 Total/NA10.57 J 537.1\n"
    "PFAS Total 2.00 ng/L0.500 Total/NA14.10 PFAS6\n"
    "1.9 0.42 ng/L 04/04/24 05:52 04/05/24 04:48 10.57 JPerfluorohexanesulfonic acid\n(PFHxS)\n"
    "Method: EPA PFAS6 - PFAS6\n4.10 2.00 0.500 ng/L 04/05/24 04:48 1\nPFAS Total\n"
)


def parse(text):
    r = lf._parse_report_text(text)
    return r["pfas6"], r["hold_reason"], r


# 1. layouts
for name, text, expected in [
    ("Barnstable number", barnstable("2.68", "2.68"), 2.68),
    ("Barnstable ND", barnstable("ND"), 0.0),
    ("Barnstable ND with a J value stays ND", barnstable("ND", "1.64", " J"), 0.0),
    ("Barnstable footnote layout", STAR, 5.74),
    ("DEP form number", dep_form("43.0", "43.0"), 43.0),
    ("DEP form ND with a J value stays ND", dep_form("ND", "0.596", "J"), 0.0),
    ("Eurofins DEP form", EUROFINS_DEP, 10.1),
    ("Eurofins analytical", EUROFINS, 4.10),
    ("same total printed on two pages", barnstable("2.68", "2.68") * 2, 2.68),
]:
    total, reason, _ = parse(text)
    check(f"total: {name}", total == expected and reason is None, f"got {total} {reason}")

compounds = parse(EUROFINS)[2]["compounds"]
check("Eurofins compounds are results, not detection limits",
      (compounds["PFOA"], compounds["PFHxS"], compounds["PFNA"]) == (4.1, 0.57, 0.0), str(compounds))
compounds = parse(EUROFINS_DEP)[2]["compounds"]
check("Eurofins DEP form compounds", (compounds["PFOA"], compounds["PFHxS"], compounds["PFNA"]) == (2.0, 8.1, 0.0), str(compounds))
compounds = parse(STAR)[2]["compounds"]
check("footnote layout compounds", (compounds["PFOS"], compounds["PFOA"]) == (2.42, 3.32), str(compounds))

# 2. held
for name, text, reason in [
    ("no total line", "PERFLUOROOCTANOIC ACID-PFOA\n9.41 ng/L\n", rt.HOLD_NO_TOTAL),
    ("compounds but no total are never summed", "5.00 ng/L 2.00 0.6 1PERFLUOROOCTANOIC ACID-PFOA\n", rt.HOLD_NO_TOTAL),
    ("two different totals", barnstable("ND") + barnstable("9.22", "9.22"), rt.HOLD_CONFLICT),
    ("lab package", barnstable("ND") + "PFAS results are on page 6 of the attached report.\n", rt.HOLD_PACKAGED),
    ("NEC package table", "PFAS6(Sum of PFAS Regulated Contaminants at or above the MRL)\n", rt.HOLD_PACKAGED),
    ("ND beside a detection", barnstable("ND", "9.10"), rt.HOLD_ND_CONTRADICTED),
    ("Eurofins total not confirmed by the sample section", EUROFINS.replace("4.10 2.00 0.500", "1.00 2.00 0.500"), rt.HOLD_NO_TOTAL),
]:
    total, got, _ = parse(text)
    check(f"held: {name}", total is None and (got or "").startswith(reason), f"got {total} {got}")


# 2b. trace flag (drives the map's "Trace amounts below the reporting limit." note)
PFBS_J = "0.894 J ng/L 2.00 0.602 1PERFLUOROBUTANESULFONIC ACID-PFBS\n"
for name, text, expected in [
    ("Barnstable ND with a PFAS6 J value", barnstable("ND", "1.64", " J"), True),
    ("DEP form ND with a PFAS6 J value", dep_form("ND", "0.596", "J"), True),
    ("plain ND", barnstable("ND"), False),
    ("ND with a J value only outside PFAS6", barnstable("ND") + PFBS_J, False),
    ("a detected total", barnstable("2.68", "2.68"), False),
]:
    got = parse(text)[2]["j_qualifier_present"]
    check(f"trace flag: {name}", got is expected, f"got {got}")

from decimal import Decimal  # noqa: E402
check("review sum leaves out trace values, as the lab does",
      rt.reportable_sum([Decimal("2.5"), 1.2, None, 0, "2.0"]) == Decimal("4.5"))
ADMIN_SRC = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "app", "routers", "admin.py")
check("/admin discrepancy queue uses the review sum", "reportable_sum(" in open(ADMIN_SRC).read())


# 3. page reading, with a local page standing in for the portal viewer
def viewer(pages, show_count=True):
    count = f"<div>/ {len(pages)}</div>" if show_count else ""
    return f"""<!doctype html><body><div>toolbar</div>{count}<button aria-label="Next page">v</button>
<pre id="t"></pre><script>const P={pages!r};let i=0;const t=document.getElementById('t');t.textContent=P[0];
document.querySelector('button').onclick=()=>{{if(i<P.length-1){{i++;t.textContent=P[i];}}}};</script></body>"""


settings.laserfiche_report_page_wait_ms = 20
with sync_playwright() as p:
    browser = p.chromium.launch()
    page = browser.new_page()

    def read(html):
        page.set_content(html)
        return lf._collect_pages(page, page.inner_text("body"))

    text, why = read(viewer(["cover sheet", "glossary", "results on page three"]))
    check("pages: all read without a 'Page N of M' in the document", why is None and "page three" in text, str(why))
    _, why = read(viewer(["a", "b"], show_count=False))
    check("pages: no page count holds the report", why is not None)
    _, why = read(viewer(["a", "b", "c"]).replace('aria-label="Next page"', 'aria-label="other"'))
    check("pages: a short read holds the report", why == "only 1 of 3 pages could be read", str(why))
    settings.laserfiche_report_max_pages = 2
    _, why = read(viewer(["a", "b", "c"]))
    check("pages: over the page limit holds the report", why is not None and "limit" in why, str(why))
    browser.close()

# 4. hold, alert, enter by hand
engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
Base.metadata.create_all(engine, tables=[PfasResult.__table__, SeenDocument.__table__])
Session = sessionmaker(bind=engine)
lf.SessionLocal = Session

stats = {"skipped_seen": 0, "new_docs_found": 0, "new_docs_parsed": 0, "parse_errors": 0, "errors": [], "held_reports": 0,
         "failed_folders": []}
real_parse = lf._parse_report


def ingest(doc_id, outcome):
    def fake(page, _doc_id):
        if isinstance(outcome, Exception):
            raise outcome
        return lf._parse_report_text(outcome)
    lf._parse_report = fake
    lf._process_document(None, stats, {"id": doc_id, "name": "PFAS_Sampling_20250102"}, "21", "21 80")
    lf._parse_report = real_parse


ingest("111", "nothing readable here")
ingest("222", TimeoutError("slow"))
ingest("333", lf.ReportBlocked("bot check"))
with Session() as db:
    held = {h["doc_id"]: h for h in held_reports.list_held(db)}
    check("held reports publish nothing", db.query(PfasResult).count() == 0)
    check("unreadable and failed reports are both queued", set(held) == {"111", "222"}, str(set(held)))
    check("held details keep parcel and sample date",
          held["111"]["map_number"] == "21" and held["111"]["sample_date"] == "2025-01-02", str(held["111"]))
    check("a bot-checked report is forgotten, to be read next run", db.get(SeenDocument, "333") is None)
    check("held reports are counted", stats["held_reports"] == 2)
    check("a bot-checked report makes the run degraded", lf._final_status({**stats, "short_folders": []}, None)[0] == "degraded")

sent = []
email.send_held_reports_alert = lambda items: False
with Session() as db:
    held_reports.send_held_alert(db)
email.send_held_reports_alert = lambda items: sent.append(items) or True
_alert_logs = []


class _AlertLogs(logging.Handler):
    def emit(self, record):
        _alert_logs.append(record.getMessage())


held_reports.logger.addHandler(_AlertLogs())
held_reports.logger.setLevel(logging.INFO)
with Session() as db:
    first, second = held_reports.send_held_alert(db), held_reports.send_held_alert(db)
held_reports.logger.handlers.clear()
check("a failed alert is retried, a sent one isn't repeated", (first, second, len(sent)) == (2, 0, 1), f"{first} {second}")
check("the log says the alert was sent, with the count",
      any(m.startswith("Held-report alert sent for 2 report(s)") for m in _alert_logs), str(_alert_logs))
check("the log says when there is nothing new to send",
      any(m.startswith("Held-report alert: nothing new to send (2 held") for m in _alert_logs), str(_alert_logs))

for raw, expected in [("ND", 0.0), (" nd ", 0.0), ("32.5", 32.5), ("-1", None), ("abc", None), ("inf", None), ("nan", None)]:
    check(f"typed total {raw!r}", held_reports.parse_total(raw) == expected, str(held_reports.parse_total(raw)))

from app.main import app  # noqa: E402
from app.routers import admin  # noqa: E402


def _db():
    with Session() as db:
        yield db


app.dependency_overrides[get_db] = _db
client = TestClient(app)
r = client.post("/admin/held/publish", data={"doc_id": "111", "total": "1"}, follow_redirects=False)
with Session() as db:
    check("publishing needs an admin login",
          r.headers["location"] == "/admin/login" and db.query(PfasResult).count() == 0)

r = client.post("/admin/held/review", data={"doc_id": "111", "total": "1"}, follow_redirects=False)
check("reviewing needs an admin login", r.headers["location"] == "/admin/login")

admin._is_authenticated = lambda request: True
r = client.post("/admin/held/review", data={"doc_id": "111", "total": "lots"}, follow_redirects=False)
check("a bad total is refused", "msg=held-invalid" in r.headers["location"], r.headers["location"])
r = client.post("/admin/held/review", data={"doc_id": "111", "total": "5", "sample_date": "2999-01-01"},
                follow_redirects=False)
check("a sample date after today is refused", "msg=held-future-date" in r.headers["location"], r.headers["location"])
ENTRY = {"doc_id": "111", "total": "32.5", "sample_date": "2025-01-02", "street_name": "12 Example Rd", "trace": "true"}
r = client.post("/admin/held/review", data=ENTRY, follow_redirects=False)
page = r.text
with Session() as db:
    check("review saves nothing", db.query(PfasResult).count() == 0 and len(held_reports.list_held(db)) == 2)
check("review shows the total, status and date as they will be saved",
      r.status_code == 200 and "32.5 ppt" in page and "HIGH-DETECT" in page and "January 2, 2025" in page, page[:200])
check("review shows the street without the house number", "Example Road" in page and "12 Example" not in page.split("<table>")[1].split("</table>")[0])
check("review warns above the MCL and that Trace is dropped", "above the MCL" in page and "will not be saved" in page)
check("review's Publish button posts the same values, confirmed",
      'name="confirmed" value="yes"' in page and 'name="total" value="32.5"' in page and 'value="12 Example Rd"' in page)
r = client.post("/admin/held/publish", data=ENTRY, follow_redirects=False)
with Session() as db:
    check("publishing without the review step is refused",
          "msg=held-unconfirmed" in r.headers["location"] and db.query(PfasResult).count() == 0)
r = client.post("/admin/held/publish", data={**ENTRY, "confirmed": "yes"}, follow_redirects=False)
check("published from the review page", "msg=held-published" in r.headers["location"], r.headers["location"])
with Session() as db:
    row = db.query(PfasResult).filter_by(laserfiche_doc_id=111).one()
    check("entered result has the lab's total and status",
          (float(row.pfas6_sum), row.result_status, row.pass_fail) == (32.5, "HIGH-DETECT", "FAIL"),
          f"{row.pfas6_sum} {row.result_status}")
    check("house number is dropped", row.street_name == "Example Road", row.street_name)
    check("Trace is ignored on a total above ND", row.j_qualifier_present is False)
    check("entered result is not yet notified", row.notified_at is None and row.sample_date == date(2025, 1, 2))
    check("it leaves the queue", [h["doc_id"] for h in held_reports.list_held(db)] == ["222"])
r = client.post("/admin/held/publish", data={"doc_id": "111", "total": "1", "confirmed": "yes"}, follow_redirects=False)
check("it can't be published twice", "msg=held-not-held" in r.headers["location"])
client.post("/admin/held/dismiss", data={"doc_id": "222"}, follow_redirects=False)
with Session() as db:
    check("a dismissed report leaves the queue unpublished",
          held_reports.list_held(db) == [] and db.query(PfasResult).count() == 1)
with Session() as db:
    held_reports.hold_report(db, "555", rt.HOLD_PACKAGED, map_number="1", parcel_number="2")
    held_reports.publish_held(db, "555", 0.0, None, "Example Road", True)
    row = db.query(PfasResult).filter_by(laserfiche_doc_id=555).one()
    check("an ND entered with Trace carries the trace flag",
          (row.result_status, row.j_qualifier_present) == ("NON-DETECT", True), f"{row.result_status} {row.j_qualifier_present}")

page_html = admin.templates.env.get_template("admin.html")
with Session() as db:
    held_reports.hold_report(db, "444", "<b>reason</b>", map_number="1", parcel_number="2")
    rows = held_reports.list_held(db)
html = page_html.render(held_reports=rows, message=("ok", "Report 444 published."), lf_status={}, sd_status={}, lf_errors=[],
                        sd_errors=[], geocode_queue=[], discrepancy_queue=[], hood_counts=[], config_map={})
check("admin page lists held reports with an escaped reason",
      'value="444"' in html and "&lt;b&gt;reason" in html and "/admin/held/review" in html)

print("ALL PASS" if not failures else f"{len(failures)} FAILED")
sys.exit(1 if failures else 0)
