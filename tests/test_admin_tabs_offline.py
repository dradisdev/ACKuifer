"""Offline test of F-6: /admin in tabs, every queue can be cleared, every action says what happened.

No network, no database server (SQLite in memory). All records are made up.
  1. the page has five tabs; To do counts held reports, discrepancies, geocode items and parse errors
  2. every item in every queue can be cleared from the page, so the count reaches zero
  3. every action redirects with a message; bad input gets an error message, not a crash
  4. hidden records are listed with an Unhide button
  5. at phone width there is no sideways scroll, and the tabs switch by link
Run: python3 tests/test_admin_tabs_offline.py
"""
import os
import sys
import uuid
from datetime import date
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DATABASE_URL", "postgresql://offline:offline@localhost:1/offline")

from fastapi.testclient import TestClient  # noqa: E402
from playwright.sync_api import sync_playwright  # noqa: E402
from sqlalchemy import create_engine  # noqa: E402
from sqlalchemy.orm import sessionmaker  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

from app import held_reports  # noqa: E402
from app.config import DISCREPANCY_ACCEPTED_KEY_PREFIX  # noqa: E402
from app.database import Base, get_db  # noqa: E402
from app.geo import neighborhood  # noqa: E402
from app.models.feedback import Feedback  # noqa: E402
from app.models.results import PfasResult, SourceDiscoveryResult  # noqa: E402
from app.models.scraper import ScrapeRun, SeenDocument  # noqa: E402
from app.models.site_config import SiteConfig  # noqa: E402
from app.models.users import Subscription, User  # noqa: E402
from app.monitoring import health  # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(f"{'PASS' if ok else 'FAIL'}: {name}" + ("" if ok else f"  {detail}"))
    if not ok:
        failures.append(name)


engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
Base.metadata.create_all(engine, tables=[t.__table__ for t in (
    PfasResult, SourceDiscoveryResult, SeenDocument, ScrapeRun, SiteConfig, User, Subscription, Feedback)])
Session = sessionmaker(bind=engine)

# The crawler health check and its alert email are tested elsewhere.
health.compute_scraper_status = lambda db, source, now=None: {"healthy": True, "currently_running": None}
health.check_and_alert = lambda db, statuses, now=None: None
neighborhood.lookup_neighborhood = lambda lat, lng: "Quidnet"

A, B = uuid.uuid4(), uuid.uuid4()
with Session() as db:
    db.add_all([
        PfasResult(id=A, laserfiche_doc_id=901, map_number="1", parcel_number="2", neighborhood="Madaket",
                   street_name="Example Road", sample_date=date(2025, 1, 2), pfas6_sum=10, pfos=5,
                   result_status="DETECT", pass_fail="PASS"),
        PfasResult(id=B, laserfiche_doc_id=902, map_number="1", parcel_number="3", neighborhood="Madaket",
                   street_name="Sample Lane", sample_date=date(2025, 1, 3), pfas6_sum=0,
                   result_status="NON-DETECT", pass_fail="PASS", hidden=True),
        SourceDiscoveryResult(id=1, sample_location="MW-1", pfas6_sum=4, geocode_review_needed=True, hidden=False),
        SourceDiscoveryResult(id=2, sample_location="MW-2", pfas6_sum=None, geocode_review_needed=True, hidden=False),
        SourceDiscoveryResult(id=3, sample_location="MW-3", pfas6_sum=7, hidden=True),
        SeenDocument(doc_key="800", source="laserfiche", parse_status="error", error_message="unreadable"),
        SeenDocument(doc_key="https://example.org/r.pdf", source="massdep", parse_status="error",
                     error_message="Download failed"),
    ])
    db.commit()
    held_reports.hold_report(db, "700", "no certified total", map_number="1", parcel_number="4")

from app.main import app  # noqa: E402
from app.routers import admin  # noqa: E402


def _db():
    with Session() as db:
        yield db


app.dependency_overrides[get_db] = _db
client = TestClient(app)
redirects = []


def post(path, data):
    r = client.post(path, data=data, follow_redirects=False)
    loc = r.headers.get("location", "")
    redirects.append((path, loc))
    q = parse_qs(urlparse(loc).query)
    return q.get("msg", [""])[0], urlparse(loc).fragment, q.get("ref", [""])[0]


def todo_count(page):
    return page.split('data-tab="todo">To do <span class="tab-count')[1].split(">")[1].split("<")[0]


# --- login is still required ---
check("the dashboard needs a login", client.get("/admin", follow_redirects=False).headers["location"] == "/admin/login")
for path in ("/admin/parse-error", "/admin/discrepancy-accept"):
    r = client.post(path, data={"doc_key": "800", "action": "dismiss", "result_id": "1"}, follow_redirects=False)
    check(f"{path} needs a login", r.headers["location"] == "/admin/login")
admin._is_authenticated = lambda request: True

# --- 1. tabs and counts ---
page = client.get("/admin").text
for tab in ("todo", "status", "records", "subscribers", "settings"):
    check(f"tab {tab} has a link and a panel", f'href="#{tab}"' in page and f'class="tab-panel" id="{tab}"' in page)
check("To do counts all four queues (1 held + 1 discrepancy + 2 geocode + 2 errors)", todo_count(page) == "6", todo_count(page))
check("without the script every panel shows (none is hidden in the HTML)", "<section class=\"tab-panel\" id=\"records\" aria-labelledby=\"tab-records\">" in page
      and " hidden>" not in page)
todo = page.split('id="todo"')[1].split('id="status"')[0]
check("To do holds the four queues, and only them",
      all(h in todo for h in ("held-reports", "discrepancy-queue", "geocode-queue", "parse-errors"))
      and "hide-unhide" not in todo and "save-config" not in todo)
records = page.split('class="tab-panel" id="records"')[1].split('class="tab-panel"')[0]
check("Records lists both hidden records with Unhide buttons",
      ">902<" in records and "MW-3" in records and records.count("/admin/unhide-result") == 3, records[:300])
check("a visible record is not in the hidden list", ">901<" not in records)
check("Settings holds the content form", "/admin/save-config" in page.split('id="settings"')[1])

# --- 2 + 3. clear every queue, with a message each time ---
check("held: dismiss", post("/admin/held/dismiss", {"doc_id": "700"})[:2] == ("held-dismissed", "held-reports"))
check("held: dismissing it again says it is no longer waiting",
      post("/admin/held/dismiss", {"doc_id": "700"})[0] == "held-not-held")

check("discrepancy: Keep total", post("/admin/discrepancy-accept", {"result_id": str(A)}) == ("discrepancy-accepted", "discrepancy-queue", "901"))
with Session() as db:
    check("the accepted row is remembered with its values",
          db.get(SiteConfig, f"{DISCREPANCY_ACCEPTED_KEY_PREFIX}{A}").value == "10|5")

for lat, lng, why in [("abc", "-70.0", "not a number"), ("-70.0", "41.3", "swapped"), ("41.3", "", "empty"),
                      ("nan", "-70.0", "nan"), ("51.3", "-70.0", "off the island")]:
    check(f"geocode: refused when {why}", post("/admin/geocode-resolve", {"result_id": "1", "latitude": lat, "longitude": lng})[0] == "geocode-invalid")
check("geocode: Resolve", post("/admin/geocode-resolve", {"result_id": "1", "latitude": "41.30", "longitude": "-69.98"})[0] == "geocode-resolved")
check("geocode: Hide (stays off the map, leaves the queue)",
      post("/admin/hide-result", {"result_id": "2", "source": "massdep", "redirect_anchor": "geocode-queue"})[:2] == ("hidden", "geocode-queue"))
check("geocode: an unknown record is reported", post("/admin/geocode-resolve", {"result_id": "99", "latitude": "41.3", "longitude": "-70"})[0] == "not-found")
check("geocode: there is no Keep (it would publish the stand-in point)",
      client.post("/admin/geocode-keep", data={"result_id": "1"}, follow_redirects=False).status_code in (404, 405))
check("geocode: a bad ID is reported", post("/admin/geocode-resolve", {"result_id": "x", "latitude": "41.3", "longitude": "-70"})[0] == "bad-id")
with Session() as db:
    r1 = db.get(SourceDiscoveryResult, 1)
    check("resolved coordinates and neighborhood are saved",
          (float(r1.latitude), float(r1.longitude), r1.neighborhood, r1.geocode_review_needed) == (41.3, -69.98, "Quidnet", False))

check("parse error: Retry", post("/admin/parse-error", {"doc_key": "800", "action": "retry"}) == ("error-retry", "parse-errors", "800"))
check("parse error: Dismiss", post("/admin/parse-error", {"doc_key": "https://example.org/r.pdf", "action": "dismiss"})[0] == "error-dismissed")
check("parse error: one already cleared is reported", post("/admin/parse-error", {"doc_key": "800", "action": "dismiss"})[0] == "error-gone")
with Session() as db:
    check("Retry forgets the report so the next crawl reads it", db.get(SeenDocument, "800") is None)
    check("Dismiss keeps the report out", db.get(SeenDocument, "https://example.org/r.pdf").parse_status == "dismissed")

page = client.get("/admin").text
check("every queue cleared: To do shows 0", todo_count(page) == "0", todo_count(page))
check("empty queues say so", all(t in page for t in ("No reports waiting", "No discrepancies above tolerance",
                                                    "No records pending geocode review", "No parse errors")))

# an accepted discrepancy comes back when its values change, and Set clears it
check("override: refused when negative", post("/admin/override-pfas6", {"result_id": str(A), "new_value": "-1"})[0] == "override-invalid")
check("override: refused when not a number", post("/admin/override-pfas6", {"result_id": str(A), "new_value": "abc"})[0] == "override-invalid")
check("override: refused when nan", post("/admin/override-pfas6", {"result_id": str(A), "new_value": "nan"})[0] == "override-invalid")
check("override: Set", post("/admin/override-pfas6", {"result_id": str(A), "new_value": "12"}) == ("override-saved", "discrepancy-queue", "901"))
check("a changed total brings an accepted row back", todo_count(client.get("/admin").text) == "1")
post("/admin/override-pfas6", {"result_id": str(A), "new_value": "5"})
check("Set to the component sum clears it", todo_count(client.get("/admin").text) == "0")
with Session() as db:
    row = db.get(PfasResult, A)
    check("Set recomputes the status and sends nothing", (row.result_status, row.notified_at) == ("DETECT", None), row.result_status)

# hide and unhide
check("hide: a bad Board of Health ID is reported", post("/admin/hide-result", {"result_id": "42", "source": "laserfiche"})[0] == "bad-id")
check("hide: an unknown record is reported", post("/admin/hide-result", {"result_id": str(uuid.uuid4()), "source": "laserfiche"})[0] == "not-found")
check("hide: a bad source is reported", post("/admin/hide-result", {"result_id": "1", "source": "x"})[0] == "bad-id")
check("hide", post("/admin/hide-result", {"result_id": str(A), "source": "laserfiche"})[:2] == ("hidden", "hide-unhide"))
check("hide twice says so", post("/admin/hide-result", {"result_id": str(A), "source": "laserfiche"})[0] == "already-hidden")
check("unhide from the list returns to the list",
      post("/admin/unhide-result", {"result_id": str(B), "source": "laserfiche", "redirect_anchor": "hidden-records"})[:2]
      == ("unhidden", "hidden-records"))
check("unhide a public record says so", post("/admin/unhide-result", {"result_id": str(B), "source": "laserfiche"})[0] == "already-visible")
check("unhide a MassDEP record", post("/admin/unhide-result", {"result_id": "3", "source": "massdep"})[0] == "unhidden")
check("an unknown return section falls back to To do",
      post("/admin/hide-result", {"result_id": "3", "source": "massdep", "redirect_anchor": "x\"><script>"})[1] == "todo")

# runs and settings
started = []
admin._run_scraper_background = started.append
check("run: started", post("/admin/run-laserfiche", {}) == ("run-started", "status", "Board of Health") and started == ["laserfiche"])
with Session() as db:
    db.add(ScrapeRun(source="massdep", status="running"))
    db.commit()
check("run: already running is refused", post("/admin/run-massdep", {}) == ("run-busy", "status", "MassDEP") and started == ["laserfiche"])
check("settings: saved", post("/admin/save-config", {"water_warning_text": "Test", f"{DISCREPANCY_ACCEPTED_KEY_PREFIX}x": "1"})[:2]
      == ("config-saved", "editable-content"))
with Session() as db:
    check("the content form can't write accepted-discrepancy keys", db.get(SiteConfig, f"{DISCREPANCY_ACCEPTED_KEY_PREFIX}x") is None)

check("every action above redirected with a message",
      all("msg=" in loc for path, loc in redirects), [r for r in redirects if "msg=" not in r[1]])

# the banner
page = client.get(f"/admin?msg=hidden&ref={A}").text
check("a success message is shown", 'banner banner-ok' in page and f"Record {A} hidden from the public map" in page)
page = client.get("/admin?msg=geocode-invalid").text
check("an error message is shown as an alert", 'banner banner-error" role="alert"' in page)
check("an unknown code shows no banner", 'class="banner' not in client.get("/admin?msg=nope").text)
page = client.get("/admin?msg=hidden&ref=<script>alert(1)</script>").text
check("a ref that isn't an ID is dropped", "<script>alert" not in page and "Record hidden from the public map" in page)

# --- 5. phone width and tab switching ---
html = client.get("/admin?msg=hidden&ref=1").text
with sync_playwright() as p:
    browser = p.chromium.launch()
    pg = browser.new_page(viewport={"width": 390, "height": 800})
    pg.route("http://admin.test/admin", lambda route: route.fulfill(body=html, content_type="text/html"))
    pg.goto("http://admin.test/admin")
    visible = lambda: [s for s in ("todo", "status", "records", "subscribers", "settings") if pg.is_visible(f"#{s}")]
    check("opens on To do", visible() == ["todo"], str(visible()))
    check("no sideways scroll at 390px", pg.evaluate("document.documentElement.scrollWidth") <= 390,
          str(pg.evaluate("document.documentElement.scrollWidth")))
    pg.click("#tab-records")
    pg.wait_for_timeout(50)
    check("clicking Records shows only Records", visible() == ["records"], str(visible()))
    check("the selected tab is marked", pg.get_attribute("#tab-records", "aria-selected") == "true")
    pg.evaluate("location.hash = '#editable-content'")
    pg.wait_for_timeout(50)
    check("a section link opens its tab", visible() == ["settings"], str(visible()))
    for tab in ("todo", "status", "records", "subscribers", "settings"):
        pg.click(f"#tab-{tab}")
        pg.wait_for_timeout(50)
        check(f"no sideways scroll at 390px on {tab}", pg.evaluate("document.documentElement.scrollWidth") <= 390)
    browser.close()

print("ALL PASS" if not failures else f"{len(failures)} FAILED")
sys.exit(1 if failures else 0)
