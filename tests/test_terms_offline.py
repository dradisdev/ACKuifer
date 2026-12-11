"""Offline test of F-2: the homepage, the terms page and their links. No database, no network.

Checks:
  1. GET /terms renders the approved sections, the contact address and the last-updated date
  2. /terms and /privacy link to each other, with no Map link and no "Learn about PFAS"
  3. every public page links to the terms page (admin pages don't); every email footer does
  4. the homepage: search posts to /search, links to the map and sign-up, no "Get alerts",
     footer agreement line
  5. map popups carry the report-link note; the results table doesn't
  6. /api/results leaves out map and parcel numbers (the server still uses them for retests)

Run: python3 tests/test_terms_offline.py
"""
import os
import sys
import types
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
os.chdir(ROOT)  # the routers load templates from app/templates
sys.path.insert(0, str(ROOT))

# A dummy database URL: the engine is created lazily and never connects here.
os.environ["DATABASE_URL"] = "postgresql://offline:offline@127.0.0.1:1/offline"
os.environ.pop("RAILWAY_ENVIRONMENT_NAME", None)

import logging
logging.disable(logging.CRITICAL)

from fastapi.testclient import TestClient  # noqa: E402

from app.config import (  # noqa: E402
    FEEDBACK_PATH,
    FEED_PRIVATE_FIELDS,
    PRIVACY_PATH,
    REPORT_LINK_NOTE,
    TERMS_ABOUT_DATA_ID,
    TERMS_LAST_UPDATED,
    TERMS_PATH,
    settings,
)
from app.main import app  # noqa: E402
from app.notifications import email  # noqa: E402
from app.routers import api, map as map_router, signup as signup_router  # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(("PASS" if ok else "FAIL") + f": {name}" + (f" ({detail})" if detail and not ok else ""))
    if not ok:
        failures.append(name)


client = TestClient(app)

# 1. The terms page
resp = client.get(TERMS_PATH)
check("GET /terms returns 200", resp.status_code == 200, resp.status_code)
page = resp.text
flat = " ".join(page.split())  # the template wraps sentences across lines
for heading in ("About the data on ACKuifer", "No warranty", "Not professional advice",
                "How you may use ACKuifer", "Linked records and other websites",
                "Limitation of liability", "Changes to these terms", "Governing law", "Questions"):
    check(f"terms page has section '{heading}'", f"<h3>{heading}</h3>" in page)
check("'About the data' has its anchor", f'id="{TERMS_ABOUT_DATA_ID}"' in page)
check("terms page names both data sources",
      "Town of Nantucket Board of Health" in flat and "(MassDEP)" in flat)
check("terms page: results placed at or near the place sampled", "at or near the place it was sampled" in flat)
check("terms page: records 'published by', not 'hosted by'",
      "records published by the Town of Nantucket and MassDEP" in flat and "hosted by" not in flat)
check("terms page names the four categories",
      all(w in flat for w in ("Non-detect (", "Detect (up to 20", "High (above 20)", "Hazard (90 or more")))
check("terms page lists the five things users agree not to do", flat.count("<li>") == 5, flat.count("<li>"))
check("terms page: contact through the feedback form, no email address (F-1)",
      f'href="{FEEDBACK_PATH}"' in page and f'href="{FEEDBACK_PATH}?topic=result"' in page
      and "mailto:" not in page and "@ackuifer" not in page)
check("terms page shows the last-updated date", f"Last updated {TERMS_LAST_UPDATED}." in flat)

# 2. Terms and privacy link to each other, without the map link or "Learn about PFAS"
privacy = client.get(PRIVACY_PATH).text
check("terms links to privacy", f'href="{PRIVACY_PATH}"' in page)
check("privacy links to terms", f'href="{TERMS_PATH}"' in privacy)
for name, html in (("terms", page), ("privacy", privacy)):
    check(f"{name} page has no Map link", 'href="/map"' not in html)
    check(f"{name} page has no 'Learn about PFAS'", "Learn about PFAS" not in html and "/pfas-info" not in html)

# 3. Every public page links to the terms page; admin pages and emails
NOT_PUBLIC = {"admin.html", "admin_login.html", "admin_held_confirm.html", "index-old.html", "terms.html",
              "search_handoff.html", "_analytics.html", "_feedback_banner.html", "_search_clear.html"}
public = sorted(p.name for p in (ROOT / "app/templates").glob("*.html") if p.name not in NOT_PUBLIC)
check("found the 11 public templates (F-1 adds feedback.html)", len(public) == 11, public)
link = f'href="{TERMS_PATH}"'
for env_name, templates in (("map", map_router.templates), ("signup", signup_router.templates)):
    for name in public:
        html = templates.get_template(name).render(request=None)
        check(f"{name} links to terms ({env_name} router)", link in html)
for name in ("admin.html", "admin_login.html", "admin_held_confirm.html"):
    html = (ROOT / "app/templates" / name).read_text()
    check(f"{name} has no terms link (admin)", "terms_path" not in html)

email_link = f'href="{settings.base_url}{TERMS_PATH}"'
digest = email._build_digest_html("Madaket", [], "https://u.test/unsub", "https://u.test/manage")
check("digest email links to terms (with the digest's UTM tags)",
      f'href="{settings.base_url}{TERMS_PATH}?utm_source=digest&amp;utm_medium=email"' in digest)
check("digest email has no report-link note", REPORT_LINK_NOTE not in digest)
reconfirm = email._build_reconfirmation_html("a@example.com", "https://u.test/re", "https://u.test/unsub")
check("reconfirmation email links to terms", email_link in reconfirm)
sent = []
email.resend.Emails.send = lambda params: sent.append(params) or {"id": "fake"}
settings.resend_api_key = "offline-test-key"
user = types.SimpleNamespace(id="00000000-0000-0000-0000-000000000001", email="a@example.com",
                             subscriptions=[types.SimpleNamespace(neighborhood="Madaket")])
check("confirmation email links to terms", email.send_confirmation_email(user, db=None)
      and email_link in sent[0]["html"])

# 4. The homepage
home = client.get("/").text
home_flat = " ".join(home.split())
check("homepage title is ACKuifer", "<title>ACKuifer</title>" in home)
check("homepage subheading", "Mapping PFAS on Nantucket" in home)
check("homepage search posts to /search (address never in a URL)",
      '<form class="search" method="post" action="/search">' in home and 'name="address"' in home)
check("homepage mini-map and button open /map", home.count('href="/map"') == 2, home.count('href="/map"'))
check("homepage 'email alerts' links to sign-up", '<a href="/signup">email alerts</a>' in home)
check("homepage has no separate 'Get alerts' link", "Get alerts" not in home)
check("homepage legend note", "Numbers show how many results are in each area." in home)
check("homepage sources line is plain text",
      "Results come from public records published by the Town of Nantucket Board of Health" in home_flat
      and "/terms#" not in home)
check("homepage footer agreement line",
      f'By using ACKuifer, you agree to our <a href="{TERMS_PATH}">Terms of Use</a>.' in home)
check("homepage mini-map can't be moved", "interactive: false" in home)
check("mini-map label says Tap on touch screens, Click with a mouse",
      '<span class="on-touch">Tap</span><span class="on-mouse">Click</span> to open the map' in home
      and "@media (hover: hover) and (pointer: fine)" in home)
check("homepage mini-map gets the Mapbox token",
      f'"{settings.mapbox_public_token}"' in home if settings.mapbox_public_token else "accessToken" in home)

# 5. Report-link note under every report link on the map page
map_html = client.get("/map").text
check("map page carries the note text", REPORT_LINK_NOTE.replace("'", "\\u0027") in map_html
      or REPORT_LINK_NOTE in map_html)
# F-7: once per popup, under the list of results; never in the results table.
check("popup shows the note once, under the list; the results table doesn't",
      map_html.count('<span class="report-note">${REPORT_NOTE}</span>') == 1
      and "const note = spot.some(r => r.source_doc_url) ? `<span class=\"report-note\">${REPORT_NOTE}</span>`" in map_html
      and '>Report</a>` : ' in map_html)


# 6. The results feed leaves out map and parcel numbers, and retests still group
class Row(types.SimpleNamespace):
    pass


def lf_row(i, day):
    return Row(id=i, map_number="21", parcel_number="1", parcel_override=None, street_name="Main Street",
               neighborhood="Town", pfas6_sum=5.0, result_status="DETECT", sample_date=day,
               laserfiche_doc_id=100 + i, j_qualifier_present=False, lab_estimate=False)


class Query:
    def __init__(self, rows):
        self.rows = rows

    def filter(self, *a, **k):
        return self

    def all(self):
        return self.rows

    def first(self):
        return None


class FakeDB:
    def query(self, model):
        if model is api.PfasResult:
            return Query([lf_row(1, date(2025, 1, 1)), lf_row(2, date(2025, 1, 20))])
        return Query([])


api.lookup_parcel = lambda m, p: (41.28, -70.1)
rows = api.get_results(neighborhood=None, status=None, days=None, db=FakeDB())
check("feed returns both rows", len(rows) == 2, len(rows))
check("feed rows have no map or parcel numbers",
      all(k not in r for r in rows for k in FEED_PRIVATE_FIELDS), [sorted(r) for r in rows])
check("retests still group by parcel", rows[0]["retest_group_id"] and rows[1]["is_retest"], rows)


class SameDayDB:
    def query(self, model):
        if model is api.PfasResult:
            return Query([lf_row(1, date(2026, 6, 9)), lf_row(2, date(2026, 6, 9)), lf_row(3, date(2026, 6, 9))])
        return Query([])


same_day = api.get_results(neighborhood=None, status=None, days=None, db=SameDayDB())
check("F-7: wells sampled the same day are not retests",
      len(same_day) == 3 and not any(r["is_retest"] or r["retest_group_id"] for r in same_day), same_day)

print(f"\n{len(failures)} failed" if failures else "\nAll terms checks passed")
sys.exit(1 if failures else 0)
