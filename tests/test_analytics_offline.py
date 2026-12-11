"""Offline test of Plausible analytics (A-1). No database, no network.

Proves:
  1. every public page loads the script in production, with outbound-link,
     file-download and form tracking off; admin pages never do
  2. nothing loads on staging or locally
  3. events fire only on the success version of a page
  4. a browser gets the "page not found" page (with the 404 event); API, static
     and admin paths keep the plain answer
  5. digest links to our own site carry the UTM tags; report links don't
The URL cleaning runs in the browser and is not covered here.
Run: python3 tests/test_analytics_offline.py
"""
import os
import re
import sys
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

from app import main  # noqa: E402
from app.config import ANALYTICS_EVENTS, PLAUSIBLE_SCRIPT_URL, settings  # noqa: E402
from app.notifications import email  # noqa: E402
from app.routers import map as map_router, signup as signup_router  # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(("PASS" if ok else "FAIL") + f": {name}" + (f" ({detail})" if detail and not ok else ""))
    if not ok:
        failures.append(name)


def environment(name):
    if name is None:
        os.environ.pop("RAILWAY_ENVIRONMENT_NAME", None)
    else:
        os.environ["RAILWAY_ENVIRONMENT_NAME"] = name


NOT_PUBLIC = {"admin.html", "admin_login.html", "admin_held_confirm.html", "index-old.html", "search_handoff.html",
              "_analytics.html", "_feedback_banner.html",
              "_search_clear.html"}
public = sorted(p.name for p in (ROOT / "app/templates").glob("*.html") if p.name not in NOT_PUBLIC)
check("found the 12 public pages", len(public) == 12, public)
ENVS = (map_router.templates, signup_router.templates, main.templates)


def render(name, templates=signup_router.templates, **context):
    return templates.get_template(name).render(request=None, **context)


def fired(html):
    """Event names the page sends on load."""
    return re.findall(r'^\s*plausible\("([^"]+)"\);', html, re.M)


# 1. Production: every public page, in every template environment
environment("production")
for name in public:
    pages = [render(name, t, success=True) for t in ENVS]
    check(f"{name}: loads Plausible once in production",
          all(p.count(f'src="{PLAUSIBLE_SCRIPT_URL}"') == 1 for p in pages))
    page = pages[0]
    check(f"{name}: outbound, download and form tracking off, URL cleaning on",
          all(s in page for s in ("formSubmissions: false", "fileDownloads: false",
                                  "outboundLinks: false", "transformRequest")))
for name in ("admin.html", "admin_login.html", "admin_held_confirm.html"):
    check(f"{name} has no analytics (admin)",
          "_analytics" not in (ROOT / "app/templates" / name).read_text())

# 2. Off everywhere else
for env_name in ("staging", None):
    environment(env_name)
    loaded = [n for n in public if "plausible" in render(n, success=True).split("</head>")[0].lower()]
    check(f"no page loads analytics on {env_name or 'local'}", not loaded, loaded)

# 3. Events
environment("production")
check("signup success page sends Signup Submit",
      fired(render("signup_success.html")) == [ANALYTICS_EVENTS["signup_submit"]])
for name, key in (("confirm_success.html", "signup_confirmed"),
                  ("unsubscribe_success.html", "unsubscribe")):
    ok_events = fired(render(name, success=True, neighborhoods=[]))
    check(f"{name}: success sends {ANALYTICS_EVENTS[key]}", ok_events == [ANALYTICS_EVENTS[key]], ok_events)
    bad = fired(render(name, success=False, error="x"))
    check(f"{name}: failure sends no event", bad == [], bad)
for name in ("index.html", "map.html", "signup.html", "manage.html", "privacy.html", "terms.html", "pfas_info.html"):
    check(f"{name}: no event on load", fired(render(name, map_router.templates)) == [])
check("an unsubscribe link with a bad token sends no event",
      fired(TestClient(main.app).get("/unsubscribe/not-a-token").text) == [])
map_html = TestClient(main.app).get("/map").text
check("map page counts a new search by neighborhood only",
      "if (_searchFresh && window.ackAnalytics) window.ackAnalytics.search(_searchNeighborhood);" in map_html)
check("both report links (popup and table) are marked with source and neighborhood",
      map_html.count('data-report-source="${r.source}" data-report-neighborhood=') == 2)
check("report events exist for both sources",
      "report_laserfiche" in ANALYTICS_EVENTS and "report_massdep" in ANALYTICS_EVENTS)

# 4. Page not found
client = TestClient(main.app)
BROWSER = {"accept": "text/html,application/xhtml+xml,*/*;q=0.8"}
resp = client.get("/no-such-page", headers=BROWSER)
check("browser 404: a page, status 404, sends the 404 event",
      resp.status_code == 404 and "Page not found" in resp.text
      and fired(resp.text) == [ANALYTICS_EVENTS["not_found"]], resp.status_code)
for path in ("/api/no-such", "/static/no-such.js", "/admin/no-such"):
    resp = client.get(path, headers=BROWSER)
    check(f"{path}: plain answer, no analytics",
          resp.status_code == 404 and "plausible" not in resp.text.lower(), resp.status_code)
resp = client.get("/no-such-page")
check("non-browser 404 stays JSON", resp.json() == {"detail": "Not Found"}, resp.text[:80])
resp = client.delete("/map", headers=BROWSER)
check("other errors are unchanged (405)", resp.status_code == 405, resp.status_code)

# 5. Digest links
report = "https://portal.example/DocView.aspx?id=1"
row = {"street_name": "Example Road", "result_status": "NON-DETECT", "above_sms_threshold": False,
       "above_mcl": False, "source_doc_url": report, "value_display": "Non-detect",
       "sample_date": "May 1, 2026", "source_label": "Board of Health", "retest": False}
email._annotate_retests = lambda rows: None
email._sort_with_retest_groups = lambda rows: rows
digest = email._build_digest_html("Madaket", [row], f"{settings.base_url}/unsubscribe?token=U",
                                  f"{settings.base_url}/manage?token=M")
links = re.findall(r'href="([^"]+)"', digest)
ours = [u for u in links if u.startswith(settings.base_url)]
tags = "utm_source=digest&amp;utm_medium=email"
check("digest has its seven links to our site", len(ours) == 7, ours)
check("every one is tagged", all(u.endswith(tags) for u in ours), ours)
check("token links keep their token",
      f"{settings.base_url}/manage?token=M&amp;{tags}" in ours
      and f"{settings.base_url}/unsubscribe?token=U&amp;{tags}" in ours, ours)
check("report link is untouched", report in links, links)
other = email._build_reconfirmation_html("a@example.com", "https://u.test/re", "https://u.test/unsub")
check("other emails are not tagged", "utm_" not in other)

environment(None)
print("\nALL PASS" if not failures else f"\nFAILED: {len(failures)}")
sys.exit(1 if failures else 0)
