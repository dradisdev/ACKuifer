"""Offline test of the privacy page and its links (F-3). No database, no network.

Proves:
  1. GET /privacy renders, with every section, the contact address and the last-updated date
  2. every public page template links to the privacy page (admin pages don't)
  3. the digest, confirmation and reconfirmation emails link to BASE_URL + the privacy path
  4. a map search keeps the typed address out of every URL and every log line
     (found, not found, and geocoder failure; the geocoder is faked)
     The search answer is a handoff page that replaces itself with GET /map, so no
     form post stays in the history (Safari re-sent it on reload).
  5. shared links carry only the neighborhood: /map?neighborhood=X shows that
     neighborhood, unknown names show the plain map
Run: python3 tests/test_privacy_offline.py
"""
import json
import os
import sys
import urllib.parse
import types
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

from app.config import FEEDBACK_PATH, PRIVACY_LAST_UPDATED, PRIVACY_PATH, settings  # noqa: E402
from app.main import app  # noqa: E402
from app.notifications import email  # noqa: E402
from app.routers import map as map_router, signup as signup_router  # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(("PASS" if ok else "FAIL") + f": {name}" + (f" ({detail})" if detail and not ok else ""))
    if not ok:
        failures.append(name)


# 1. The page itself
resp = TestClient(app).get(PRIVACY_PATH)
check("GET /privacy returns 200", resp.status_code == 200, resp.status_code)
page = resp.text
flat = " ".join(page.split())  # the template wraps sentences across lines
for heading in ("What you share with us", "How we use it",
                "The services that help us run ACKuifer", "Cookies",
                "To stop receiving emails from ACKuifer", "Questions"):
    check(f"privacy page has section '{heading}'", f"<h3>{heading}</h3>" in page)
check("privacy page says neighborhoods, not streets",
      "neighborhoods" in page and "street names" not in page)
check("privacy page names Plausible and feedback", "Plausible" in page and "feedback" in page)
# F-2: "About the data on ACKuifer" moved to the terms page (tests/test_terms_offline.py).
check("privacy page no longer has 'About the data'", "About the data" not in page)
check("privacy page says 'address search', not 'map search'",
      "address search" in flat and "map search" not in flat)
check("privacy page names OpenStreetMap", "OpenStreetMap" in page)
check("privacy page: contact through the feedback form, no email address (F-1)",
      f'href="{FEEDBACK_PATH}?topic=request"' in page and "mailto:" not in page and "@ackuifer" not in page)
check("privacy page shows the last-updated date", PRIVACY_LAST_UPDATED in page)

# 2. Every public page links to it. New templates count as public unless listed here.
# search_handoff.html is never seen: it replaces itself with the map at once.
NOT_PUBLIC = {"admin.html", "admin_login.html", "admin_held_confirm.html", "index-old.html", "privacy.html",
              "search_handoff.html", "_analytics.html", "_feedback_banner.html", "_search_clear.html"}
public = sorted(p.name for p in (ROOT / "app/templates").glob("*.html") if p.name not in NOT_PUBLIC)
check("found the 11 public templates (F-1 adds feedback.html)", len(public) == 11, public)
link = f'href="{PRIVACY_PATH}"'
for env_name, templates in (("map", map_router.templates), ("signup", signup_router.templates)):
    for name in public:
        html = templates.get_template(name).render(request=None)
        check(f"{name} links to privacy ({env_name} router)", link in html)
for name in ("admin.html", "admin_login.html", "admin_held_confirm.html"):
    html = (ROOT / "app/templates" / name).read_text()
    check(f"{name} has no privacy link (admin)", "privacy_path" not in html)

# 3. Emails
email_link = f'href="{settings.base_url}{PRIVACY_PATH}"'
digest = email._build_digest_html("Madaket", [], "https://u.test/unsub", "https://u.test/manage")
check("digest email links to privacy (with the digest's UTM tags)",
      f'href="{settings.base_url}{PRIVACY_PATH}?utm_source=digest&amp;utm_medium=email"' in digest)
reconfirm = email._build_reconfirmation_html("a@example.com", "https://u.test/re", "https://u.test/unsub")
check("reconfirmation email links to privacy", email_link in reconfirm)

sent = []
email.resend.Emails.send = lambda params: sent.append(params) or {"id": "fake"}
settings.resend_api_key = "offline-test-key"
user = types.SimpleNamespace(id="00000000-0000-0000-0000-000000000001", email="a@example.com",
                             subscriptions=[types.SimpleNamespace(neighborhood="Madaket")])
ok = email.send_confirmation_email(user, db=None)
check("confirmation email sent (fake)", ok and len(sent) == 1)
check("confirmation email links to privacy", bool(sent) and email_link in sent[0]["html"])


# 4. Map search: the typed address stays out of URLs and logs
import httpx  # noqa: E402

ADDRESS = "17 Zzyzx Lane"  # distinctive, so any leak is easy to spot


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.lines = []

    def emit(self, record):
        self.lines.append(self.format(record))


def _search(fake_geocoder):
    """POST a search with a fake geocoder; return (response, log lines)."""
    map_router._nominatim_search = fake_geocoder
    cap = _Capture()
    cap.setFormatter(logging.Formatter("%(name)s %(message)s"))
    root = logging.getLogger()
    old_level = root.level
    logging.disable(logging.NOTSET)
    root.addHandler(cap)
    root.setLevel(logging.DEBUG)
    try:
        resp = TestClient(app).post("/search", data={"address": ADDRESS}, follow_redirects=False)
    finally:
        root.removeHandler(cap)
        root.setLevel(old_level)
        logging.disable(logging.CRITICAL)
    return resp, cap.lines


def _found(address):
    return [{"lat": "41.249012", "lon": "-70.041234"}]


def _not_found(address):
    return []


def _fails(address):
    # Real httpx errors carry the request URL, which holds the address.
    req = httpx.Request("GET", "https://nominatim.openstreetmap.org/search",
                        params={"q": address})
    raise httpx.HTTPStatusError(f"503 for url {req.url}", request=req,
                                response=httpx.Response(503, request=req))


hood = map_router.lookup_neighborhood(41.249012, -70.041234)
share = "/map?" + urllib.parse.urlencode({"neighborhood": hood})
for label, fake, target in (("found", _found, share), ("not found", _not_found, "/map"),
                            ("geocoder fails", _fails, "/map")):
    resp, lines = _search(fake)
    check(f"search ({label}): handoff page, no redirect carrying the search",
          resp.status_code == 200 and "location" not in resp.headers, resp.status_code)
    check(f"search ({label}): no address or coordinates in the URL", resp.url.path == "/search"
          and not resp.url.query, str(resp.url))
    leaked = [l for l in lines if "Zzyzx" in l or "41.249" in l]
    check(f"search ({label}): address not in any log line", not leaked, leaked)
    check(f"search ({label}): handoff keeps the typed address for the search box",
          f'"address": "{ADDRESS}, Nantucket, MA"' in resp.text)
    check(f"search ({label}): page replaces itself with GET {target} (no form post left in history)",
          f'location.replace("{target}")' in resp.text and "sessionStorage.setItem(" in resp.text
          and "Zzyzx" not in target, target)
    check(f"search ({label}): handoff page is never cached",
          resp.headers.get("cache-control") == "no-store", resp.headers.get("cache-control"))

resp, _ = _search(_found)
check("search (found): handoff carries the spot and neighborhood",
      '"lat": 41.249012' in resp.text and '"lng": -70.041234' in resp.text
      and f'"neighborhood": {json.dumps(hood)}' in resp.text)
resp, _ = _search(_not_found)
check("search (not found): error message handed to the map", "No results found for" in resp.text)
resp, _ = _search(_fails)
check("search (geocoder fails): error message handed to the map", "temporarily unavailable" in resp.text)
page_map = TestClient(app).get("/map").text
check("map page reads the handoff and marks fresh searches for A-1's search view",
      "sessionStorage.removeItem(key)" in page_map and "_searchFresh = _search !== null;" in page_map)
resp = TestClient(app).post("/map?" + urllib.parse.urlencode({"neighborhood": hood}),
                            data={"address": ADDRESS}, follow_redirects=False)
check("POST /map (a browser re-sending a form) goes to the map, not a 405",
      resp.status_code == 303 and resp.headers.get("location") == share
      and "Zzyzx" not in resp.headers.get("location", ""), (resp.status_code, resp.headers.get("location")))
resp = TestClient(app).get("/search", follow_redirects=False)
check("GET /search (reload or bookmark) goes to the plain map",
      resp.status_code == 303 and resp.headers.get("location") == "/map", resp.status_code)
resp = TestClient(app).get("/map")
check("plain /map has no search", resp.status_code == 200 and "let _search = null;" in resp.text)

# Shared neighborhood links (option 1): only the neighborhood is ever in the URL
from app.geo.neighborhood import get_all_neighborhoods, neighborhood_view  # noqa: E402

names = get_all_neighborhoods()
missing = [n for n in names if not neighborhood_view(n)]
check("every sign-up neighborhood has a map view", not missing, missing)
outlined = [n for n in names if "bounds" in neighborhood_view(n)]
check("outline neighborhoods fit their outline", len(outlined) >= 1, outlined)
for n in (names[0], outlined[0] if outlined else names[0]):
    resp = TestClient(app).get("/map", params={"neighborhood": n})
    check(f"/map?neighborhood={n}: page gets that neighborhood's view",
          resp.status_code == 200 and f'"name": {json.dumps(n)}' in resp.text
          and "let _search = null;" in resp.text)
resp = TestClient(app).get("/map", params={"neighborhood": "<script>Nowhere"})
check("/map?neighborhood=<unknown>: plain map, name not echoed",
      resp.status_code == 200 and "const _hoodView = null;" in resp.text
      and "Nowhere" not in resp.text)
check("fallback neighborhood gives plain /map (no geometry)",
      map_router._map_url("Nantucket (Island-wide)") == "/map")

print(f"\n{len(failures)} failed" if failures else "\nAll privacy checks passed")
sys.exit(1 if failures else 0)
