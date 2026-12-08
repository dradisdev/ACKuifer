"""Offline test: F-9 search engines are kept out until launch.

Proves:
  1. by default every response carries X-Robots-Tag: noindex, nofollow: pages,
     robots.txt, health, static files, 404s and redirects (including /admin)
  2. robots.txt allows crawling (so crawlers can see the header)
  3. production with ALLOW_SEARCH_INDEXING=true sends no X-Robots-Tag
  4. staging always sends it, even with ALLOW_SEARCH_INDEXING=true
Run: python3 tests/test_noindex_offline.py
"""
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
os.chdir(ROOT)  # the routers load templates from app/templates
sys.path.insert(0, str(ROOT))

# A dummy database URL: the engine is created lazily and never connects here.
os.environ["DATABASE_URL"] = "postgresql://offline:offline@127.0.0.1:1/offline"
os.environ.pop("RAILWAY_ENVIRONMENT_NAME", None)

import logging  # noqa: E402
logging.disable(logging.CRITICAL)

from fastapi.testclient import TestClient  # noqa: E402

from app.config import (  # noqa: E402
    NOINDEX_HEADER_VALUE,
    PRIVACY_PATH,
    RAILWAY_ENVIRONMENT_ENV_VAR,
    ROBOTS_TXT_PATH,
    STAGING_ENVIRONMENT_NAME,
    TERMS_PATH,
    settings,
)
from app.main import app  # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(("PASS" if ok else "FAIL") + f": {name}" + (f" ({detail})" if detail and not ok else ""))
    if not ok:
        failures.append(name)


client = TestClient(app)
HTML = {"accept": "text/html"}

# Each request: (label, method, path, headers, expected status)
REQUESTS = [
    ("home page", "get", "/", HTML, 200),
    ("privacy page", "get", PRIVACY_PATH, HTML, 200),
    ("terms page", "get", TERMS_PATH, HTML, 200),
    ("About PFAS page", "get", "/pfas-info", HTML, 200),
    ("robots.txt", "get", ROBOTS_TXT_PATH, {}, 200),
    ("health check", "get", "/health", {}, 200),
    ("static file", "get", "/static/.gitkeep", {}, 200),
    ("404 page (browser)", "get", "/no-such-page", HTML, 404),
    ("404 (JSON)", "get", "/no-such-page", {}, 404),
    ("redirect", "get", "/search", HTML, 303),
    ("admin (redirects to its login)", "get", "/admin", HTML, 303),
]


def fetch(method, path, headers):
    return getattr(client, method)(path, headers=headers, follow_redirects=False)


def tags(resp):
    return resp.headers.get_list("x-robots-tag")


# 1. Default: noindex everywhere
settings.allow_search_indexing = False
for label, method, path, headers, status in REQUESTS:
    resp = fetch(method, path, headers)
    check(f"default: {label} ({resp.status_code}) says noindex, nofollow",
          resp.status_code == status and tags(resp) == [NOINDEX_HEADER_VALUE], (resp.status_code, tags(resp)))

# 2. robots.txt allows crawling
resp = client.get(ROBOTS_TXT_PATH)
lines = [line.strip() for line in resp.text.splitlines() if line.strip()]
check("robots.txt is plain text", resp.headers["content-type"].startswith("text/plain"), resp.headers["content-type"])
check("robots.txt allows crawling (no Disallow)",
      lines == ["User-agent: *", "Allow: /"] and "disallow" not in resp.text.lower(), lines)

# 3. Production at launch
os.environ[RAILWAY_ENVIRONMENT_ENV_VAR] = "production"
settings.allow_search_indexing = True
for label, method, path, headers, status in REQUESTS:
    resp = fetch(method, path, headers)
    check(f"production, indexing allowed: {label} has no X-Robots-Tag",
          resp.status_code == status and tags(resp) == [], (resp.status_code, tags(resp)))
settings.allow_search_indexing = False
check("production before launch: noindex",
      tags(client.get("/", headers=HTML)) == [NOINDEX_HEADER_VALUE])

# 4. Staging never indexed
os.environ[RAILWAY_ENVIRONMENT_ENV_VAR] = STAGING_ENVIRONMENT_NAME
settings.allow_search_indexing = True
for label, method, path, headers, status in REQUESTS[:3]:
    resp = fetch(method, path, headers)
    check(f"staging, even with indexing allowed: {label} says noindex",
          tags(resp) == [NOINDEX_HEADER_VALUE], tags(resp))

os.environ.pop(RAILWAY_ENVIRONMENT_ENV_VAR, None)
settings.allow_search_indexing = False
print()
if failures:
    print(f"{len(failures)} FAILED")
    sys.exit(1)
print("All F-9 noindex checks passed")
