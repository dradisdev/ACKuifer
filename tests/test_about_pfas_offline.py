"""Offline test of F-8: /pfas-info is the About PFAS page. No database, no network.

Checks:
  1. GET /pfas-info renders without a database, titled "About PFAS", with its four sections
  2. the status list uses the map's own categories and thresholds (MCL, IH_THRESHOLD)
  3. the five approved FAQ questions, and no others
  4. every resource from ABOUT_PFAS_RESOURCES is a link that opens in a new tab
  5. no navigation added: the top bar still has only the Map link

Run: python3 tests/test_about_pfas_offline.py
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

from app.config import ABOUT_PFAS_RESOURCES, IH_THRESHOLD, MCL, STATUS_COLORS, classify_result_status  # noqa: E402
from app.main import app  # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(("PASS" if ok else "FAIL") + f": {name}" + (f" ({detail})" if detail and not ok else ""))
    if not ok:
        failures.append(name)


# 1. The page renders with no database (the old page read links from site_config)
resp = TestClient(app).get("/pfas-info")
check("GET /pfas-info returns 200 without a database", resp.status_code == 200, resp.status_code)
page = resp.text
flat = " ".join(page.split())
check("title and heading say About PFAS", "— About PFAS</title>" in page and "<h2>About PFAS</h2>" in page)
for anchor, heading in (("big-picture", "The big picture on Nantucket"),
                        ("how-to-read-results", "How to read results"),
                        ("faq", "Frequently asked questions"),
                        ("resources", "Helpful resources")):
    check(f"section '{heading}' with anchor #{anchor}",
          re.search(rf'id="{anchor}">\s*<h3>{re.escape(heading)}</h3>', page) is not None)

# 2. Status definitions match the map's categories
mcl, ih = f"{MCL:g}", f"{IH_THRESHOLD:g}"
check("thresholds on the page are the map's (20 and 90)", (mcl, ih) == ("20", "90"), (mcl, ih))
check("Non-detect or Detect: up to 20 ppt meets the standard",
      f"<strong>Non-detect</strong> or <strong>Detect</strong> (up to {mcl} ppt): meets the Massachusetts" in flat)
check("High: above 20 ppt exceeds the standard; the map marks these Above state limit (no MCL jargon)",
      f"<strong>High</strong> (above {mcl} ppt): exceeds" in flat
      and 'the map marks these "Above state limit")' in flat.replace("&#34;", '"').replace("&quot;", '"')
      and "Maximum Contaminant Level" not in flat and "Above MCL" not in flat)
check("Hazard: 90 ppt or more", f"<strong>Hazard</strong> ({ih} ppt or more): the level MassDEP" in flat)
check("the map classifies the edges the same way",
      classify_result_status(MCL) == "DETECT"
      and classify_result_status(MCL + 0.1) == "HIGH-DETECT"
      and classify_result_status(IH_THRESHOLD - 0.1) == "HIGH-DETECT"
      and classify_result_status(IH_THRESHOLD) == "HAZARD")
check("status dots use the map's colours", all(c in page for c in STATUS_COLORS.values()))

# 3. FAQ: exactly the approved questions
APPROVED = [
    "What are PFAS, and why are they on Nantucket?",
    "Why might my neighbor's well have a high result while mine is low, or the other way around?",
    'What does "20 ppt" mean?',
    "My street doesn't have many results on the map. Should I get my well tested?",
    "Does this apply to me if I'm on town water?",
]
questions = [q.replace("&#39;", "'").replace("&quot;", '"') for q in re.findall(r"<h4>(.*?)</h4>", page)]
check("FAQ has exactly the five approved questions, in order", questions == APPROVED, questions)

# 4. Resources: every link, new tab
for r in ABOUT_PFAS_RESOURCES:
    check(f"resource links to {r['url']} in a new tab",
          f'<a href="{r["url"]}" target="_blank" rel="noopener">' in page)
check("five resources", len(ABOUT_PFAS_RESOURCES) == 5, len(ABOUT_PFAS_RESOURCES))
check("every resource is https", all(r["url"].startswith("https://") for r in ABOUT_PFAS_RESOURCES))

check("airport resource is labelled ACK-PFAS.com, Nantucket Memorial Airport underneath",
      any(r["label"] == "ACK-PFAS.com" and r["note"] == "Nantucket Memorial Airport" for r in ABOUT_PFAS_RESOURCES))
check("Toms Way, the Town's spelling", "Toms Way" in flat and "Tom's Way" not in flat.replace("&#39;", "'"))
check("sign-up button kept", '<a href="/signup" class="btn-secondary">Sign up for ACKuifer Alerts</a>' in page)
check("admin no longer edits the old PFAS-link fields",
      "pfas_info_" not in (ROOT / "app/templates/admin.html").read_text())

# 5. No navigation added
topbar = page.split('<div class="topbar">', 1)[1].split("</div>\n  </div>", 1)[0]
check("top bar links only Home and Map", re.findall(r'href="([^"]+)"', topbar) == ["/", "/map"],
      re.findall(r'href="([^"]+)"', topbar))

print(f"\n{len(failures)} failed" if failures else "\nAll About PFAS checks passed")
sys.exit(1 if failures else 0)
