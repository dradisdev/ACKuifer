"""Offline test of the Dec 11 copy changes and the search box's clear (⊗) button.
No database, no network.

Checks:
  1. homepage: the new intro text and the smaller Town-water note; the old intro is gone
  2. sign-up page: the new "Private well owners" box; no "Wannacomet" / "municipal water" there
  3. homepage and map: the address box has a clear button inside it that is
     type="button" (never submits the search), hidden until there's text, and labelled for
     screen readers; the clear script is loaded once, after the page's own script
  4. the homepage's Go-button style applies only to Go, not to the clear button
  5. the clear script empties the box, hides the button and puts the cursor back, and
     touches nothing else (no search, no map or results change)

Run: python3 tests/test_copy_search_clear_offline.py
"""
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))
os.environ["DATABASE_URL"] = "postgresql://offline:offline@127.0.0.1:1/offline"
os.environ.pop("RAILWAY_ENVIRONMENT_NAME", None)

import logging
logging.disable(logging.CRITICAL)

from fastapi.testclient import TestClient  # noqa: E402

from app import main  # noqa: E402
from app.routers import map as map_router  # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(("PASS" if ok else "FAIL") + f": {name}" + (f" ({detail})" if detail and not ok else ""))
    if not ok:
        failures.append(name)


def flat(html):
    return " ".join(html.split())


def render(name):
    return map_router.templates.get_template(name).render(request=None)


# 1. Homepage copy
home = render("index.html")
h = flat(home)
check("homepage intro: new text",
      '<p class="intro">ACKuifer helps Nantucket see where PFAS has been detected in well water across the island. '
      'Nantucket is a "Sole Source Aquifer," which means all of the island\'s drinking water comes from the same '
      'precious source beneath the island\'s sandy soil. Using public data, our goal is to help the island better '
      'understand and adapt to the presence of these "forever chemicals."</p>' in h)
check("homepage note in its own smaller paragraph",
      '<p class="intro-note">Note: Properties served by Town water (Nantucket Water Department or \'Sconset Water) '
      'are not displayed on this map.</p>' in h)
check("homepage note is smaller than the intro",
      re.search(r"\.hero \.intro-note \{[^}]*font-size: 0\.8rem", home) is not None
      and re.search(r"\.hero \.intro \{[^}]*font-size: 0\.95rem", home) is not None)
check("homepage: old intro gone", "helps residents see where PFAS have been found" not in h)
check("homepage: heading and tagline kept", "<h1>ACKuifer</h1>" in h and "Mapping PFAS on Nantucket" in h)

# 2. Sign-up box
signup = flat(render("signup.html"))
check("sign-up box: new text",
      '<strong>Private well owners:</strong> ACKuifer monitors the Town of Nantucket Well Testing Program and the '
      'MassDEP Source Discovery Program. Properties served by Town water (Nantucket Water Department or \'Sconset '
      'Water) are not included.' in signup)
check("sign-up box: Wannacomet / municipal water wording gone",
      "Wannacomet" not in signup and "municipal water" not in signup)

# 3. Clear button on both pages
map_html = TestClient(main.app).get("/map").text
for label, page in (("homepage", home), ("map", map_html)):
    box = re.search(r'<span class="search-box">\s*<input[^>]*name="address"[^>]*>\s*(<button[^>]*>)', page, re.S)
    check(f"{label}: clear button sits inside the box, right after the address input", box is not None)
    tag = box.group(1) if box else ""
    check(f"{label}: clear button never submits (type=button)", 'type="button"' in tag)
    check(f"{label}: clear button hidden until there's text", " hidden" in tag)
    check(f"{label}: clear button labelled for screen readers", 'aria-label="Clear address"' in tag)
    check(f"{label}: clear script loaded once", page.count("document.querySelectorAll('.search-clear')") == 1)
    check(f"{label}: clear script runs after the page's own script (so a restored search shows the button)",
          page.rfind("document.querySelectorAll('.search-clear')") > page.rfind("</script>", 0, page.rfind("search-clear')")) and
          page.index("document.querySelectorAll('.search-clear')") > page.index('name="address"'))
check("map: the restored search text is set before the clear script runs",
      map_html.index("box.value = _searchAddress") < map_html.index("document.querySelectorAll('.search-clear')"))

# 4. The click handler: clears, hides, focuses; nothing else
part = (ROOT / "app/templates/_search_clear.html").read_text()
handler = re.search(r"btn\.addEventListener\('click', function \(\) \{(.*?)\}\);", part, re.S)
body = [l.strip() for l in (handler.group(1) if handler else "").strip().splitlines()]
check("tap clears the text, hides the button, puts the cursor back, and does nothing else",
      body == ["box.value = '';", "sync();", "box.focus();"], body)
check("button shows only when the box has text", "btn.hidden = !box.value;" in part)
check("tap target at least 40 px square", "width: 40px; height: 40px;" in part)
check("homepage: the Go button's style doesn't reach the clear button",
      ".search > button {" in home and ".search button {" not in home)

print()
print(f"{'ALL PASS' if not failures else f'{len(failures)} FAILED'}")
sys.exit(1 if failures else 0)
