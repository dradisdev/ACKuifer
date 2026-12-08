"""Offline test (operator 2026-12-03): plain-language labels and the phone-friendly sign-up page.

  1. "Above state limit" replaces "Above MCL" in emails and public pages
  2. the sign-up page has a neighborhood checkbox list (no Ctrl/Cmd multi-select)
     and no "If you have a private well, continue below."
  3. a sign-up with no neighborhood gets the page's own message, not an error page
Run: python3 tests/test_plain_labels_offline.py
"""
import os
import re
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DATABASE_URL", "postgresql://offline:offline@127.0.0.1:1/offline")

from fastapi.testclient import TestClient  # noqa: E402

from app.config import ABOVE_LIMIT_LABEL  # noqa: E402
from app.database import get_db  # noqa: E402
from app.geo.neighborhood import get_all_neighborhoods  # noqa: E402
from html import unescape  # noqa: E402
from app.main import app  # noqa: E402
from app.notifications import email  # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(f"{'PASS' if ok else 'FAIL'}: {name}" + ("" if ok else f"  {detail}"))
    if not ok:
        failures.append(name)


# 1. Labels
check("the label is the approved wording", ABOVE_LIMIT_LABEL == "Above state limit")
row = email._result_to_email_row(SimpleNamespace(
    street_name="Hummock Pond Road", neighborhood="Cisco", laserfiche_doc_id=1, sample_date=date(2025, 8, 14),
    pfas6_sum=23.7, result_status="HIGH-DETECT", older_report=False), "laserfiche")
body = email._build_digest_html("Cisco", [row], "https://example.org/u", "https://example.org/m")
check("email marks a result above 20 ppt 'Above state limit'", ">Above state limit</span>" in body)
check("email never says 'Above MCL'", "Above MCL" not in body)
for name in sorted(p.name for p in (ROOT / "app/templates").glob("*.html")):
    if name == "index-old.html":
        continue
    check(f"{name} never says 'Above MCL'", "Above MCL" not in (ROOT / "app/templates" / name).read_text())

# 2. Sign-up page
client = TestClient(app)
page = client.get("/signup").text
check("no 'continue below' sentence", "continue below" not in page and "If you have a private well" not in page)
check("no multi-select and no Ctrl/Cmd hint", "<select" not in page and "Ctrl/Cmd" not in page)
boxes = re.findall(r'<input type="checkbox" name="neighborhoods" value="([^"]+)"', page)
check("one checkbox per neighborhood", [unescape(b) for b in boxes] == list(get_all_neighborhoods()), boxes)
check("the list sits in a fieldset with a 'Neighborhoods' legend",
      re.search(r'<fieldset class="form-group hood-group">\s*<legend>Neighborhoods</legend>', page) is not None)
check("a link from the map checks its neighborhood",
      "if (nb && b.value === nb) b.checked = true;" in page)
check("submitting with none checked is stopped on the page",
      "Please choose at least one neighborhood." in page and "e.preventDefault();" in page)

# 2b. Manage page: the same checkbox list
manage = (ROOT / "app/templates/manage.html").read_text()
check("manage: no multi-select and no Ctrl/Cmd hint", "<select" not in manage and "Ctrl/Cmd" not in manage)
check("manage: checkboxes, current (and D-16 requested) neighborhoods checked",
      '<input type="checkbox" name="neighborhoods" value="{{ hood }}" {% if hood in current_neighborhoods or hood in (new_neighborhoods or []) %}checked{% endif %}>' in manage
      and '<fieldset class="form-group hood-group">' in manage)
check("manage: submitting with none checked is stopped on the page",
      "Please choose at least one neighborhood." in manage and "e.preventDefault();" in manage)
from app.routers import signup as signup_router  # noqa: E402
html = signup_router.templates.get_template("manage.html").render(
    request=None, expired=False, user=SimpleNamespace(email="someone@example.org"), token="t",
    current_neighborhoods=["Cisco"], all_neighborhoods=["Cisco", "Madaket"], success=None, error="ERR")
check("manage renders Cisco checked, Madaket not, and an error message",
      'value="Cisco" checked>' in html and 'value="Madaket" >' in html and '<div class="error-msg">ERR</div>' in html, html[-1500:])
signup_src = (ROOT / "app/routers/signup.py").read_text()
signup_src = signup_src[signup_src.index("def manage_save("):]
check("manage: an empty save changes nothing (checked before subscriptions are removed)",
      'neighborhoods: list = Form([], alias="neighborhoods"),\n    db: Session = Depends(get_db),\n):\n    user_id = verify_manage_token(token)' in signup_src
      and signup_src.index("    if not neighborhoods:\n        return templates.TemplateResponse(\"manage.html\"")
      < signup_src.index("    # Keep the rows of neighborhoods that stay checked"))

# 3. The server's own check (if the page script is skipped)
app.dependency_overrides[get_db] = lambda: iter([None])
res = client.post("/signup", data={"email": "someone@example.org"})
app.dependency_overrides.clear()
check("no neighborhood: the sign-up page with its message, not a 422",
      res.status_code == 200 and "Please select at least one neighborhood." in res.text, res.status_code)

print(f"\n{len(failures)} failed" if failures else "\nAll plain-label checks passed")
sys.exit(1 if failures else 0)
