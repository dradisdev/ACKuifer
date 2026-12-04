"""Offline test of F-1: soft-launch banner and feedback form. No network, no database server.

  1. the table and model hold no IP address (privacy page promise)
  2. the form: topics, the page it came from (path only), honeypot field
  3. a submission is saved, emailed with its topic in the subject, and shown in /admin
  4. honeypot submissions are dropped; bad input is refused with a message
  5. rate limits: per visitor and site-wide, counted in memory under a hash, never the IP
  6. the banner on the homepage and the map; Terms and Privacy link to the form, no address
Run: python3 tests/test_feedback_offline.py
"""
import io
import logging
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DATABASE_URL", "postgresql://offline:offline@127.0.0.1:1/offline")

from fastapi.testclient import TestClient  # noqa: E402
from sqlalchemy import create_engine  # noqa: E402
from sqlalchemy.orm import sessionmaker  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

from app import feedback as fb  # noqa: E402
from app.config import (  # noqa: E402
    ANALYTICS_EVENTS,
    FEEDBACK_MAX_PER_VISITOR,
    FEEDBACK_PATH,
    FEEDBACK_TOPICS,
)
from app.database import Base, get_db  # noqa: E402
from app.main import app  # noqa: E402
from app.models.feedback import Feedback  # noqa: E402
from app.notifications import email  # noqa: E402
from app.routers import admin, feedback as feedback_router  # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(f"{'PASS' if ok else 'FAIL'}: {name}" + ("" if ok else f"  {detail}"))
    if not ok:
        failures.append(name)


# 1. No IP address anywhere in the stored shape
cols = [c.name for c in Feedback.__table__.columns]
check("model columns are exactly id, created_at, topic, message, page, email",
      cols == ["id", "created_at", "topic", "message", "page", "email"], cols)
migration = (ROOT / "migrations/005_add_feedback.py").read_text()
create = re.search(r"CREATE TABLE IF NOT EXISTS feedback \(.*?\)\"", migration, re.S).group(0)
check("migration 005 creates no IP column", not re.search(r"\bip\b|addr|remote|client", create, re.I), create)
check("migration 005 needs --expect-env and checks identity",
      "--expect-env" in migration and "verify_db_identity(conn, args.expect_env" in migration)

# Test database and stand-ins
engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
Base.metadata.create_all(engine, tables=[Feedback.__table__])
Session = sessionmaker(bind=engine)


def _db():
    db = Session()
    try:
        yield db
    finally:
        db.close()


app.dependency_overrides[get_db] = _db
sent = []
email.settings.resend_api_key, email.settings.operator_email = "test-key", "operator@example.org"
email.resend.Emails.send = lambda msg: sent.append(msg)
log = io.StringIO()
handler = logging.StreamHandler(log)
logging.getLogger().addHandler(handler)
logging.getLogger().setLevel(logging.DEBUG)
client = TestClient(app, follow_redirects=False)
IP = "203.0.113.77"


def post(ip=IP, **data):
    body = {"topic": "general", "message": "Hello", "email": "", "page": "/map", **data}
    return client.post(FEEDBACK_PATH, data=body, headers={"x-forwarded-for": f"198.51.100.1, {IP if ip is None else ip}"})


# 2. The form
page = client.get(FEEDBACK_PATH, headers={"referer": "http://testserver/map?neighborhood=Cisco#x"}).text
check("form opened from the map records the page as /map (no query string)",
      '<input type="hidden" name="page" value="/map">' in page, re.findall(r'name="page" value="[^"]*"', page))
check("a dropdown with the three topics, General feedback chosen by default (operator 2026-12-03)",
      '<select id="topic" name="topic">' in page and 'type="radio"' not in page
      and re.findall(r'<option value="(\w+)"', page) == ["general", "result", "request"]
      and re.search(r'<option value="general" selected>General feedback</option>', page) is not None
      and [FEEDBACK_TOPICS[k] for k in ("general", "result", "request")] == ["General feedback", "A result looks wrong", "Question or request"]
      and all(label in page for label in FEEDBACK_TOPICS.values()))
check("the 'What's this about?' question is asked", "What&#39;s this about?" in page or "What's this about?" in page)
check("honeypot field is in the form, hidden from people",
      'name="website" tabindex="-1"' in page and 'class="hp" aria-hidden="true"' in page)
check("a link with ?topic=request preselects that topic",
      re.search(r'<option value="request" selected>', client.get(f"{FEEDBACK_PATH}?topic=request").text) is not None)
check("a page on another site is not recorded",
      'name="page" value=""' in client.get(FEEDBACK_PATH, headers={"referer": "https://evil.example/x"}).text)
check("the page tells people what is kept, linking Privacy",
      "We keep your message, what it's about, the page you came from" in page and 'href="/privacy"' in page)

# 3. A real submission
r = post(topic="result", message="The value on Squam Road looks <b>wrong</b>.", email="Someone@Example.org",
         page="https://testserver/map?neighborhood=Squam")
check("a submission redirects to the thank-you view", r.status_code == 303 and r.headers["location"] == f"{FEEDBACK_PATH}?sent=1",
      (r.status_code, r.headers.get("location")))
with Session() as db:
    rows = db.query(Feedback).all()
check("it is saved with topic, message, page (path only) and email",
      len(rows) == 1 and rows[0].topic == "result" and rows[0].page == "/map"
      and rows[0].email == "someone@example.org" and "Squam Road" in rows[0].message,
      [(x.topic, x.page, x.email) for x in rows])
check("the saved row holds no IP address", all(IP not in str(getattr(rows[0], c)) for c in cols))
check("the operator is emailed, topic in the subject", len(sent) == 1
      and sent[0]["subject"] == "ACKuifer feedback: A result looks wrong" and sent[0]["to"] == ["operator@example.org"], sent)
r2 = post(topic="request", message="Please remove my email.", ip="203.0.113.70")
check("Question or request: its label leads the subject", sent[-1]["subject"] == "ACKuifer feedback: Question or request", sent[-1]["subject"])
check("a reply goes straight to the sender", sent and sent[0].get("reply_to") == "someone@example.org")
check("the email escapes the message and names the page",
      sent and "&lt;b&gt;wrong&lt;/b&gt;" in sent[0]["html"] and "Sent from: /map" in sent[0]["html"])
thanks = client.get(f"{FEEDBACK_PATH}?sent=1").text
check("thank-you view", "Thank you." in thanks and "<textarea" not in thanks)
check("the thank-you view fires Feedback Submit (production analytics only)",
      ANALYTICS_EVENTS["feedback_submit"] == "Feedback Submit"
      and '{% if sent %}{% set analytics_event = "feedback_submit" %}{% endif %}' in (ROOT / "app/templates/feedback.html").read_text())

# no email given, unknown topic -> general, no reply_to
post(topic="nonsense", message="Nice site", ip="203.0.113.78")
with Session() as db:
    last = db.query(Feedback).order_by(Feedback.id.desc()).first()
check("an unknown topic is stored as general; no email is fine", last.topic == "general" and last.email is None)
check("no reply_to without an address", "reply_to" not in sent[-1])

# email failure: still saved
email.resend.Emails.send = lambda msg: (_ for _ in ()).throw(RuntimeError("down"))
post(message="Saved even if the email fails", ip="203.0.113.79")
email.resend.Emails.send = lambda msg: sent.append(msg)
with Session() as db:
    check("a failed email still saves the feedback (admin list is the record)",
          db.query(Feedback).filter(Feedback.message == "Saved even if the email fails").count() == 1)

# 4. Honeypot and bad input
before = len(sent)
with Session() as db:
    n0 = db.query(Feedback).count()
r = post(message="Buy now", website="http://spam.example", ip="203.0.113.80")
with Session() as db:
    n1 = db.query(Feedback).count()
check("honeypot filled: looks sent, nothing saved or emailed",
      r.status_code == 303 and n1 == n0 and len(sent) == before)
r = post(message="   ", ip="203.0.113.81")
check("an empty message is refused with a message", r.status_code == 400 and "Please write a message." in r.text)
r = post(message="Hi", email="not-an-email", ip="203.0.113.81")
check("a bad email is refused, the message kept in the form",
      r.status_code == 400 and "doesn&#39;t look right" in r.text and ">Hi</textarea>" in r.text)
r = post(message="x" * 2001, ip="203.0.113.81")
check("an over-long message is refused", r.status_code == 400 and "under 2000 characters" in r.text)

# 5. Rate limits
fb.limiter = fb.RateLimiter()
feedback_router.limiter = fb.limiter
codes = [post(message=f"m{i}", ip="203.0.113.90").status_code for i in range(FEEDBACK_MAX_PER_VISITOR + 1)]
check(f"one visitor: {FEEDBACK_MAX_PER_VISITOR} an hour, then a polite refusal",
      codes == [303] * FEEDBACK_MAX_PER_VISITOR + [429], codes)
check("another visitor is not affected", post(message="other", ip="203.0.113.91").status_code == 303)
r = post(message="again", ip="203.0.113.90")
check("the refusal keeps the message and explains", r.status_code == 429 and "try again in an hour" in r.text
      and ">again</textarea>" in r.text)
now = [0.0]
lim = fb.RateLimiter(per_visitor=2, site_wide=3, window=100, clock=lambda: now[0])
got = [lim.allow("a"), lim.allow("a"), lim.allow("a"), lim.allow("b"), lim.allow("c")]
check("site-wide cap holds even across different visitors", got == [True, True, False, True, False], got)
now[0] = 100.0
check("counts expire after the window, and old visitors are forgotten",
      lim.allow("c") and set(lim._visitors) == {"c"}, dict(lim._visitors))


class _Req:
    def __init__(self, headers, host="10.0.0.1"):
        self.headers = headers
        self.client = type("C", (), {"host": host})()


key = fb.visitor_key(_Req({"x-forwarded-for": f"1.2.3.4, {IP}"}))
check("the visitor key is a hash, not the address", IP not in key and len(key) == 64)
check("the key follows the address Railway's proxy added (the last hop)",
      key == fb.visitor_key(_Req({"x-forwarded-for": f"9.9.9.9, {IP}"})) and key != fb.visitor_key(_Req({"x-forwarded-for": "9.9.9.9"})))
check("no IP address was logged", IP not in log.getvalue() and "203.0.113.90" not in log.getvalue())
for raw, want in (("/map", "/map"), ("https://testserver/terms?x=1#y", "/terms"), ("//evil.example/x", None),
                  ("javascript:alert(1)", None), ("https://other.example/map", None), ("", None)):
    check(f"page_from({raw!r}) -> {want!r}", fb.page_from(raw, "testserver") == want, fb.page_from(raw, "testserver"))

# 3b. /admin lists and deletes
admin._is_authenticated = lambda request: True
from app.routers.admin import templates as admin_templates  # noqa: E402
with Session() as db:
    db.add(Feedback(topic="request", message="<script>alert(1)</script> please delete me", page="/privacy"))
    db.commit()
    items = db.query(Feedback).order_by(Feedback.created_at.desc(), Feedback.id.desc()).all()
    html = admin_templates.get_template("admin.html").render(
        request=None, message=None, todo_count=0, hidden_lf=[], hidden_sd=[],
        lf_status={"healthy": True}, sd_status={"healthy": True}, lf_errors=[], held_reports=[], sd_errors=[],
        geocode_queue=[], discrepancy_queue=[], discrepancy_tol=0, total_confirmed=0, with_mobile=0,
        hood_counts=[], config_map={}, deadmans_window=7, feedback=items, feedback_topics=FEEDBACK_TOPICS)
    newest = items[0].id
check("admin lists feedback in the Subscribers tab with its count",
      re.search(r'<section class="tab-panel" id="subscribers".*id="feedback".*Feedback \(\d+\)', html, re.S) is not None)
check("admin shows the topic label and escapes the message",
      "Question or request" in html and "&lt;script&gt;alert(1)&lt;/script&gt;" in html and "<script>alert(1)" not in html)
r = client.post("/admin/feedback/delete", data={"feedback_id": str(newest)})
with Session() as db:
    gone = db.get(Feedback, newest) is None
check("admin can delete one", gone and r.headers["location"] == f"/admin?msg=feedback-deleted&ref={newest}#feedback",
      r.headers.get("location"))
r = client.post("/admin/feedback/delete", data={"feedback_id": str(newest)})
check("deleting it again says it's gone", "msg=feedback-gone" in r.headers["location"])

# 6. Banner and contact links
home, map_page = client.get("/").text, client.get("/map").text
for name, html in (("homepage", home), ("map", map_page)):
    check(f"{name} shows the banner linking to the form",
          re.search(r'class="feedback-banner".*?ACKuifer is new\.\s*<a href="/feedback"[^>]*>Tell us what you think\.</a>', html, re.S)
          is not None)
    check(f"{name} banner has no close button", "feedback-banner" in html and "dismiss" not in html.lower().split("feedback-banner")[1][:600])
for path in ("/terms", "/privacy"):
    html = client.get(path).text
    check(f"{path}: feedback form link, no email address", 'href="/feedback' in html and "mailto:" not in html
          and "hello@" not in html)
check("no template shows the hello@ address", not any("hello@" in p.read_text() for p in (ROOT / "app/templates").glob("*.html")))

logging.getLogger().removeHandler(handler)
app.dependency_overrides.clear()
print(f"\n{len(failures)} failed" if failures else "\nAll feedback checks passed")
sys.exit(1 if failures else 0)
