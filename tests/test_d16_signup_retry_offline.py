"""Offline test: D-16 an unconfirmed sign-up can retry; the form never reveals who is subscribed.

Production 2026-12-08: an address that signed up but never confirmed got "already
subscribed" forever and no new link (3 Quidnet users, whose links were signed with
an old SECRET_KEY). Proves:
  1. a new address gets a confirmation
  2. an unconfirmed address that signs up again takes its new neighborhoods and,
     an hour later, gets a fresh confirmation; within the hour, no second email
  3. an unsubscribed address is reactivated and confirmed again (as before)
  4. a confirmed address gets a manage link; its subscription is untouched. If it
     asked for a new neighborhood, the email says so and the link opens the manage
     page with it checked and marked; nothing is saved until Save, and the added
     neighborhood only gets results found after the save (D-7). Old links still work.
  5. every case shows the same page, which never says "already subscribed"
  6. the limit is per address, plus a site-wide cap; the limiter never holds an address
  7. D-7 (a): alerts count from the later of subscribing and confirming
Run: python3 tests/test_d16_signup_retry_offline.py
"""
import logging
import os
import re
import sys
import uuid
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DATABASE_URL", "postgresql://offline:offline@localhost:1/offline")
logging.disable(logging.CRITICAL)

from fastapi.testclient import TestClient  # noqa: E402
from sqlalchemy import create_engine  # noqa: E402
from sqlalchemy.orm import sessionmaker  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

from app.config import (SIGNUP_EMAIL_MAX_PER_ADDRESS, SIGNUP_EMAIL_MAX_SITE_WIDE,  # noqa: E402
                        SIGNUP_EMAIL_WINDOW_SECONDS)
from app.database import Base, get_db  # noqa: E402
from app.feedback import RateLimiter  # noqa: E402
from app.main import app  # noqa: E402
from app.models.users import Subscription, User  # noqa: E402
from app.notifications import email  # noqa: E402
from app.routers import signup  # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(f"{'PASS' if ok else 'FAIL'}: {name}" + ("" if ok else f"  {detail}"))
    if not ok:
        failures.append(name)


engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
Base.metadata.create_all(engine, tables=[User.__table__, Subscription.__table__])
Session = sessionmaker(bind=engine)


def _db():
    db = Session()
    try:
        yield db
    finally:
        db.close()


app.dependency_overrides[get_db] = _db
client = TestClient(app)

SENT = []
email.settings.resend_api_key = "test-key"
email.resend.Emails.send = lambda msg: SENT.append(msg)

NOW = [0.0]
signup.signup_email_limiter = RateLimiter(per_visitor=SIGNUP_EMAIL_MAX_PER_ADDRESS,
                                          site_wide=SIGNUP_EMAIL_MAX_SITE_WIDE,
                                          window=SIGNUP_EMAIL_WINDOW_SECONDS, clock=lambda: NOW[0])
HOUR = SIGNUP_EMAIL_WINDOW_SECONDS


def submit(addr, *hoods):
    SENT.clear()
    resp = client.post("/signup", data={"email": addr, "neighborhoods": list(hoods)})
    return resp, list(SENT)


def user(addr):
    with Session() as db:
        u = db.query(User).filter_by(email=addr).one()
        return u, sorted(s.neighborhood for s in u.subscriptions), [s.created_at for s in u.subscriptions]


pages = {}

# 1. New address
r, sent = submit("new@example.org", "Quidnet")
pages["new"] = r.text.replace("new@example.org", "ADDR")
check("a new address gets one confirmation", [m["subject"] for m in sent] == ["Confirm your ACKuifer subscription"],
      sent)

# 2. The same unconfirmed address again
NOW[0] += 60
r, sent = submit("new@example.org", "Madaket")
pages["unconfirmed, within the hour"] = r.text.replace("new@example.org", "ADDR")
u, hoods, _ = user("new@example.org")
check("within the hour: no second email", sent == [], [m["subject"] for m in sent])
check("its subscriptions become the new choice", hoods == ["Madaket"], hoods)
check("it stays unconfirmed", u.confirmed_at is None)
NOW[0] += HOUR
r, sent = submit("new@example.org", "Madaket", "Surfside")
pages["unconfirmed, retry"] = r.text.replace("new@example.org", "ADDR")
check("an hour later: a fresh confirmation", [m["subject"] for m in sent] == ["Confirm your ACKuifer subscription"],
      sent)
check("which names the new neighborhoods", sent and "Madaket, Surfside" in sent[0]["html"])
token = signup.generate_confirm_token(str(user("new@example.org")[0].id))
# (The /confirm and /manage pages look users up by a text id, which Postgres accepts
# and SQLite's UUID column doesn't, so the tokens are checked directly here.)
uid = str(user("new@example.org")[0].id)
check("its link carries a valid confirm token for this user", sent and f"/confirm/{token}" in sent[0]["html"]
      and signup.verify_confirm_token(token) == uid)
with Session() as db:
    db.query(User).filter_by(email="new@example.org").update({"confirmed_at": datetime.now(timezone.utc)})
    db.commit()

# 3. An unsubscribed address
with Session() as db:
    old = User(email="gone@example.org", confirmed_at=datetime(2026, 3, 1, tzinfo=timezone.utc),
               unsubscribed_at=datetime(2026, 6, 1, tzinfo=timezone.utc))
    db.add(old)
    db.flush()
    db.add(Subscription(user_id=old.id, neighborhood="Cisco"))
    db.commit()
r, sent = submit("gone@example.org", "Polpis")
pages["unsubscribed"] = r.text.replace("gone@example.org", "ADDR")
u, hoods, _ = user("gone@example.org")
check("an unsubscribed address is reactivated, unconfirmed, with its new choice",
      u.unsubscribed_at is None and u.confirmed_at is None and hoods == ["Polpis"], (u.unsubscribed_at, hoods))
check("and gets a confirmation", [m["subject"] for m in sent] == ["Confirm your ACKuifer subscription"])

# 4. A confirmed address
with Session() as db:
    ok = User(email="ok@example.org", mobile="+15085550100",
              confirmed_at=datetime(2026, 3, 16, 3, 14, tzinfo=timezone.utc))
    db.add(ok)
    db.flush()
    db.add(Subscription(user_id=ok.id, neighborhood="Surfside",
                        created_at=datetime(2026, 3, 16, 3, 12, tzinfo=timezone.utc)))
    db.commit()
before = user("ok@example.org")
r, sent = submit("ok@example.org", "Town")
pages["confirmed"] = r.text.replace("ok@example.org", "ADDR")
after = user("ok@example.org")
check("a confirmed address gets a manage link, not a confirmation",
      [m["subject"] for m in sent] == ["Add Town to your ACKuifer alerts"]
      and "/manage?token=" in sent[0]["html"] and "/confirm/" not in sent[0]["html"], sent)
html = sent[0]["html"] if sent else ""
check("asking for a new neighborhood: the email says so (approved wording)",
      "Someone, most likely you, asked to add <strong>Town</strong> to the ACKuifer alerts for this address. "
      "You're currently receiving alerts for <strong>Surfside</strong>." in html
      and "To add Town, tap the button below. Surfside and Town will both be checked. Review them and tap Save." in html
      and "Review my alerts" in html and "continue as before" not in html)
check("the 'add' email: heading 'Add Town to your alerts'",
      ">Add Town to your alerts</h2>" in html and "You're already subscribed" not in html)
check("its subscription, mobile and confirmation are untouched",
      after[1] == before[1] == ["Surfside"] and after[2] == before[2]
      and after[0].mobile == "+15085550100" and after[0].confirmed_at == before[0].confirmed_at)
link = re.search(r"/manage\?token=([^\"&]+)", html)
add_token = link.group(1) if link else ""
check("its manage link is for this user and carries Town",
      signup.verify_manage_request(add_token) == (str(after[0].id), ["Town"]))
NOW[0] += 60
r, sent = submit("ok@example.org", "Town")
pages["confirmed, within the hour"] = r.text.replace("ok@example.org", "ADDR")
check("a confirmed address within the hour: no second email", sent == [])

# 4a. A confirmed address asking only for what it has: the earlier approved wording
NOW[0] += HOUR
r, sent = submit("ok@example.org", "Surfside")
pages["confirmed, nothing new"] = r.text.replace("ok@example.org", "ADDR")
html = sent[0]["html"] if sent else ""
check("nothing new asked for: the approved 'continue as before' wording",
      "Someone, most likely you, entered this address on the ACKuifer sign-up form. You're already receiving "
      "ACKuifer Alerts for <strong>Surfside</strong>, and they'll continue as before." in html
      and "Manage my alerts" in html and "asked to add" not in html)
check("and keeps its subject and heading",
      [m["subject"] for m in sent] == ["Manage your ACKuifer alerts"] and ">You're already subscribed</h2>" in html)
link = re.search(r"/manage\?token=([^\"&]+)", html)
check("and its link carries no request", link and signup.verify_manage_request(link.group(1)) == (str(after[0].id), []))

# 4b. The manage page. (SQLite's UUID column needs a UUID, not the text id Postgres
# accepts, so the real token check is wrapped to hand the page a UUID.)
_real_request, _real_verify = signup.verify_manage_request, signup.verify_manage_token


def _as_uuid(uid):
    return uuid.UUID(uid) if uid else uid


signup.verify_manage_request = lambda t: (lambda u, a: (_as_uuid(u), a))(*_real_request(t))
signup.verify_manage_token = lambda t: _as_uuid(_real_verify(t))


def manage_page(token):
    page = client.get(f"/manage?token={token}").text
    checked = re.findall(r'value="([^"]+)" checked>', page)
    return page, checked


old_token = signup.generate_manage_token(str(after[0].id))  # a link sent before this change
page, checked = manage_page(old_token)
check("an old-style link still opens the page with Surfside only, nothing marked",
      checked == ["Surfside"] and "ready to add" not in page and "(new, tap Save to add)" not in page, checked)
page, checked = manage_page(add_token)
check("the emailed link: Surfside and Town checked", checked == ["Surfside", "Town"], checked)
check("the button reads 'Save'", '<button type="submit" class="btn-primary">Save</button>' in page)
check("with the approved note above the list",
      "Town is ready to add. Review your neighborhoods and tap Save." in page)
check("and Town alone marked '(new, tap Save to add)'",
      page.count("(new, tap Save to add)") == 1
      and re.search(r'value="Town" checked> Town <span class="new-tag">\(new, tap Save to add\)</span>', page))
check("opening the link saves nothing", user("ok@example.org")[1] == ["Surfside"])
page, checked = manage_page(signup.generate_manage_token(str(after[0].id), add=["Town", "Polpis", "Atlantis", "Surfside"]))
check("several: 'Town and Polpis are ready to add'; unknown and current names dropped",
      "Town and Polpis are ready to add." in page and page.count("(new, tap Save to add)") == 2
      and checked == ["Polpis", "Surfside", "Town"] and "Atlantis" not in page, checked)
check("a tampered link is refused", "This manage link has expired" in manage_page(add_token[:-2] + "xx")[0])

saved_at = datetime.now(timezone.utc)
page = client.post(f"/manage/{add_token}", data={"neighborhoods": ["Surfside", "Town"]}).text
check("tapping Save adds Town", user("ok@example.org")[1] == ["Surfside", "Town"])
with Session() as db:
    subs = {x.neighborhood: x for x in db.query(User).filter_by(email="ok@example.org").one().subscriptions}
    surfside_start, surfside_primary = subs["Surfside"].created_at, subs["Surfside"].is_primary
check("Save keeps Surfside's row: its start date is unchanged (and it stays primary)",
      surfside_start == before[2][0] and surfside_primary, (surfside_start, before[2]))
check("after saving, nothing is marked new",
      "Subscriptions updated successfully." in page and "(new, tap Save to add)" not in page)

# D-7 for a neighborhood added this way: only results found after the save
with Session() as db:
    saved = db.query(User).filter_by(email="ok@example.org").one()
    _ = saved.subscriptions
check("Town counts from when it was saved",
      abs((email.subscription_cutoff(saved, "Town") - saved_at).total_seconds()) < 60)
check("so older Town results aren't emailed (no backlog)",
      not email.is_new_for_subscriber(saved, "Town", saved_at - timedelta(days=1))
      and not email.is_new_for_subscriber(saved, "Town", datetime(2026, 4, 1, tzinfo=timezone.utc)))
check("and Town results found after the save are",
      email.is_new_for_subscriber(saved, "Town", saved_at + timedelta(minutes=5)))
check("a Surfside result found before the save but after subscribing is still emailed",
      email.is_new_for_subscriber(saved, "Surfside", datetime(2026, 4, 1, tzinfo=timezone.utc)))
signup.verify_manage_request, signup.verify_manage_token = _real_request, _real_verify

# 5. Same page every time
first = pages["new"]
check("every case shows the same page", all(p == first for p in pages.values()),
      [k for k, p in pages.items() if p != first])
check("the page never says 'already subscribed'", "already subscribed" not in first.lower().replace(
    "if this address is already subscribed", ""))
check("the page says to look for an email", "Look for an email from ACKuifer at:" in first and "ADDR" in first)
r, _ = submit("not-an-address", "Town")
check("an invalid address still gets the form's error", "Please enter a valid email address." in r.text)

# 6. Limits
NOW[0] += HOUR
check("addresses don't share a limit",
      submit("a@example.org", "Town")[1] != [] and submit("b@example.org", "Town")[1] != [])
check("the limiter never holds an address",
      not any("@" in k for k in signup.signup_email_limiter._visitors))
signup.signup_email_limiter = RateLimiter(per_visitor=1, site_wide=2, window=HOUR, clock=lambda: NOW[0])
NOW[0] += HOUR
s1, s2, s3 = (submit(a, "Town")[1] for a in ("c@example.org", "d@example.org", "e@example.org"))
check("the site-wide cap stops a third email in the hour", s1 and s2 and s3 == [])
check("but the sign-up is still saved, so it can retry", user("e@example.org")[1] == ["Town"])

# 7. D-7 (a): alerts count from the later of subscribing and confirming
t = lambda *a: datetime(*a, tzinfo=timezone.utc)  # noqa: E731


class _U:
    def __init__(self, confirmed, *subs):
        self.confirmed_at = confirmed
        self.subscriptions = [type("S", (), {"neighborhood": h, "created_at": c})() for h, c in subs]


late = _U(t(2026, 12, 9), ("Quidnet", t(2026, 3, 16)))
check("a late confirmation counts from confirming", email.subscription_cutoff(late, "Quidnet") == t(2026, 12, 9))
check("so results found before it aren't sent",
      not email.is_new_for_subscriber(late, "Quidnet", t(2026, 4, 1))
      and email.is_new_for_subscriber(late, "Quidnet", t(2026, 12, 10)))
prod_like = _U(t(2026, 3, 16, 3, 14, 54), ("Surfside", t(2026, 3, 16, 3, 12, 52)))
check("production's subscriber (confirmed 2 minutes after subscribing) still gets 260024 (found Apr 1)",
      email.is_new_for_subscriber(prod_like, "Surfside", t(2026, 4, 1)))
edited = _U(t(2026, 3, 16), ("Madaket", t(2026, 11, 1)))
check("a neighborhood added later on the manage page counts from when it was added",
      email.subscription_cutoff(edited, "Madaket") == t(2026, 11, 1))
check("an unknown neighborhood has no cutoff", email.subscription_cutoff(edited, "Town") is None)

app.dependency_overrides.clear()
print()
if failures:
    print(f"{len(failures)} FAILED")
    sys.exit(1)
print("All D-16 sign-up retry checks passed")
