"""Offline test: D-16 an unconfirmed sign-up can retry; the form never reveals who is subscribed.

Production 2026-12-08: an address that signed up but never confirmed got "already
subscribed" forever and no new link (3 Quidnet users, whose links were signed with
an old SECRET_KEY). Proves:
  1. a new address gets a confirmation
  2. an unconfirmed address that signs up again takes its new neighborhoods and,
     an hour later, gets a fresh confirmation; within the hour, no second email
  3. an unsubscribed address is reactivated and confirmed again (as before)
  4. a confirmed address gets a manage link; its subscription is untouched
  5. every case shows the same page, which never says "already subscribed"
  6. the limit is per address, plus a site-wide cap; the limiter never holds an address
  7. D-7 (a): alerts count from the later of subscribing and confirming
Run: python3 tests/test_d16_signup_retry_offline.py
"""
import logging
import os
import sys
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
      [m["subject"] for m in sent] == ["Manage your ACKuifer alerts"]
      and "/manage?token=" in sent[0]["html"] and "/confirm/" not in sent[0]["html"], sent)
check("the email names its current neighborhoods and says they continue",
      sent and "Surfside" in sent[0]["html"] and "they'll continue as before" in sent[0]["html"])
check("its subscription, mobile and confirmation are untouched",
      after[1] == before[1] == ["Surfside"] and after[2] == before[2]
      and after[0].mobile == "+15085550100" and after[0].confirmed_at == before[0].confirmed_at)
manage_token = signup.generate_manage_token(str(after[0].id))
check("the manage link carries a valid manage token for this user", sent and manage_token in sent[0]["html"]
      and signup.verify_manage_token(manage_token) == str(after[0].id))
NOW[0] += 60
r, sent = submit("ok@example.org", "Town")
pages["confirmed, within the hour"] = r.text.replace("ok@example.org", "ADDR")
check("a confirmed address within the hour: no second email", sent == [])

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
