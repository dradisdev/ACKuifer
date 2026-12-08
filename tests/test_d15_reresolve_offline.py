"""Offline test: D-15 re-resolves fallback neighborhoods without sending a digest.

Production 2026-12-08: 53 Board of Health results crawled before the sub-map fix
sit under "Nantucket (Island-wide)" though their parcels resolve today. They were
never notified, so moving 34 of them to Madaket would make the next run email the
Madaket subscriber (subscribed before they were discovered) about all 34. Proves:
  1. the plan picks only fallback rows that resolve today (real parcel and
     neighborhood data); overrides and unresolvable parcels are left alone
  2. the risk is real: without notified_at, the Madaket subscriber is eligible
  3. apply sets the neighborhood, and notified_at only where it was empty
  4. a second plan finds nothing (dry run 0)
  5. the real digest engine sends nothing for them, but still sends a new result
  6. a row that changed since the plan stops the whole apply; nothing is written
  7. restore: dry run only reads (no lock, no UPDATE: Postgres refuses both in
     the read-only dry-run session); apply puts every old value back; a row
     changed since the snapshot stops the whole restore
Run: python3 tests/test_d15_reresolve_offline.py
"""
import logging
import os
import sys
import uuid
from datetime import date, datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DATABASE_URL", "postgresql://offline:offline@localhost:1/offline")
logging.disable(logging.CRITICAL)

from sqlalchemy import create_engine  # noqa: E402
from sqlalchemy.orm import sessionmaker  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

from app.config import FALLBACK_NEIGHBORHOOD  # noqa: E402
from app.database import Base  # noqa: E402
from app.geo import reresolve as rr  # noqa: E402
from app.models.results import PfasResult, SourceDiscoveryResult  # noqa: E402
from app.models.scraper import ScrapeRun, SeenDocument  # noqa: E402
from app.models.users import Subscription, User  # noqa: E402
from app.notifications import email, engine  # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(f"{'PASS' if ok else 'FAIL'}: {name}" + ("" if ok else f"  {detail}"))
    if not ok:
        failures.append(name)


def utc(*a):
    return datetime(*a, tzinfo=timezone.utc)


db_engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
Base.metadata.create_all(db_engine, tables=[PfasResult.__table__, SourceDiscoveryResult.__table__,
                                            ScrapeRun.__table__, SeenDocument.__table__,
                                            User.__table__, Subscription.__table__])
Session = sessionmaker(bind=db_engine)
db = Session()

SUBSCRIBED = utc(2026, 3, 16)
user = User(email="operator@example.org", confirmed_at=SUBSCRIBED, created_at=SUBSCRIBED)
db.add(user)
db.flush()
db.add(Subscription(user_id=user.id, neighborhood="Madaket", created_at=SUBSCRIBED))


def result(doc, hood, map_no, parcel, notified=None, override=None, found=utc(2026, 4, 1)):
    db.add(PfasResult(laserfiche_doc_id=doc, map_number=map_no, parcel_number=parcel, neighborhood=hood,
                      street_name="Test Road", sample_date=date(2024, 2, 6), pfas6_sum=5,
                      result_status="DETECT", discovered_at=found, hidden=False, notified_at=notified,
                      parcel_override=override))


result(260046, FALLBACK_NEIGHBORHOOD, "59.4", "140")                    # Arkansas Ave: Madaket
result(260036, FALLBACK_NEIGHBORHOOD, "76.1.3", "219", notified=utc(2026, 5, 1))  # Tom Nevers, notified
result(400241, FALLBACK_NEIGHBORHOOD, "59.4", "134-136")                # range: doesn't resolve
result(302830, FALLBACK_NEIGHBORHOOD, "80", "122.1", override="80 122")  # manual override
result(259994, "Madaket", "59.4", "219", notified=utc(2026, 4, 2))       # already right and notified
db.commit()

# 1. Plan
changes, left = rr.plan_reresolve(db)
check("the plan changes exactly the two resolvable fallback rows",
      [(c["doc"], c["new_neighborhood"]) for c in changes] == [(260036, "Tom Nevers"), (260046, "Madaket")],
      changes)
check("an unresolvable parcel and a manual override are left alone",
      {d for d, _ in left} == {302830, 400241}, left)
check("the plan records the old values",
      all(c["old_neighborhood"] == FALLBACK_NEIGHBORHOOD for c in changes)
      and {c["doc"]: c["old_notified_at"] for c in changes}[260046] is None, changes)

# 2. The risk this guards against
check("without notified_at, the Madaket subscriber would be sent the old result",
      email.is_new_for_subscriber(user, "Madaket", utc(2026, 4, 1)) is True)

# 3. Apply
NOW = utc(2026, 12, 9, 15, 0)
snap = rr.apply_reresolve(db, changes, now=NOW)
rows = {r.laserfiche_doc_id: r for r in db.query(PfasResult).all()}
check("260046 is now Madaket and marked notified",
      rows[260046].neighborhood == "Madaket" and rr._utc(rows[260046].notified_at) == NOW,
      (rows[260046].neighborhood, rows[260046].notified_at))
check("an already-notified row keeps its notified time",
      rows[260036].neighborhood == "Tom Nevers" and rr._utc(rows[260036].notified_at) == utc(2026, 5, 1))
check("rows left alone are unchanged",
      rows[400241].neighborhood == FALLBACK_NEIGHBORHOOD and rows[302830].neighborhood == FALLBACK_NEIGHBORHOOD
      and rows[400241].notified_at is None and rr._utc(rows[259994].notified_at) == utc(2026, 4, 2))
check("the snapshot holds old and new values",
      [(s["doc"], s["new_neighborhood"], s["new_notified_at"]) for s in snap]
      == [(260036, "Tom Nevers", utc(2026, 5, 1).isoformat()), (260046, "Madaket", NOW.isoformat())], snap)

# 4. Dry run after
check("a second plan finds nothing to change", rr.plan_reresolve(db)[0] == [])

# 5. The real digest engine
SENT = []
email.settings.resend_api_key = "test-key"
email.resend.Emails.send = lambda msg: SENT.append(msg)
run = ScrapeRun(id=uuid.uuid4(), source="laserfiche", status="success")
db.add(run)
db.commit()
engine.run_notifications(run.id, db)
check("the next run's digest sends nothing about the re-resolved results",
      not any("Madaket" in m["subject"] for m in SENT), [m["subject"] for m in SENT])
result(431000, "Madaket", "59.4", "141", found=utc(2026, 12, 9))
db.commit()
SENT.clear()
run2 = ScrapeRun(id=uuid.uuid4(), source="laserfiche", status="success")
db.add(run2)
db.commit()
engine.run_notifications(run2.id, db)
check("a genuinely new Madaket result is still sent, alone",
      len(SENT) == 1 and SENT[0]["subject"] == "ACKuifer: 1 new PFAS result in Madaket",
      [m["subject"] for m in SENT])

# 6. A row changed since the plan stops the whole apply
db2_engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
Base.metadata.create_all(db2_engine, tables=[PfasResult.__table__])
db2 = sessionmaker(bind=db2_engine)()
for doc, m, p in ((1, "59.4", "140"), (2, "76.1.3", "219")):
    db2.add(PfasResult(laserfiche_doc_id=doc, map_number=m, parcel_number=p, neighborhood=FALLBACK_NEIGHBORHOOD,
                       discovered_at=utc(2026, 4, 1)))
db2.commit()
plan2, _ = rr.plan_reresolve(db2)
db2.query(PfasResult).filter_by(laserfiche_doc_id=2).update({"notified_at": utc(2026, 12, 1)})
db2.commit()
try:
    rr.apply_reresolve(db2, plan2, now=NOW)
    check("a changed row stops the apply", False, "no conflict raised")
except rr.ReresolveConflict as e:
    check("a changed row stops the apply", "doc 2" in str(e), str(e))
check("and nothing was written, not even the unchanged row",
      db2.query(PfasResult).filter_by(laserfiche_doc_id=1).one().neighborhood == FALLBACK_NEIGHBORHOOD
      and db2.query(PfasResult).filter_by(laserfiche_doc_id=1).one().notified_at is None)

# 7. Restore (on the first database)
from sqlalchemy import event  # noqa: E402
STATEMENTS = []
listener = lambda conn, cur, stmt, *a: STATEMENTS.append(stmt)  # noqa: E731
event.listen(db_engine, "before_cursor_execute", listener)
dry = rr.restore_reresolve(db, snap)
event.remove(db_engine, "before_cursor_execute", listener)
check("restore dry run only reads (no UPDATE), as a read-only session needs",
      STATEMENTS and not any(st.lstrip().upper().startswith("UPDATE") for st in STATEMENTS), STATEMENTS)
check("restore dry run lists both rows and writes nothing",
      dry == [260036, 260046]
      and db.query(PfasResult).filter_by(laserfiche_doc_id=260046).one().neighborhood == "Madaket")
done = rr.restore_reresolve(db, snap, apply=True)
rows = {r.laserfiche_doc_id: r for r in db.query(PfasResult).all()}
check("restore puts back the old neighborhood and notified_at",
      done == [260036, 260046]
      and rows[260046].neighborhood == FALLBACK_NEIGHBORHOOD and rows[260046].notified_at is None
      and rows[260036].neighborhood == FALLBACK_NEIGHBORHOOD
      and rr._utc(rows[260036].notified_at) == utc(2026, 5, 1))
again, _ = rr.plan_reresolve(db)
check("after restore, the plan is the same as the first time",
      [(c["doc"], c["new_neighborhood"], c["old_notified_at"]) for c in again]
      == [(c["doc"], c["new_neighborhood"], c["old_notified_at"]) for c in changes])
snap2 = rr.apply_reresolve(db, again, now=NOW)
db.query(PfasResult).filter_by(laserfiche_doc_id=260036).update({"neighborhood": "Siasconset"})
db.commit()
try:
    rr.restore_reresolve(db, snap2, apply=True)
    check("a row changed since the snapshot stops the restore", False, "no conflict raised")
except rr.ReresolveConflict as e:
    check("a row changed since the snapshot stops the restore", "doc 260036" in str(e), str(e))
check("and nothing was restored",
      db.query(PfasResult).filter_by(laserfiche_doc_id=260046).one().neighborhood == "Madaket")

print()
if failures:
    print(f"{len(failures)} FAILED")
    sys.exit(1)
print("All D-15 re-resolve checks passed")
