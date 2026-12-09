"""D-15: re-resolve the neighborhood of Board of Health results stored under the fallback.

Results crawled before the sub-map fix (May 2026) were stored under
FALLBACK_NEIGHBORHOOD because their parcel lookup failed; a later backfill
corrected their map and parcel numbers but not their neighborhood. Their map
pins are already right (the map computes coordinates from map and parcel), so
only the stored neighborhood is wrong.

Those results were never notified: nobody subscribes to the fallback, and a
digest with no subscribers marks nothing. Moved into a subscribed neighborhood,
the next run's digest would send them as new (D-7 compares discovery time with
when the subscription was made). So the same change sets notified_at, as D-7
already does for results no subscriber is eligible for.

Used by the private operator script scripts/d15_reresolve_neighborhood.py.
"""
from datetime import datetime, timezone
from typing import Callable, Optional

from sqlalchemy.orm import load_only

from app.config import FALLBACK_NEIGHBORHOOD
from app.geo import resolve_location
from app.models.results import PfasResult


# Only the columns this uses, so it also runs on a database that hasn't had a
# later migration yet (production before the second promotion has no lab_estimate).
_COLUMNS = load_only(PfasResult.laserfiche_doc_id, PfasResult.map_number, PfasResult.parcel_number,
                     PfasResult.neighborhood, PfasResult.street_name, PfasResult.hidden,
                     PfasResult.notified_at, PfasResult.parcel_override)


class ReresolveConflict(Exception):
    """A row no longer holds the values the plan or snapshot expects; nothing was written."""


def _utc(value: Optional[datetime]) -> Optional[datetime]:
    if value is None:
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _iso(value: Optional[datetime]) -> Optional[str]:
    value = _utc(value)
    return value.isoformat() if value else None


def plan_reresolve(db, resolve: Callable = resolve_location) -> tuple[list, list]:
    """(changes, left_alone) for every Board of Health result under the fallback.

    A change is a dict: doc, map_number, parcel_number, street_name, hidden,
    old_neighborhood, new_neighborhood, old_notified_at (ISO or None).
    left_alone lists (doc, reason) for rows that stay as they are.
    """
    changes, left_alone = [], []
    rows = (db.query(PfasResult)
            .options(_COLUMNS)
            .filter(PfasResult.neighborhood == FALLBACK_NEIGHBORHOOD)
            .order_by(PfasResult.laserfiche_doc_id)
            .all())
    for r in rows:
        if r.parcel_override:
            left_alone.append((r.laserfiche_doc_id, f"manual parcel override ({r.parcel_override})"))
            continue
        if not r.map_number or not r.parcel_number:
            left_alone.append((r.laserfiche_doc_id, "no map or parcel number"))
            continue
        geo = resolve(r.map_number, r.parcel_number)
        if not geo or geo.get("neighborhood") in (None, FALLBACK_NEIGHBORHOOD):
            left_alone.append((r.laserfiche_doc_id,
                               f"parcel '{r.map_number} {r.parcel_number}' does not resolve"))
            continue
        changes.append({
            "doc": r.laserfiche_doc_id,
            "map_number": r.map_number,
            "parcel_number": r.parcel_number,
            "street_name": r.street_name,
            "hidden": bool(r.hidden),
            "old_neighborhood": r.neighborhood,
            "new_neighborhood": geo["neighborhood"],
            "old_notified_at": _iso(r.notified_at),
        })
    return changes, left_alone


def _locked(db, doc: int, lock: bool = True) -> PfasResult:
    """The row for doc, locked for the write. A dry run passes lock=False: Postgres
    refuses SELECT ... FOR UPDATE in the read-only session a dry run uses."""
    query = db.query(PfasResult).options(_COLUMNS).filter(PfasResult.laserfiche_doc_id == doc)
    row = (query.with_for_update() if lock else query).one_or_none()
    if row is None:
        raise ReresolveConflict(f"doc {doc}: row not found")
    return row


def apply_reresolve(db, changes: list, now: Optional[datetime] = None) -> list:
    """Write the planned changes in one transaction and commit; return the snapshot rows.

    Each row must still hold its planned old neighborhood and notified_at, or
    everything is rolled back (ReresolveConflict). notified_at is set to `now`
    only where it is empty; a row already notified keeps its time.
    """
    now = _utc(now or datetime.now(timezone.utc))
    snapshot = []
    try:
        for c in changes:
            row = _locked(db, c["doc"])
            if row.neighborhood != c["old_neighborhood"] or _iso(row.notified_at) != c["old_notified_at"]:
                raise ReresolveConflict(
                    f"doc {c['doc']}: now {row.neighborhood!r} / notified {_iso(row.notified_at)}, "
                    f"planned from {c['old_neighborhood']!r} / {c['old_notified_at']}")
            row.neighborhood = c["new_neighborhood"]
            if row.notified_at is None:
                row.notified_at = now
            snapshot.append({**c, "new_notified_at": _iso(row.notified_at)})
        db.commit()
    except Exception:
        db.rollback()
        raise
    return snapshot


def restore_reresolve(db, snapshot: list, apply: bool = False) -> list:
    """Put back the old neighborhood and notified_at for every row in a snapshot.

    A row is restored only if it still holds exactly what the snapshot wrote;
    otherwise nothing is written (ReresolveConflict). Without apply, only checks
    each row (no lock, no change): it runs in a read-only session. Returns the
    docs that are (or would be) restored.
    """
    done = []
    try:
        for s in snapshot:
            row = _locked(db, s["doc"], lock=apply)
            if row.neighborhood != s["new_neighborhood"] or _iso(row.notified_at) != s["new_notified_at"]:
                raise ReresolveConflict(
                    f"doc {s['doc']}: now {row.neighborhood!r} / notified {_iso(row.notified_at)}, "
                    f"snapshot wrote {s['new_neighborhood']!r} / {s['new_notified_at']}")
            if apply:
                row.neighborhood = s["old_neighborhood"]
                row.notified_at = datetime.fromisoformat(s["old_notified_at"]) if s["old_notified_at"] else None
            done.append(s["doc"])
        if apply:
            db.commit()
        else:
            db.rollback()
    except Exception:
        db.rollback()
        raise
    return done
