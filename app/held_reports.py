"""Reports held for hand entry (D-10): no certified total could be read.

A held report is a seen_documents row (so it isn't re-read every run) with
parse_status "held" and its details as JSON in error_message. Nothing about it
is public until the operator publishes it in /admin. No migration needed.
"""

import json
import logging
from decimal import Decimal
from typing import Optional

from app.config import (
    FALLBACK_NEIGHBORHOOD,
    MCL,
    PARSE_STATUS_DISMISSED,
    PARSE_STATUS_HELD,
    classify_result_status,
)
from app.models.results import PfasResult
from app.models.scraper import SeenDocument

logger = logging.getLogger(__name__)


def _details(row) -> dict:
    try:
        data = json.loads(row.error_message or "")
        return data if isinstance(data, dict) else {"reason": str(data)}
    except ValueError:
        return {"reason": row.error_message or "unknown"}


def hold_report(db, doc_id: str, reason: str, **details) -> None:
    row = db.query(SeenDocument).filter_by(doc_key=doc_id).first()
    if not row:
        row = SeenDocument(doc_key=doc_id, source="laserfiche")
        db.add(row)
    row.parse_status = PARSE_STATUS_HELD
    row.error_message = json.dumps({"reason": reason, "alerted": False, **details})
    db.commit()


def _held_rows(db):
    return (
        db.query(SeenDocument)
        .filter(SeenDocument.source == "laserfiche", SeenDocument.parse_status == PARSE_STATUS_HELD)
        .order_by(SeenDocument.discovered_at.desc())
        .all()
    )


def list_held(db) -> list:
    return [{"doc_id": row.doc_key, "held_at": row.discovered_at, **_details(row)} for row in _held_rows(db)]


def send_held_alert(db) -> int:
    """Email the operator once about held reports not yet announced.

    A failed send leaves them unannounced, so the next run tries again.
    """
    from app.notifications.email import send_held_reports_alert

    held = _held_rows(db)
    new = [row for row in held if not _details(row).get("alerted")]
    if not new:
        logger.info("Held-report alert: nothing new to send (%d held, all already announced)", len(held))
        return 0
    if not send_held_reports_alert([(row.doc_key, _details(row).get("reason", "")) for row in new]):
        logger.error("Held-report alert was not sent; will retry next run")
        return 0
    for row in new:
        row.error_message = json.dumps({**_details(row), "alerted": True})
    db.commit()
    logger.info("Held-report alert sent for %d report(s) (%d held in all)", len(new), len(held))
    return len(new)


def parse_total(raw: str) -> Optional[float]:
    """A certified total as typed: "ND" or a number. None if it is neither."""
    text = (raw or "").strip()
    if text.upper() == "ND":
        return 0.0
    try:
        value = float(text)
    except ValueError:
        return None
    return value if 0 <= value < float("inf") else None


def preview_held(db, doc_id: str, total: float, sample_date, street_name, trace: bool) -> Optional[dict]:
    """Exactly what publishing would store and show, or None if the report isn't waiting."""
    from app.geo import resolve_location

    row = db.query(SeenDocument).filter_by(doc_key=doc_id, parse_status=PARSE_STATUS_HELD).first()
    if not row or not doc_id.isdigit() or db.query(PfasResult).filter_by(laserfiche_doc_id=int(doc_id)).first():
        return None
    details = _details(row)
    map_number, parcel_number = details.get("map_number"), details.get("parcel_number")
    geo = resolve_location(map_number, parcel_number)
    same_parcel = db.query(PfasResult).filter_by(
        map_number=map_number, parcel_number=parcel_number, hidden=False).count() if map_number else 0
    return {
        "row": row,
        "doc_id": doc_id,
        "reason": details.get("reason", ""),
        "map_number": map_number,
        "parcel_number": parcel_number,
        "neighborhood": geo["neighborhood"] if geo else FALLBACK_NEIGHBORHOOD,
        "street_name": street_name,
        "sample_date": sample_date,
        "total": total,
        "status": classify_result_status(total),
        "above_mcl": total > MCL,
        "trace": bool(trace) and total == 0,
        "trace_ignored": bool(trace) and total != 0,
        "same_parcel_results": same_parcel,
    }


def publish_held(db, doc_id: str, total: float, sample_date, street_name, trace: bool) -> bool:
    """Publish a held report with the total the operator read from the PDF."""
    p = preview_held(db, doc_id, total, sample_date, street_name, trace)
    if p is None:
        return False
    row = p["row"]
    db.add(PfasResult(
        laserfiche_doc_id=int(doc_id),
        map_number=p["map_number"],
        parcel_number=p["parcel_number"],
        neighborhood=p["neighborhood"],
        street_name=street_name,
        sample_date=sample_date,
        pfas6_sum=Decimal(str(total)),
        j_qualifier_present=p["trace"],
        pass_fail="FAIL" if p["above_mcl"] else "PASS",
        result_status=p["status"],
        # When the crawler found it, so the new-subscriber cutoff (D-7) holds
        discovered_at=row.discovered_at,
    ))
    row.parse_status = "success"
    row.error_message = None
    db.commit()
    logger.info("Held report %s published by hand: PFAS6 %s", doc_id, total)
    return True


def dismiss_held(db, doc_id: str) -> bool:
    """Take a held report out of the queue unpublished. False if it isn't held."""
    row = db.query(SeenDocument).filter_by(doc_key=doc_id, parse_status=PARSE_STATUS_HELD).first()
    if row is None:
        return False
    row.parse_status = PARSE_STATUS_DISMISSED
    db.commit()
    logger.info("Held report %s dismissed", doc_id)
    return True
