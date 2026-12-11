"""Email notifications — neighborhood digest and reconfirmation emails."""

import logging
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from html import escape as html_escape
from typing import Optional
from urllib.parse import urlencode

import resend
from sqlalchemy.orm import Session

from app.config import (
    DIGEST_UTM_PARAMS,
    ABOVE_LIMIT_LABEL,
    EARLIEST_PLAUSIBLE_SAMPLE_DATE,
    MCL,
    PRIVACY_PATH,
    RETEST_WINDOW_DAYS,
    SMS_THRESHOLD,
    TERMS_PATH,
    settings,
)
from app.models.results import PfasResult, SourceDiscoveryResult
from app.models.users import Subscription, User

logger = logging.getLogger(__name__)

# Reuse the street-name cleaning logic from api.py for Source Discovery display
from app.geo.street_names import normalize_street_name
from app.routers.api import _clean_sd_street_name, older_report_label, strip_unit_designator


def _digest_link(url: str) -> str:
    """A-1: tag a digest link to our own site, escaped for an HTML attribute."""
    separator = "&" if "?" in url else "?"
    return html_escape(f"{url}{separator}{urlencode(DIGEST_UTM_PARAMS)}")


def _footer_note_html(link=lambda url: url) -> str:
    """Closing footer line shared by the digest, confirmation and reconfirmation emails.

    F-3: carries the Privacy link, built from BASE_URL like every other emailed link.
    F-2: and the Terms link, the same way.
    The digest passes `link` to add its UTM tags (A-1); other emails don't.
    """
    return f"""<p style="font-size:12px;color:#A0AEC0;margin:8px 0 0 0;">
        ACKuifer is an independent public-interest service. Your email is never shared.
        <a href="{link(settings.base_url)}" style="color:#A0AEC0;">ackuifer.org</a> &middot;
        <a href="{link(settings.base_url + PRIVACY_PATH)}" style="color:#A0AEC0;">Privacy</a> &middot;
        <a href="{link(settings.base_url + TERMS_PATH)}" style="color:#A0AEC0;">Terms</a>
      </p>"""


def _format_date(d) -> str:
    """Format a date for email display."""
    if not d:
        return "Unknown"
    return d.strftime("%b %d, %Y")


def _format_value(pfas6_sum) -> str:
    """Format PFAS6 value for email display."""
    if pfas6_sum is None or pfas6_sum == 0:
        return "Non-detect"
    return f"{float(pfas6_sum):.1f} ppt"


def _result_to_email_row(result, source: str) -> dict:
    """Normalize a PfasResult or SourceDiscoveryResult into a dict for the email template."""
    if source == "laserfiche":
        street = normalize_street_name(strip_unit_designator(result.street_name),
                                       result.neighborhood) or "Unknown location"
        doc_url = (
            f"https://portal.laserfiche.com/Portal/DocView.aspx"
            f"?id={result.laserfiche_doc_id}&repo=r-ec7bdbfe"
        )
    else:
        street = normalize_street_name(_clean_sd_street_name(result.sample_location), result.neighborhood)
        doc_url = result.source_doc_url.split("#")[0] if result.source_doc_url else None

    pfas6 = float(result.pfas6_sum) if result.pfas6_sum is not None else 0.0

    return {
        "street_name": street,
        "pfas6_sum": pfas6,
        "value_display": _format_value(result.pfas6_sum),
        "sample_date": _format_date(result.sample_date),
        "sample_date_raw": result.sample_date,
        "source_doc_url": doc_url,
        "result_status": result.result_status,
        "above_sms_threshold": pfas6 >= SMS_THRESHOLD,
        "above_mcl": pfas6 > MCL,
        "source_label": "Board of Health" if source == "laserfiche" else "MassDEP Source Discovery",
        "retest": False,
        "retest_arrow": "",
        "retest_prev_value": "",
        # D-3b: only Laserfiche results can carry the older-report label.
        "older_report_label": older_report_label(result) if source == "laserfiche" else None,
    }


def _get_retest_window_days() -> int:
    """Read retest_window_days from site_config, falling back to config.py default."""
    try:
        from app.database import SessionLocal
        from app.models.site_config import SiteConfig
        db = SessionLocal()
        try:
            row = db.query(SiteConfig).filter(SiteConfig.key == "retest_window_days").first()
            if row and row.value:
                return int(row.value)
        finally:
            db.close()
    except Exception:
        pass
    return RETEST_WINDOW_DAYS


def _annotate_retests(rows: list) -> None:
    """Mark rows that are retests of a previous result at the same street.

    Only applies to Board of Health (Laserfiche) results. Source Discovery
    results are never flagged as retests.

    Groups by street_name. Within each group, sorts by date ascending.
    If two consecutive results are within RETEST_WINDOW_DAYS, the newer
    one is marked as a retest with a directional arrow.
    """
    # Filter to Laserfiche rows only
    lf_rows = [r for r in rows if r["source_label"] == "Board of Health"]
    groups = defaultdict(list)
    for r in lf_rows:
        groups[r["street_name"]].append(r)

    for group_rows in groups.values():
        if len(group_rows) < 2:
            continue

        # Sort by date ascending (oldest first)
        group_rows.sort(key=lambda r: r["sample_date_raw"] or datetime.min.date())

        for i in range(1, len(group_rows)):
            prev = group_rows[i - 1]
            curr = group_rows[i]

            if not prev["sample_date_raw"] or not curr["sample_date_raw"]:
                continue

            days_apart = (curr["sample_date_raw"] - prev["sample_date_raw"]).days
            if days_apart > _get_retest_window_days():
                continue

            # Determine if this is a meaningful retest
            prev_val = prev["pfas6_sum"]
            curr_val = curr["pfas6_sum"]

            # Skip labeling non-detect → non-detect (no meaningful change)
            if prev_val == 0 and curr_val == 0:
                continue

            # Determine direction
            if prev_val == 0:
                arrow = "\u2191"  # ↑ up from non-detect
            elif curr_val == 0:
                arrow = "\u2193"  # ↓ down to non-detect
            elif abs(curr_val - prev_val) / prev_val <= 0.10:
                arrow = "="  # within 10%, essentially unchanged
            elif curr_val > prev_val:
                arrow = "\u2191"  # ↑
            else:
                arrow = "\u2193"  # ↓

            curr["retest"] = True
            curr["retest_arrow"] = arrow
            curr["retest_prev_value"] = _format_value(prev_val if prev_val else None)


def _sort_with_retest_groups(rows: list) -> list:
    """Sort rows newest-first, keeping retest groups together.

    Retest groups (LF results at the same street within RETEST_WINDOW_DAYS)
    are placed by their most recent result's date. Within a group, newest first.
    Non-grouped results are interleaved by date.
    """
    from datetime import date as date_type

    min_date = date_type.min

    # Identify retest groups: a group is a street_name where any row has retest=True
    retest_streets = set()
    for r in rows:
        if r["retest"]:
            retest_streets.add(r["street_name"])

    # Build groups for retest streets, leave others as singletons
    groups = []  # list of (sort_key_date, [rows newest-first])
    grouped_indices = set()

    for street in retest_streets:
        group = [r for r in rows if r["street_name"] == street and r["source_label"] == "Board of Health"]
        if not group:
            continue
        # Sort newest first within group
        group.sort(key=lambda r: r["sample_date_raw"] or min_date, reverse=True)
        anchor_date = group[0]["sample_date_raw"] or min_date
        groups.append((anchor_date, group))
        for r in group:
            grouped_indices.add(id(r))

    # Add ungrouped rows as singletons
    for r in rows:
        if id(r) not in grouped_indices:
            groups.append((r["sample_date_raw"] or min_date, [r]))

    # Sort all groups newest-first by anchor date
    groups.sort(key=lambda g: g[0], reverse=True)

    # Flatten
    result = []
    for _, group in groups:
        result.extend(group)
    return result


def _build_digest_html(neighborhood: str, rows: list, unsubscribe_url: str, manage_url: str) -> str:
    """Build the HTML digest email body."""
    _annotate_retests(rows)

    detections = [r for r in rows if r["result_status"] != "NON-DETECT"]
    non_detects = [r for r in rows if r["result_status"] == "NON-DETECT"]

    # Sort detections newest-first, but keep retest groups together.
    # Group by street_name for LF results that have retests, then sort
    # each group newest-first internally, and sort groups by most recent date.
    detections = _sort_with_retest_groups(detections)
    non_detects = _sort_with_retest_groups(non_detects)

    # Build result rows HTML
    def _row_html(r: dict) -> str:
        highlight = r["above_sms_threshold"]
        bg = "#FFF5F5" if highlight else "#FFFFFF"
        bold = "font-weight:700;" if highlight else ""
        value_color = "color:#E53E3E;" if r["above_mcl"] else ""
        mcl_badge = f' <span style="color:#E53E3E;font-weight:700;font-size:12px;">{ABOVE_LIMIT_LABEL}</span>' if r["above_mcl"] else ""
        doc_link = f'<a href="{r["source_doc_url"]}" style="color:#2B6CB0;text-decoration:none;">View report</a>' if r["source_doc_url"] else "\u2014"

        # Retest indicator
        retest_badge = ""
        if r["retest"]:
            arrow = r["retest_arrow"]
            prev = r["retest_prev_value"]
            if arrow == "\u2191":
                arrow_color = "#E53E3E"  # red for increase
            elif arrow == "\u2193":
                arrow_color = "#38A169"  # green for decrease
            else:
                arrow_color = "#718096"  # gray for unchanged
            retest_badge = (
                f' <span style="font-size:11px;color:{arrow_color};font-weight:600;">'
                f'Retest {arrow} from {prev}</span>'
            )

        street_display = f'{r["street_name"]}{retest_badge}'
        if r.get("older_report_label"):
            label = html_escape(r["older_report_label"])
            street_display += (
                f'<br><span style="font-size:12px;color:#718096;font-style:italic;">{label}</span>'
            )

        return f"""<tr style="background:{bg};">
  <td style="padding:10px 12px;border-bottom:1px solid #EDF2F7;{bold}">{street_display}</td>
  <td style="padding:10px 12px;border-bottom:1px solid #EDF2F7;{bold}{value_color}">{r["value_display"]}{mcl_badge}</td>
  <td style="padding:10px 12px;border-bottom:1px solid #EDF2F7;">{r["sample_date"]}</td>
  <td style="padding:10px 12px;border-bottom:1px solid #EDF2F7;">{r["source_label"]}</td>
  <td style="padding:10px 12px;border-bottom:1px solid #EDF2F7;">{doc_link}</td>
</tr>"""

    detection_rows = "\n".join(_row_html(r) for r in detections)
    non_detect_rows = "\n".join(_row_html(r) for r in non_detects)

    detection_section = ""
    if detections:
        detection_section = f"""
<h3 style="color:#1A3A5C;font-size:16px;margin:20px 0 8px 0;">Detections ({len(detections)})</h3>
<table style="width:100%;border-collapse:collapse;font-size:14px;">
  <thead>
    <tr style="background:#F7FAFC;">
      <th style="padding:8px 12px;text-align:left;border-bottom:2px solid #E2E8F0;color:#4A5568;">Street</th>
      <th style="padding:8px 12px;text-align:left;border-bottom:2px solid #E2E8F0;color:#4A5568;">PFAS6</th>
      <th style="padding:8px 12px;text-align:left;border-bottom:2px solid #E2E8F0;color:#4A5568;">Date</th>
      <th style="padding:8px 12px;text-align:left;border-bottom:2px solid #E2E8F0;color:#4A5568;">Source</th>
      <th style="padding:8px 12px;text-align:left;border-bottom:2px solid #E2E8F0;color:#4A5568;">Report</th>
    </tr>
  </thead>
  <tbody>
    {detection_rows}
  </tbody>
</table>"""

    non_detect_section = ""
    if non_detects:
        non_detect_section = f"""
<h3 style="color:#1A3A5C;font-size:16px;margin:20px 0 8px 0;">Non-detects ({len(non_detects)})</h3>
<table style="width:100%;border-collapse:collapse;font-size:14px;">
  <thead>
    <tr style="background:#F7FAFC;">
      <th style="padding:8px 12px;text-align:left;border-bottom:2px solid #E2E8F0;color:#4A5568;">Street</th>
      <th style="padding:8px 12px;text-align:left;border-bottom:2px solid #E2E8F0;color:#4A5568;">PFAS6</th>
      <th style="padding:8px 12px;text-align:left;border-bottom:2px solid #E2E8F0;color:#4A5568;">Date</th>
      <th style="padding:8px 12px;text-align:left;border-bottom:2px solid #E2E8F0;color:#4A5568;">Source</th>
      <th style="padding:8px 12px;text-align:left;border-bottom:2px solid #E2E8F0;color:#4A5568;">Report</th>
    </tr>
  </thead>
  <tbody>
    {non_detect_rows}
  </tbody>
</table>"""

    return f"""<!DOCTYPE html>
<html>
<head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1.0"></head>
<body style="margin:0;padding:0;background:#F7FAFC;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;">
<div style="max-width:640px;margin:0 auto;padding:20px;">

  <div style="background:#1A3A5C;padding:16px 20px;border-radius:8px 8px 0 0;">
    <h1 style="color:#FFFFFF;font-size:18px;margin:0;">
      <a href="{_digest_link(settings.base_url)}" style="color:#FFFFFF;text-decoration:none;">ACKuifer</a>
    </h1>
  </div>

  <div style="background:#FFFFFF;padding:20px 20px 24px 20px;border-radius:0 0 8px 8px;border:1px solid #E2E8F0;border-top:none;">
    <h2 style="color:#1A3A5C;font-size:18px;margin:0 0 4px 0;">
      {len(rows)} new PFAS result{"s" if len(rows) != 1 else ""} in {neighborhood}
    </h2>
    <p style="color:#718096;font-size:14px;margin:0 0 16px 0;">
      New well test results have been posted for your subscribed neighborhood.
    </p>

    {detection_section}
    {non_detect_section}

    <div style="margin-top:24px;padding-top:16px;border-top:1px solid #EDF2F7;">
      <p style="font-size:13px;color:#718096;margin:0;">
        <a href="{_digest_link(settings.base_url + "/map")}" style="color:#2B6CB0;text-decoration:none;">View map</a> &middot;
        <a href="{_digest_link(manage_url)}" style="color:#2B6CB0;text-decoration:none;">Manage subscriptions</a> &middot;
        <a href="{_digest_link(unsubscribe_url)}" style="color:#2B6CB0;text-decoration:none;">Unsubscribe</a>
      </p>
      {_footer_note_html(_digest_link)}
    </div>
  </div>

</div>
</body>
</html>"""


def _build_reconfirmation_html(user_email: str, reconfirm_url: str, unsubscribe_url: str) -> str:
    """Build the HTML for an inactivity re-confirmation email."""
    return f"""<!DOCTYPE html>
<html>
<head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1.0"></head>
<body style="margin:0;padding:0;background:#F7FAFC;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;">
<div style="max-width:640px;margin:0 auto;padding:20px;">

  <div style="background:#1A3A5C;padding:16px 20px;border-radius:8px 8px 0 0;">
    <h1 style="color:#FFFFFF;font-size:18px;margin:0;">
      <a href="{settings.base_url}" style="color:#FFFFFF;text-decoration:none;">ACKuifer</a>
    </h1>
  </div>

  <div style="background:#FFFFFF;padding:20px 20px 24px 20px;border-radius:0 0 8px 8px;border:1px solid #E2E8F0;border-top:none;">
    <h2 style="color:#1A3A5C;font-size:18px;margin:0 0 12px 0;">Still want ACKuifer Alerts?</h2>
    <p style="color:#4A5568;font-size:14px;line-height:1.6;margin:0 0 16px 0;">
      It's been a while since you've interacted with your ACKuifer alerts.
      To keep your subscription active, please confirm below. If we don't
      hear from you within 30 days, your subscription will be automatically cancelled.
    </p>

    <div style="text-align:center;margin:24px 0;">
      <a href="{reconfirm_url}" style="display:inline-block;background:#2B6CB0;color:#FFFFFF;padding:12px 32px;border-radius:6px;text-decoration:none;font-weight:600;font-size:14px;">
        Keep my subscription active
      </a>
    </div>

    <div style="margin-top:24px;padding-top:16px;border-top:1px solid #EDF2F7;">
      <p style="font-size:13px;color:#718096;margin:0;">
        <a href="{unsubscribe_url}" style="color:#2B6CB0;text-decoration:none;">Unsubscribe instead</a>
      </p>
      {_footer_note_html()}
    </div>
  </div>

</div>
</body>
</html>"""


def _aware_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def subscription_cutoff(user, neighborhood: str) -> Optional[datetime]:
    """When this user's alerts for this neighborhood began: the later of subscribing
    (latest, if duplicated) and confirming.

    D-16: counting from confirmation means a sign-up confirmed long after it was made
    (an old link, or a retry) doesn't get every result found in between.
    """
    times = [
        _aware_utc(s.created_at)
        for s in (user.subscriptions or [])
        if s.neighborhood == neighborhood and s.created_at is not None
    ]
    if not times:
        return None
    confirmed = _aware_utc(getattr(user, "confirmed_at", None))
    return max(times + [confirmed]) if confirmed else max(times)


def is_new_for_subscriber(user, neighborhood: str, discovered_at: Optional[datetime]) -> bool:
    """D-7: a subscriber only hears about results discovered after they subscribed.

    Unknown times count as "not new", so a gap in the data can never flood anyone.
    """
    cutoff = subscription_cutoff(user, neighborhood)
    found = _aware_utc(discovered_at)
    if cutoff is None or found is None:
        return False
    return found > cutoff


def send_neighborhood_digest(
    neighborhood: str,
    new_lf_results: list,
    new_sd_results: list,
    db: Session,
    discovered_at: Optional[dict] = None,
) -> tuple[int, int]:
    """Send a digest email to all subscribers of a neighborhood.

    Results are marked notified only if at least one subscriber was actually
    sent the digest. If every send fails (e.g. a stale RESEND_API_KEY or a
    Resend outage), notified_at stays NULL so the next run retries them (D-9).
    A partial failure still marks them, so recipients who got it aren't re-sent.

    Each subscriber only gets the results discovered after they subscribed to
    this neighborhood (D-7). Results no current subscriber is eligible for are
    marked notified: every future subscription is newer still, so nobody ever will be.
    `discovered_at` maps id(result) -> discovery time; when omitted, a result's
    own `discovered_at` attribute is used.

    Args:
        neighborhood: Neighborhood name.
        new_lf_results: List of new PfasResult objects.
        new_sd_results: List of new SourceDiscoveryResult objects.
        db: Database session.

    Returns:
        (sent, failed): emails sent, and sends that raised.
    """
    if not settings.resend_api_key:
        logger.warning("RESEND_API_KEY not configured — skipping email digest")
        return 0, 0

    resend.api_key = settings.resend_api_key

    # Build normalized rows for template, keeping each row's discovery time
    discovered_at = discovered_at or {}
    items = []
    for r in new_lf_results:
        items.append((_result_to_email_row(r, "laserfiche"),
                      discovered_at.get(id(r), getattr(r, "discovered_at", None))))
    for r in new_sd_results:
        items.append((_result_to_email_row(r, "massdep"),
                      discovered_at.get(id(r), getattr(r, "discovered_at", None))))

    if not items:
        return 0, 0

    # Query active, confirmed subscribers for this neighborhood
    subscribers = (
        db.query(User)
        .join(Subscription)
        .filter(
            Subscription.neighborhood == neighborhood,
            User.confirmed_at.isnot(None),
            User.unsubscribed_at.is_(None),
        )
        .all()
    )

    if not subscribers:
        logger.info("No subscribers for %s — skipping digest", neighborhood)
        return 0, 0

    sent = 0
    failed = 0
    eligible = 0
    for user in subscribers:
        rows = [row for row, found in items if is_new_for_subscriber(user, neighborhood, found)]
        if not rows:
            continue  # D-7: nothing discovered since this subscriber signed up
        eligible += 1
        count = len(rows)
        subject = f"ACKuifer: {count} new PFAS result{'s' if count != 1 else ''} in {neighborhood}"

        # Import here to avoid circular imports at module level
        from app.notifications.tokens import generate_manage_token, generate_unsubscribe_token

        unsub_token = generate_unsubscribe_token(str(user.id))
        manage_token = generate_manage_token(str(user.id))
        unsubscribe_url = f"{settings.base_url}/unsubscribe?token={unsub_token}"
        manage_url = f"{settings.base_url}/manage?token={manage_token}"

        html = _build_digest_html(neighborhood, rows, unsubscribe_url, manage_url)

        try:
            resend.Emails.send({
                "from": settings.email_from,
                "to": [user.email],
                "subject": subject,
                "html": html,
            })
            sent += 1
            logger.info("Digest email sent to %s for %s", user.email, neighborhood)
        except Exception:
            failed += 1
            logger.exception("Failed to send digest to %s", user.email)

    if eligible == 0:
        logger.info(
            "No subscriber of %s is eligible for these %d result(s) (all discovered before "
            "they subscribed); marking notified without sending",
            neighborhood, len(items),
        )
    elif sent == 0:
        # Nobody got it: leave notified_at NULL so the next run retries.
        logger.error(
            "Digest for %s failed for all %d subscriber(s); %d result(s) left un-notified for retry",
            neighborhood, failed, len(items),
        )
        return sent, failed

    if failed:
        logger.error(
            "Digest for %s failed for %d of %d subscriber(s); results marked notified",
            neighborhood, failed, sent + failed,
        )

    # Mark results as notified
    now = datetime.now(timezone.utc)
    for r in new_lf_results:
        r.notified_at = now
    for r in new_sd_results:
        r.notified_at = now
    db.commit()

    return sent, failed


def send_confirmation_email(user: User, db: Session) -> bool:
    """Send a signup confirmation email.

    Returns True if sent successfully.
    """
    if not settings.resend_api_key:
        logger.warning("RESEND_API_KEY not configured — skipping confirmation email")
        return False

    resend.api_key = settings.resend_api_key

    from app.notifications.tokens import generate_confirm_token, generate_unsubscribe_token

    confirm_token = generate_confirm_token(str(user.id))
    unsub_token = generate_unsubscribe_token(str(user.id))
    confirm_url = f"{settings.base_url}/confirm/{confirm_token}"
    unsubscribe_url = f"{settings.base_url}/unsubscribe/{unsub_token}"

    hood_names = [s.neighborhood for s in user.subscriptions]
    hood_list = ", ".join(hood_names) if hood_names else "your selected neighborhoods"

    html = f"""<!DOCTYPE html>
<html>
<head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1.0"></head>
<body style="margin:0;padding:0;background:#F7FAFC;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;">
<div style="max-width:640px;margin:0 auto;padding:20px;">

  <div style="background:#1A3A5C;padding:16px 20px;border-radius:8px 8px 0 0;">
    <h1 style="color:#FFFFFF;font-size:18px;margin:0;">
      <a href="{settings.base_url}" style="color:#FFFFFF;text-decoration:none;">ACKuifer</a>
    </h1>
  </div>

  <div style="background:#FFFFFF;padding:20px 20px 24px 20px;border-radius:0 0 8px 8px;border:1px solid #E2E8F0;border-top:none;">
    <h2 style="color:#1A3A5C;font-size:18px;margin:0 0 12px 0;">Confirm your subscription</h2>
    <p style="color:#4A5568;font-size:14px;line-height:1.6;margin:0 0 8px 0;">
      You signed up for ACKuifer Alerts in <strong>{hood_list}</strong>.
    </p>
    <p style="color:#4A5568;font-size:14px;line-height:1.6;margin:0 0 16px 0;">
      Click the button below to confirm your email and activate your alerts.
      You'll receive a digest email whenever new results are posted in your neighborhood.
    </p>

    <div style="text-align:center;margin:24px 0;">
      <a href="{confirm_url}" style="display:inline-block;background:#2B6CB0;color:#FFFFFF;padding:12px 32px;border-radius:6px;text-decoration:none;font-weight:600;font-size:14px;">
        Confirm my subscription
      </a>
    </div>

    <div style="margin-top:24px;padding-top:16px;border-top:1px solid #EDF2F7;">
      <p style="font-size:13px;color:#718096;margin:0;">
        Didn't sign up? <a href="{unsubscribe_url}" style="color:#2B6CB0;text-decoration:none;">Unsubscribe</a>
      </p>
      {_footer_note_html()}
    </div>
  </div>

</div>
</body>
</html>"""

    try:
        resend.Emails.send({
            "from": settings.email_from,
            "to": [user.email],
            "subject": "Confirm your ACKuifer subscription",
            "html": html,
        })
        logger.info("Confirmation email sent to %s", user.email)
        return True
    except Exception:
        logger.exception("Failed to send confirmation to %s", user.email)
        return False


def send_manage_link_email(user: User, db: Session, requested=None) -> bool:
    """D-16: an already-confirmed address was entered on the sign-up form again.

    Nothing about the subscription changes (anyone can type any address); the
    subscriber gets a fresh manage link instead. If the form asked for neighborhoods
    the address doesn't have, the link carries them: the manage page shows them
    checked, and nothing is saved until Save. Returns True if sent.
    """
    if not settings.resend_api_key:
        logger.warning("RESEND_API_KEY not configured — skipping manage-link email")
        return False

    resend.api_key = settings.resend_api_key

    from app.notifications.tokens import generate_manage_token, generate_unsubscribe_token

    from app.notifications.names import join_names

    hood_names = [s.neighborhood for s in user.subscriptions]
    hood_list = ", ".join(hood_names) if hood_names else "your neighborhoods"
    new = [h for h in dict.fromkeys(requested or []) if h not in hood_names]
    manage_url = f"{settings.base_url}/manage?token={generate_manage_token(str(user.id), add=new)}"
    unsubscribe_url = f"{settings.base_url}/unsubscribe?token={generate_unsubscribe_token(str(user.id))}"
    if new:
        new_list = html_escape(join_names(new))
        current_list = html_escape(join_names(hood_names) or "no neighborhoods")
        intro = f"""Someone, most likely you, asked to add <strong>{new_list}</strong> to the ACKuifer alerts for this address. You're currently receiving alerts for <strong>{current_list}</strong>."""
        action = f"""To add {new_list}, tap the button below. {current_list} and {new_list} will both be checked. Review them and tap Save."""
        button = "Review my alerts"
        subject = f"Add {join_names(new)} to your ACKuifer alerts"
        heading = f"Add {new_list} to your alerts"
    else:
        intro = f"""Someone, most likely you, entered this address on the ACKuifer sign-up form. You're already receiving ACKuifer Alerts for <strong>{html_escape(hood_list)}</strong>, and they'll continue as before."""
        action = "To change your neighborhoods or stop alerts, use the button below. The link works for 7 days."
        button = "Manage my alerts"
        subject = "Manage your ACKuifer alerts"
        heading = "You're already subscribed"

    html = f"""<!DOCTYPE html>
<html>
<head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1.0"></head>
<body style="margin:0;padding:0;background:#F7FAFC;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;">
<div style="max-width:640px;margin:0 auto;padding:20px;">

  <div style="background:#1A3A5C;padding:16px 20px;border-radius:8px 8px 0 0;">
    <h1 style="color:#FFFFFF;font-size:18px;margin:0;">
      <a href="{settings.base_url}" style="color:#FFFFFF;text-decoration:none;">ACKuifer</a>
    </h1>
  </div>

  <div style="background:#FFFFFF;padding:20px 20px 24px 20px;border-radius:0 0 8px 8px;border:1px solid #E2E8F0;border-top:none;">
    <h2 style="color:#1A3A5C;font-size:18px;margin:0 0 12px 0;">{heading}</h2>
    <p style="color:#4A5568;font-size:14px;line-height:1.6;margin:0 0 8px 0;">
      {intro}
    </p>
    <p style="color:#4A5568;font-size:14px;line-height:1.6;margin:0 0 16px 0;">
      {action}
    </p>

    <div style="text-align:center;margin:24px 0;">
      <a href="{manage_url}" style="display:inline-block;background:#2B6CB0;color:#FFFFFF;padding:12px 32px;border-radius:6px;text-decoration:none;font-weight:600;font-size:14px;">
        {button}
      </a>
    </div>

    <div style="margin-top:24px;padding-top:16px;border-top:1px solid #EDF2F7;">
      <p style="font-size:13px;color:#718096;margin:0;">
        If you didn't sign up, no action is needed. To stop all alerts: <a href="{unsubscribe_url}" style="color:#2B6CB0;text-decoration:none;">Unsubscribe</a>
      </p>
      {_footer_note_html()}
    </div>
  </div>

</div>
</body>
</html>"""

    try:
        resend.Emails.send({
            "from": settings.email_from,
            "to": [user.email],
            "subject": subject,
            "html": html,
        })
        logger.info("Manage-link email sent (sign-up form, already confirmed)")
        return True
    except Exception:
        logger.exception("Failed to send manage-link email")
        return False


def send_reconfirmation_email(user: User, db: Session) -> bool:
    """Send an inactivity re-confirmation email.

    Returns True if sent successfully.
    """
    if not settings.resend_api_key:
        logger.warning("RESEND_API_KEY not configured — skipping reconfirmation email")
        return False

    resend.api_key = settings.resend_api_key

    from app.notifications.tokens import generate_manage_token, generate_unsubscribe_token

    unsub_token = generate_unsubscribe_token(str(user.id))
    manage_token = generate_manage_token(str(user.id))
    unsubscribe_url = f"{settings.base_url}/unsubscribe?token={unsub_token}"
    reconfirm_url = f"{settings.base_url}/reconfirm?token={manage_token}"

    html = _build_reconfirmation_html(user.email, reconfirm_url, unsubscribe_url)

    try:
        resend.Emails.send({
            "from": settings.email_from,
            "to": [user.email],
            "subject": "ACKuifer: Are you still there?",
            "html": html,
        })
        user.reconfirm_sent_at = datetime.now(timezone.utc)
        db.commit()
        logger.info("Reconfirmation email sent to %s", user.email)
        return True
    except Exception:
        logger.exception("Failed to send reconfirmation to %s", user.email)
        return False


def send_deadmans_alert(source: str, last_run_at, reason: Optional[str] = None) -> bool:
    """Send a dead man's switch alert to the operator.

    Called when a scraper hasn't run successfully within DEADMANS_WINDOW_DAYS,
    or (with `reason`) when its latest run looks incomplete (D-2).
    """
    if not settings.resend_api_key or not settings.operator_email:
        logger.warning("Cannot send dead man's alert — missing RESEND_API_KEY or OPERATOR_EMAIL")
        return False

    resend.api_key = settings.resend_api_key

    source_label = "Laserfiche" if source == "laserfiche" else "MassDEP Source Discovery"
    if last_run_at:
        last_run_str = last_run_at.strftime("%Y-%m-%d %H:%M UTC")
    else:
        last_run_str = "Never"

    if reason:
        summary = f"The <strong>{source_label}</strong> scraper's latest run looks incomplete. {html_escape(reason)}"
        subject = f"ACKuifer ALERT: {source_label} run incomplete"
    else:
        summary = (
            f"The <strong>{source_label}</strong> scraper has not completed a successful run "
            f"within the last <strong>{settings.deadmans_window_days} days</strong>."
        )
        subject = f"ACKuifer ALERT: {source_label} scraper overdue"

    html = f"""<!DOCTYPE html>
<html>
<head><meta charset="UTF-8"></head>
<body style="margin:0;padding:0;background:#F7FAFC;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;">
<div style="max-width:640px;margin:0 auto;padding:20px;">
  <div style="background:#C53030;padding:16px 20px;border-radius:8px 8px 0 0;">
    <h1 style="color:#FFFFFF;font-size:18px;margin:0;">ACKuifer — Dead Man's Switch Alert</h1>
  </div>
  <div style="background:#FFFFFF;padding:20px;border-radius:0 0 8px 8px;border:1px solid #E2E8F0;border-top:none;">
    <p style="color:#1A202C;font-size:14px;line-height:1.6;">
      {summary}
    </p>
    <p style="color:#4A5568;font-size:14px;margin-top:12px;">
      Last successful run: <strong>{last_run_str}</strong>
    </p>
    <p style="color:#4A5568;font-size:14px;margin-top:12px;">
      Check the <a href="{settings.base_url}/admin" style="color:#2B6CB0;">admin dashboard</a>
      for details and consider triggering a manual run.
    </p>
  </div>
</div>
</body>
</html>"""

    try:
        resend.Emails.send({
            "from": settings.email_from,
            "to": [settings.operator_email],
            "subject": subject,
            "html": html,
        })
        logger.warning("Dead man's switch alert sent for %s to %s", source, settings.operator_email)
        return True
    except Exception:
        logger.exception("Failed to send dead man's switch alert for %s", source)
        return False

def send_held_reports_alert(held: list) -> bool:
    """Tell the operator which reports are waiting for hand entry (D-10).

    `held` is [(doc_id, reason)]. No addresses or values are included.
    """
    if not settings.resend_api_key or not settings.operator_email:
        logger.warning("Cannot send held-report alert — missing RESEND_API_KEY or OPERATOR_EMAIL")
        return False

    resend.api_key = settings.resend_api_key
    rows = "".join(
        f"<li>Report {html_escape(str(doc_id))}: {html_escape(reason)}</li>" for doc_id, reason in held
    )
    html = (
        f"<p>{len(held)} lab report(s) could not be read with certainty and are not published.</p>"
        f"<ul>{rows}</ul>"
        f'<p><a href="{settings.base_url}/admin#held-reports">Enter them in the admin dashboard</a></p>'
    )
    try:
        resend.Emails.send({
            "from": settings.email_from,
            "to": [settings.operator_email],
            "subject": f"ACKuifer: {len(held)} report(s) held for entry",
            "html": html,
        })
        return True
    except Exception:
        logger.exception("Failed to send held-report alert")
        return False


def send_massdep_date_alert(skipped: list) -> bool:
    """Tell the operator about MassDEP samples not stored because of an impossible date.

    skipped: (document URL, sample location, reason). MassDEP has no hand-entry
    queue: check the PDF and correct by hand if the sample is real.
    """
    if not settings.resend_api_key or not settings.operator_email:
        logger.warning("Cannot send MassDEP date alert — missing RESEND_API_KEY or OPERATOR_EMAIL")
        return False

    resend.api_key = settings.resend_api_key
    rows = "".join(
        f'<li>{html_escape(location)}: {html_escape(reason)} '
        f'(<a href="{html_escape(url.split("#")[0])}">PDF</a>)</li>'
        for url, location, reason in skipped
    )
    html = (
        f"<p>{len(skipped)} MassDEP sample(s) were not published because the sample date "
        f"can't be right (in the future, or before {EARLIEST_PLAUSIBLE_SAMPLE_DATE:%b %-d, %Y}).</p>"
        f"<ul>{rows}</ul>"
        "<p>Check each PDF; a real sample with a mistyped date needs a hand correction.</p>"
    )
    try:
        resend.Emails.send({
            "from": settings.email_from,
            "to": [settings.operator_email],
            "subject": f"ACKuifer: {len(skipped)} MassDEP sample(s) skipped for an impossible date",
            "html": html,
        })
        return True
    except Exception:
        logger.exception("Failed to send MassDEP date alert")
        return False


def send_feedback_email(topic_label: str, message: str, page: Optional[str], email: Optional[str],
                        feedback_id: int) -> bool:
    """F-1: one feedback submission to the operator. The topic leads the subject, for triage.

    Reply-To is the sender's address when they gave one, so a reply goes straight back.
    """
    if not settings.resend_api_key or not settings.operator_email:
        logger.warning("Cannot send feedback email — missing RESEND_API_KEY or OPERATOR_EMAIL")
        return False

    resend.api_key = settings.resend_api_key
    body = html_escape(message).replace("\n", "<br>")
    html = (
        f"<p><strong>{html_escape(topic_label)}</strong></p>"
        f"<p>{body}</p>"
        f"<p style=\"color:#718096;\">Sent from: {html_escape(page or 'unknown page')}<br>"
        f"Email: {html_escape(email) if email else 'not given'}</p>"
        f'<p><a href="{settings.base_url}/admin#feedback">Feedback in the admin dashboard</a> (#{feedback_id})</p>'
    )
    msg = {
        "from": settings.email_from,
        "to": [settings.operator_email],
        "subject": f"ACKuifer feedback: {topic_label}",
        "html": html,
    }
    if email:
        msg["reply_to"] = email
    try:
        resend.Emails.send(msg)
        return True
    except Exception:
        logger.exception("Failed to send feedback email")
        return False
