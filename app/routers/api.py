"""JSON API endpoints for the map frontend."""

import re
from collections import defaultdict
from datetime import date, timedelta
from typing import Optional

from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from app.config import (
    FEED_PRIVATE_FIELDS,
    LAB_ESTIMATE_NOTE,
    OLDER_REPORT_LABEL,
    OLDER_REPORT_MIN_AGE_DAYS,
    RETEST_WINDOW_DAYS,
    TRACE_NOTE,
)
from app.database import get_db, SessionLocal
from app.models.results import PfasResult, SourceDiscoveryResult
from app.models.site_config import SiteConfig
from app.geo.parcel_lookup import lookup_parcel, parcel_street_name
from app.scrapers.massdep_rules import has_trace, strip_sample_point
from app.geo.street_names import normalize_street_name, well_label

router = APIRouter(prefix="/api", tags=["api"])


# --- Street-name expansion table (subset from massdep.py for display) ---
_STREET_EXPANSIONS = {
    "FULLING MILL": "Fulling Mill Road", "HAMMOCK POND": "Hammock Pond Road",
    "HAMMOCK": "Hammock Pond Road", "POLPIS": "Polpis Road",
    "MILESTONE": "Milestone Road", "MIACOMET": "Miacomet Road",
    "MADEQUECHAM": "Madequecham Valley Road", "SURFSIDE": "Surfside Road",
    "HUMMOCK POND": "Hummock Pond Road", "HUMMOCK": "Hummock Pond Road",
    "FAIRGROUNDS": "Fairgrounds Road", "OLD SOUTH": "Old South Road",
    "TOMS WAY": "Toms Way", "TOM": "Toms Way", "TOMS": "Toms Way",
    "QUIDNET": "Quidnet Road", "MONOMOY": "Monomoy Road",
    "WAUWINET": "Wauwinet Road", "SIASCONSET": "Siasconset",
    "SANKATY": "Sankaty Road", "LOW BEACH": "Low Beach Road",
    "POCOMO": "Pocomo Road", "AMES": "Ames Avenue", "SQUAM": "Squam Road",
    "CLIFF": "Cliff Road", "UPPER TAWPAWSHAW": "Upper Tawpawshaw Road",
    "TAWPAWSHAW": "Tawpawshaw Road", "PLAINFIELD": "Plainfield Road",
    "LONG POND": "Long Pond Drive", "NORWICH": "Norwich Way",
    "NAUSHON": "Naushon Way", "MADAKET": "Madaket Road",
    "TICCOMA": "Ticcoma Way",
}


def _well_id_to_street(well_id: str) -> str:
    """Convert a monitoring well ID to a human-readable street name.

    Uses the Verdantas VDT naming convention from sd_geocoder.py:
        VDT-4FG-4  -> Fairgrounds Road
        VDT-WAITT-12 -> Waitt Drive
        VDT-OSR-1  -> Old South Road
        VDT-TIC-11 -> Ticcoma Way
        VDT-OS-8   -> Old South Road
        MW-1       -> Monitoring Well
        FRB-ACK-4  -> Monitoring Well
    """
    upper = well_id.upper()

    # VDT naming convention: VDT-{site_code}-{num}
    if "FG" in upper:
        return "Fairgrounds Road"
    if "WAITT" in upper:
        return "Waitt Drive"
    if "OSR" in upper or "OS-" in upper:
        return "Old South Road"
    if "TW" in upper or "TOMSWAY" in upper:
        return "Toms Way"
    if "TIC" in upper:
        return "Ticcoma Way"

    # FRB with location hints
    if "MADUK" in upper or "MADUKET" in upper:
        return "Madaket Road"

    return "Monitoring Well"

def strip_unit_designator(street_name):
    """Remove a trailing unit/apartment designator for public display,
    consistent with the house-number rule (CLAUDE.md). Conservative: only
    strips a recognized unit keyword (or '#') + identifier at the END, so
    legitimate street tokens are never touched.
        "Waydale Road Unit D" -> "Waydale Road";  "Surfside Road" unchanged
    """
    if not street_name:
        return street_name
    cleaned = re.sub(
        r"\s+(?:unit|apt|apartment|suite|ste|#)\b\s*[#]?\s*[A-Za-z0-9\-]{1,4}\s*$",
        "", street_name, flags=re.I,
    ).strip()
    return cleaned or street_name

def older_report_label(result) -> Optional[str]:
    """D-3b: the "older report, newly added" label for a Laserfiche result, or None.

    Labelled when the sample date is more than OLDER_REPORT_MIN_AGE_DAYS before
    the result was discovered, whichever run found it. Used by the digest email
    and SMS only; the map never shows it. Callers pass Laserfiche results only.
    """
    sampled, found = getattr(result, "sample_date", None), getattr(result, "discovered_at", None)
    if sampled is None or found is None:
        return None
    if (found.date() - sampled).days <= OLDER_REPORT_MIN_AGE_DAYS:
        return None
    return OLDER_REPORT_LABEL.format(date=sampled.strftime("%b %d, %Y"))


def _num_or_none(v):
    return None if v is None else float(v)


def _sd_compounds(r) -> dict:
    """A MassDEP row's six PFAS6 compounds by name (D-11 trace note)."""
    return {"PFOS": _num_or_none(r.pfos), "PFOA": _num_or_none(r.pfoa), "PFHxS": _num_or_none(r.pfhxs),
            "PFNA": _num_or_none(r.pfna), "PFHpA": _num_or_none(r.pfhpa), "PFDA": _num_or_none(r.pfda)}


def _clean_sd_street_name(sample_location: str) -> str:
    """Strip house number and medium suffix from a Source Discovery sample_location.

    Per PRD Section 13: house numbers must never be displayed publicly.
    Medium suffixes like (groundwater)/(drinking_water) are internal data.

    Examples:
        "4 TOMS WAY-3 (drinking_water)" -> "Toms Way"
        "VDT-4FG-4 (groundwater)"       -> "VDT-4FG-4"
        "Old South Road, Nantucket, MA (groundwater)" -> "Old South Road"
    """
    s = sample_location.strip()

    # 1. Strip medium suffix
    s = re.sub(r"\s*\((groundwater|drinking_water|soil)\)\s*$", "", s, flags=re.I)

    # 2. Strip depth brackets like [0.5-0.75'] or (26-28')
    s = re.sub(r"\s*[\[\(][\d.\-']*[\]\)]?\s*$", "", s).strip()

    # 3. If it's a well ID, expand to a readable street name
    if re.match(r"^(VDT|MW|SB|GW|EB|FRB)", s, re.I):
        return _well_id_to_street(s)

    # 4. If it's already a full address like "Old South Road, Nantucket, MA",
    #    return the street name portion only (strip city/state and house number)
    if "," in s:
        s = s.split(",")[0].strip()

    # 5. Strip _INF/_EFF/_PD/_PS/_2 suffixes
    s = re.sub(r"_(INF|EFF|PD|PS|2)$", "", s, flags=re.I).strip()

    # 6. Strip well-unit suffixes like -3, -C-3, -R-3, -M-3
    s = re.sub(r"[-_][A-Z]?[-_]?\d+$", "", s).strip()
    # 6b. D-12: strip a trailing sample-point code (-FL, -RL, -F, -R, _M, _C)
    s = strip_sample_point(s)

    # 7. Strip house number prefix (e.g. "4 FULLING MILL" -> "FULLING MILL")
    m = re.match(r"^\d+[A-Z]?\s+(.+)$", s)
    if m:
        street_abbrev = m.group(1).strip()
    else:
        street_abbrev = s

    # 8. Expand abbreviated street name to proper case
    key = street_abbrev.upper()
    for abbrev in sorted(_STREET_EXPANSIONS.keys(), key=len, reverse=True):
        if abbrev in key:
            return _STREET_EXPANSIONS[abbrev]

    # 9. Title-case if still all-caps, fix apostrophe casing
    if street_abbrev.isupper():
        titled = street_abbrev.title()
        # Fix "'S " from title() (e.g. "Scott'S Way" -> "Scott's Way")
        titled = re.sub(r"'S\b", "'s", titled)
        return titled

    return street_abbrev


def _parcel_lookup_candidates(map_number: str, parcel_number: str):
    """Yield (map, parcel) pairs to try, in priority order, when the direct
    lookup_parcel() call returns None. All resolution is display-only; the
    stored parcel_number is unchanged.

    Preserves the prior paths (sub-map prefix, hyphen ranges, multi-parcel
    folders) and adds three things from the Session 15 audit:
      - "/" as a multi-parcel delimiter ("137/141"), alongside "," and "&"
      - trying EVERY parcel group, not just the first — "20, 21" resolves via
        "21" when "20" isn't in the parcel layer (doc 362271)
      - decimal sub-parcel -> integer-parent retry ("19.1" -> "19"): the exact
        sub-parcel is absent from the GeoJSON but the parent lot is present, so
        the parent centroid is used as an APPROXIMATE pin.

    Exact candidates (all groups) are yielded before any decimal-parent
    approximation, so an exact sibling parcel always beats a parent guess.
    """
    raw = (parcel_number or "").strip()
    groups = [g.strip() for g in re.split(r"\s*[,&/]\s*", raw) if g.strip()]

    exact: list[tuple[str, str]] = []
    for group in groups:
        parts = group.split()
        if len(parts) >= 2 and "." in parts[0]:
            sub_map = parts[0]
            parcel = parts[1].split("-", 1)[0].strip()
        elif parts:
            sub_map = map_number
            parcel = parts[0].split("-", 1)[0].strip()
        else:
            continue
        if parcel:
            exact.append((sub_map, parcel))

    for pair in exact:
        yield pair
    for sub_map, parcel in exact:
        if "." in parcel:
            yield (sub_map, parcel.split(".")[0])


@router.get("/results")
def get_results(
    neighborhood: Optional[str] = None,
    status: Optional[str] = None,
    days: Optional[int] = None,
    db: Session = Depends(get_db),
):
    """Return all geocoded PFAS results from both data sources."""
    status_list = [s.strip() for s in status.split(",")] if status else None
    cutoff = date.today() - timedelta(days=days) if days else None

    results = []

    # --- Laserfiche / Board of Health results ---
    lf_query = db.query(PfasResult).filter(PfasResult.hidden == False)
    if neighborhood:
        lf_query = lf_query.filter(PfasResult.neighborhood == neighborhood)
    if status_list:
        lf_query = lf_query.filter(PfasResult.result_status.in_(status_list))
    if cutoff:
        lf_query = lf_query.filter(PfasResult.sample_date >= cutoff)

    for r in lf_query.all():
        # Display-only placement override (see PfasResult.parcel_override).
        # The record's true parcel may be correct but missing from the GeoJSON
        # layer; parcel_override names a real, in-layer parcel on the same
        # property for pin + street. Stored map/parcel stay truthful to source.
        if r.parcel_override and "/" in r.parcel_override:
            resolved_map, resolved_parcel = (
                p.strip() for p in r.parcel_override.split("/", 1)
            )
            coords = lookup_parcel(resolved_map, resolved_parcel)
        else:
            # Track which (map, parcel) pair successfully resolved coords; the
            # same pair is reused for the street-name fallback below (Subclass B).
            resolved_map, resolved_parcel = r.map_number, r.parcel_number
            coords = lookup_parcel(resolved_map, resolved_parcel)
        # Fallbacks for non-standard parcel_number values:
        #   "37 & 122"   — multi-parcel folder; both parcels share one well,
        #                  use the first parcel's centroid.
        #   "59.4 140"   — sub-map prefix survived scraping because map_number
        #                  was "59". Real lookup is map="59.4", parcel="140".
        if coords is None and r.parcel_number:
            # Non-standard parcel_number: try each candidate (sub-map prefix,
            # hyphen-stripped, every parcel group across , & / delimiters, then
            # decimal-parent approximations) and take the first that resolves.
            # See _parcel_lookup_candidates for the ordering / rationale.
            for cand_map, cand_parcel in _parcel_lookup_candidates(
                r.map_number, r.parcel_number
            ):
                coords = lookup_parcel(cand_map, cand_parcel)
                if coords:
                    resolved_map, resolved_parcel = cand_map, cand_parcel
                    break
        if coords is None:
            continue
        lat, lng = coords
        doc_url = (
            f"https://portal.laserfiche.com/Portal/DocView.aspx"
            f"?id={r.laserfiche_doc_id}&repo=r-ec7bdbfe"
        )
        # Subclass B fallback: some Laserfiche PDFs are third-party submitter
        # reports (e.g. Eurofins for Island Water Filtration) with no embedded
        # sample address, so r.street_name is None. The Town parcel placement
        # of the folder identifies the property even when the PDF doesn't —
        # look the street name up from the same parcel index that produced
        # the coordinates.
        street_name = (normalize_street_name(strip_unit_designator(r.street_name), r.neighborhood)
                       if r.street_name else None)
        if not street_name:
            # D-14: also when the stored name was only a well label ("#2").
            street_name = normalize_street_name(strip_unit_designator(
                parcel_street_name(resolved_map, resolved_parcel)), r.neighborhood)
        results.append({
            "id": str(r.id),
            "source": "laserfiche",
            "lat": lat,
            "lng": lng,
            "neighborhood": r.neighborhood,
            "street_name": street_name,
            "well_label": well_label(r.street_name, "laserfiche"),  # F-7
            "map_number": r.map_number,
            "parcel_number": r.parcel_number,
            "pfas6_sum": float(r.pfas6_sum) if r.pfas6_sum is not None else None,
            "result_status": r.result_status,
            "sample_date": r.sample_date.isoformat() if r.sample_date else None,
            "source_doc_url": doc_url,
            "j_qualifier_present": bool(r.j_qualifier_present),
            # D-10: popup note on a Non-detect with trace PFAS6 amounts
            "trace_note": TRACE_NOTE if r.j_qualifier_present and r.result_status == "NON-DETECT" else None,
            "estimate_note": LAB_ESTIMATE_NOTE if r.lab_estimate else None,  # D-11
            "is_retest": False,
            "retest_group_id": None,
        })

    # --- MassDEP Source Discovery results ---
    sd_query = db.query(SourceDiscoveryResult).filter(
        SourceDiscoveryResult.hidden == False,
        SourceDiscoveryResult.latitude.isnot(None),
        SourceDiscoveryResult.longitude.isnot(None),
        SourceDiscoveryResult.geocode_review_needed == False,
        SourceDiscoveryResult.medium != "soil",
    )
    if neighborhood:
        sd_query = sd_query.filter(SourceDiscoveryResult.neighborhood == neighborhood)
    if status_list:
        sd_query = sd_query.filter(SourceDiscoveryResult.result_status.in_(status_list))
    if cutoff:
        sd_query = sd_query.filter(SourceDiscoveryResult.sample_date >= cutoff)

    for r in sd_query.all():
        # Extract base doc URL (strip the fragment we appended for uniqueness)
        base_url = r.source_doc_url.split("#")[0] if r.source_doc_url else None
        results.append({
            "id": str(r.id),
            "source": "massdep",
            "lat": float(r.latitude),
            "lng": float(r.longitude),
            "neighborhood": r.neighborhood,
            "street_name": normalize_street_name(_clean_sd_street_name(r.sample_location), r.neighborhood),
            "well_label": well_label(r.sample_location, "massdep"),  # F-7
            "pfas6_sum": float(r.pfas6_sum) if r.pfas6_sum is not None else None,
            "result_status": r.result_status,
            "sample_date": r.sample_date.isoformat() if r.sample_date else None,
            "source_doc_url": base_url,
            "j_qualifier_present": False,  # MassDEP records don't carry this flag
            # D-11: a Non-detect total with a PFAS6 compound stored below the limit
            "trace_note": TRACE_NOTE if r.result_status == "NON-DETECT" and has_trace(
                _num_or_none(r.pfas6_sum), _sd_compounds(r)) else None,
            "estimate_note": LAB_ESTIMATE_NOTE if r.lab_estimate else None,  # D-11
            "is_retest": False,
            "retest_group_id": None,
        })

    # --- Flag laserfiche retests ---
    retest_window = _get_retest_window_days(db)
    parcels: dict[str, list[dict]] = defaultdict(list)
    for r in results:
        if r["source"] == "laserfiche" and r.get("map_number") and r.get("parcel_number"):
            key = f"{r['map_number']}-{r['parcel_number']}"
            parcels[key].append(r)
    for key, group in parcels.items():
        if len(group) < 2:
            continue
        group.sort(key=lambda x: x["sample_date"] or "")
        has_retest = False
        for i in range(1, len(group)):
            prev_date = group[i - 1]["sample_date"]
            curr_date = group[i]["sample_date"]
            if prev_date and curr_date:
                days_apart = (date.fromisoformat(curr_date) - date.fromisoformat(prev_date)).days
                # F-7 (operator 2026-12-03): the same day on one parcel is a separate
                # well, not a retest.
                if 0 < days_apart <= retest_window:
                    group[i]["is_retest"] = True
                    has_retest = True
        if has_retest:
            gid = group[0]["id"]
            for r in group:
                r["retest_group_id"] = gid

    # Map and parcel numbers identify a property, and the map doesn't use them:
    # they were needed only for the retest grouping above, so they stay off the feed.
    for r in results:
        for key in FEED_PRIVATE_FIELDS:
            r.pop(key, None)

    return results


def _get_retest_window_days(db: Session) -> int:
    """Read retest_window_days from site_config, falling back to config.py default."""
    try:
        row = db.query(SiteConfig).filter(SiteConfig.key == "retest_window_days").first()
        if row and row.value:
            return int(row.value)
    except Exception:
        pass
    return RETEST_WINDOW_DAYS
    