"""The PFAS6 total a lab report certifies (D-10). Pure functions over report text.

Rule: publish only the total the lab printed, from a layout we recognise. We
never add up compounds ourselves, and anything unclear is held for the operator
to enter by hand.
"""

import re
from decimal import Decimal
from typing import Optional

from app.config import MCL, PFAS_COMPOUNDS, PFAS_REPORTING_LIMIT

HOLD_PACKAGED = "packaged or scanned lab report"
HOLD_NO_TOTAL = "no certified PFAS6 total found"
HOLD_CONFLICT = "the report shows different PFAS6 totals"
HOLD_ND_CONTRADICTED = "total says ND but a compound is at or above the reporting limit"

# Lab packages: several samples and quality-control blanks, often scanned.
PACKAGE_MARKERS = (
    r"PFAS results are on page",
    r"PFAS6\s*\(\s*Sum of PFAS Regulated",
    r"R\.\s?I\.\s?Analytical",
    r"ENVIROTECH",
)

_VALUE = r"(ND|\d+(?:\.\d+)?)"
_MCL = rf"{int(MCL)}(?:\.0+)?"
_EUROFINS_TOTAL = r"PFAS Total \d+\.\d+ ng/L\d+\.\d+ Total/NA1(\d+\.\d{2}) PFAS6"

_TOTAL_PATTERNS = (
    # Barnstable certificate: "2.68 ng/L 2.00 0.620 1PFAS6"
    rf"^{_VALUE}(?: J)? ng/L[^\n]*PFAS6[ \t]*$",
    # Barnstable, subcontracted footnote layout: "PFAS6 * [1]5.74 20 2.00 ..."
    rf"PFAS6 \* \[\d\]{_VALUE} {_MCL} ",
    # MassDEP form: "...a Result Qualifier in the next column)\n=2043.0"
    rf"PFAS6[^=]{{0,300}}?^={_MCL}{_VALUE}[ \t]*$",
    # MassDEP form filled in by Eurofins: "PFAS6\n2010.1 ----="
    rf"^PFAS6[ \t]*\n{_MCL}{_VALUE}[ \t]*-",
)


def _number(raw: str) -> float:
    return 0.0 if raw == "ND" else float(raw)


def _eurofins_totals(content: str) -> set:
    """Eurofins analytical report. The detection summary runs the dilution factor
    into the result ("14.10" is 1 and 4.10), so a total is only accepted when the
    sample results section prints the same number on its own."""
    totals = set()
    for raw in re.findall(_EUROFINS_TOTAL, content):
        if re.search(rf"^{re.escape(raw)} \d+\.\d+ \d+\.\d+ ng/L", content, re.MULTILINE):
            totals.add(float(raw))
    return totals


def find_totals(content: str) -> set:
    totals = set()
    for pattern in _TOTAL_PATTERNS:
        totals |= {_number(v) for v in re.findall(pattern, content, re.MULTILINE)}
    return totals | _eurofins_totals(content)


def certified_total(content: str) -> tuple[Optional[float], Optional[str]]:
    """(total, None) when the report certifies one total, else (None, reason)."""
    if any(re.search(m, content, re.IGNORECASE) for m in PACKAGE_MARKERS):
        return None, HOLD_PACKAGED
    totals = find_totals(content)
    if not totals:
        return None, HOLD_NO_TOTAL
    if len(totals) > 1:
        return None, f"{HOLD_CONFLICT}: {', '.join(f'{t:g}' for t in sorted(totals))}"
    return totals.pop(), None


def contradicts_nd(total: float, compounds: dict) -> bool:
    """A certified ND cannot sit beside a regulated compound the lab could report."""
    return total == 0 and any(
        (compounds.get(name) or 0) >= PFAS_REPORTING_LIMIT
        for name, _, in_pfas6 in PFAS_COMPOUNDS if in_pfas6
    )


def trace_below_limit(total: Optional[float], compounds: dict) -> bool:
    """A Non-detect total whose report still lists a PFAS6 compound as a trace amount.

    The lab's total is ND, so any PFAS6 compound value it prints is a J value
    below the reporting limit (contradicts_nd holds anything at or above it).
    Other compounds don't count: the map shows PFAS6 only.
    """
    return total == 0 and any(
        (compounds.get(name) or 0) > 0
        for name, _, in_pfas6 in PFAS_COMPOUNDS if in_pfas6
    )


def reportable_sum(values) -> Decimal:
    """The six compounds added the way a lab totals PFAS6: only values at or above
    the reporting limit (trace J values are left out). For review checks only;
    the published total is always the lab's own."""
    limit = Decimal(str(PFAS_REPORTING_LIMIT))
    return sum((Decimal(str(v)) for v in values if v is not None and Decimal(str(v)) >= limit), Decimal(0))


def layout_compounds(content: str) -> Optional[dict]:
    """Compound values for layouts the general extractor misreads, else None.

    Returns {short_name: value or None}; 0.0 means not detected.
    """
    names = [short for short, _, _ in PFAS_COMPOUNDS]

    def search_each(pattern_for):
        found = {}
        for short in names:
            m = re.search(pattern_for(re.escape(short)), content, re.IGNORECASE | re.MULTILINE)
            found[short] = _number(m.group(1).upper()) if m else None
        return found

    if re.search(_EUROFINS_TOTAL, content):
        # Detection summary lists detections only; "Total/NA1" is method + dilution 1.
        # Anything else (the general patterns read detection limits here) is ND.
        found = search_each(
            lambda s: rf"\({s}\)\d+\.\d+ ng/L\d+\.\d+ Total/NA1(\d+(?:\.\d+)?)(?: J)? ")
        return {k: (v if v is not None else 0.0) for k, v in found.items()}
    if re.search(rf"^PFAS6[ \t]*\n{_MCL}{_VALUE}[ \t]*-", content, re.MULTILINE):
        # "8.1 0.43Perfluorohexane Sulfonic Acid (PFHxS)355-46-4 1.9-"
        return search_each(lambda s: rf"^{_VALUE} \d+\.\d+[^\n]*\({s}\)\d")
    if re.search(r"PFAS6 \* \[\d\]", content):
        # "...ACID-PFOS * [1]2.42 2.00"
        return search_each(lambda s: rf"[- ]{s} \* \[\d\]{_VALUE}")
    return None
