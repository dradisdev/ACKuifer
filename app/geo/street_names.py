"""D-3: one standard spelling per street, for display and for new results.

Mechanical rules only, no guessing:
  - D-14: a leading well label and the house number after it are removed
    ("#3 32 Squam Road" -> "Squam Road"; house numbers are never shown). No Town
    street name starts with a digit or "#" (data/parcel_streets.json); ordinal
    streets ("5th Way") are untouched. A name that is nothing but a label ("#2")
    becomes None, so the caller falls back (parcel street or "Unknown location");
  - a leading fraction left over from a house number is removed
    ("1/2 Skyline Drive" -> "Skyline Drive"; house numbers are never shown);
  - a trailing parcel tag is removed ("Deer Run Rd M/P: 57-13.1" -> "Deer Run Road");
  - the town name and anything after it are removed, as the rest of the address
    ("Polpis Rd Nantucket" -> "Polpis Road"; "Millbrook Road Nantucket <name>"
    -> "Millbrook Road", so an owner's name is never shown), unless "Nantucket"
    is the first word;
  - an all-caps word becomes title case ("SESACHACHA" -> "Sesachacha");
  - a trailing abbreviated suffix is spelled out from STREET_SUFFIXES
    ("Polpis Rd" / "Polpis RD" / "Polpis Rd." -> "Polpis Road"), also before a
    trailing parenthetical ("Polpis Rd (A)" -> "Polpis Road (A)");
  - known corrections from STREET_NAME_CORRECTIONS ("5th Way" -> "Fifth Way"),
    also applied to search;
  - operator-decided D-8 corrections from STREET_NAME_DISPLAY_CORRECTIONS
    ("Quidnet" -> "Quidnet Road", "Lover's Lane" -> "Lovers Lane"), display only.

Anything not listed is left as it is; new judgement cases go through the operator.
"""

import re
from typing import Optional

from app.config import STREET_NAME_CORRECTIONS, STREET_NAME_DISPLAY_CORRECTIONS, STREET_SUFFIXES

_LEADING_FRACTION = re.compile(r"^\d+/\d+\s+")
_WELL_LABEL = re.compile(r"^(?:#\s*\d+[A-Za-z]?\b\s*)+")
_HOUSE_NUMBER = re.compile(r"^\d+[A-Za-z]?(?:\s+\d+/\d+)?\s+")
# Only labels, house numbers or fractions ("#2", "30R", "1/2"): nothing to show.
_ONLY_NUMBER = re.compile(r"^[#\d\s/]+[A-Za-z]?$")
_PARCEL_TAG = re.compile(r"\s+m\s*/\s*p\b.*$", re.I)
_TRAILING_TOWN = re.compile(r",?\s+nantucket\b.*$", re.I)
_TRAILING_PAREN = re.compile(r"(\s+\([^)]*\))$")
_CORRECTIONS = {k.lower(): v for k, v in
                {**STREET_NAME_CORRECTIONS, **STREET_NAME_DISPLAY_CORRECTIONS}.items()}


def _fix_case(word: str) -> str:
    if len(word) > 1 and word.isalpha() and word.isupper():
        return word.capitalize()
    return word


def normalize_street_name(name: Optional[str]) -> Optional[str]:
    """Return the standard spelling of a street name (None/empty passes through)."""
    if not name:
        return name
    s = " ".join(name.split())
    s = _WELL_LABEL.sub("", s)
    s = _HOUSE_NUMBER.sub("", s)
    s = _LEADING_FRACTION.sub("", s)
    s = _PARCEL_TAG.sub("", s).strip()
    s = _TRAILING_TOWN.sub("", s).strip()
    if not s or _ONLY_NUMBER.match(s):
        # Nothing left but a label or a number: never show it (D-14).
        return None

    m = _TRAILING_PAREN.search(s)
    tail = m.group(1) if m else ""
    core = s[: m.start()] if m else s

    words = [_fix_case(w) for w in core.split()]
    if len(words) >= 2:
        full = STREET_SUFFIXES.get(words[-1].rstrip(".").lower())
        if full:
            words[-1] = full
    core = " ".join(words)
    core = _CORRECTIONS.get(core.lower(), core)
    return core + tail


def street_from_address(address: Optional[str]) -> Optional[str]:
    """Street name only, in its standard spelling. House numbers are never shown."""
    if not address:
        return None
    # Take portion before first comma
    street_part = address.split(",")[0].strip()
    # Strip leading house number + optional letter suffix (e.g. "30R"), and a
    # fraction that belongs to it (e.g. "12 1/2").
    street_part = re.sub(r"^\d+[A-Za-z]?(?:\s+\d+/\d+)?\s+", "", street_part)
    return normalize_street_name(street_part) if street_part else None


def apply_search_corrections(query: str) -> str:
    """Spell out known street names inside a free-text search ("10 5th Way" -> "10 Fifth Way").

    A correction applies only when the name ends the street part of the query
    (followed by a comma or the end), so "10 Millbrook Rd" never becomes
    "10 Millbrook Road Rd".
    """
    for wrong, right in STREET_NAME_CORRECTIONS.items():
        query = re.sub(rf"(?<![\w/]){re.escape(wrong)}(?=\s*(?:,|$))", right, query, flags=re.I)
    return query
