#!/usr/bin/env python3
"""Find pfas_results records where pfas6_sum is mathematically inconsistent
with the individual compound columns.

A record is flagged when pfas6_sum is less than the largest individual
regulated compound value (PFOS, PFOA, PFHxS, PFNA, PFHpA, PFDA) at or above the
reporting limit, which is impossible for a lab's certified total.

D-10 (2026-11-29): values below the reporting limit (PFAS_REPORTING_LIMIT) are
trace J values. Labs leave them out of the PFAS6 total, so an ND total beside
trace amounts is correct and is not flagged.

Surfaced in Session 10 as Bug #4. Working hypothesis is a units/scale
mismatch (ug/L vs ng/L, factor of 1000) or a regex in
app/scrapers/laserfiche.py:_extract_compound_value capturing the wrong
column during PFAS6 extraction. Session 10 counted ~142 affected records
out of ~298 surviving pfas_results — this script is the canonical way to
re-derive that list.

USAGE
    python3 scripts/find_inconsistent_pfas6.py --expect-env staging
    python3 scripts/find_inconsistent_pfas6.py --expect-env prod --limit 20
    python3 scripts/find_inconsistent_pfas6.py --expect-env staging --csv > /tmp/inconsistent.csv

The script is read-only: the session is opened read-only, so Postgres rejects
any write. --expect-env is required and the run aborts unless the connected DB
matches DB_ENV_FINGERPRINTS in app/config.py (D-6).
"""

import argparse
import csv
import os
import sys

try:
    from dotenv import load_dotenv
except ImportError:
    sys.exit("ERROR: python-dotenv not installed. pip install python-dotenv")

try:
    import psycopg2
    from psycopg2.extras import RealDictCursor
except ImportError:
    sys.exit("ERROR: psycopg2 not installed. pip install psycopg2-binary")

load_dotenv()

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from app.config import DB_ENV_FINGERPRINTS, PFAS_REPORTING_LIMIT  # noqa: E402
from app.db_identity import verify_db_identity  # noqa: E402

# Only values at or above the reporting limit count (D-10): trace J values are
# never part of a lab's PFAS6 total. calculated_sum is the six added that way.
QUERY = """
SELECT
    id,
    laserfiche_doc_id,
    map_number,
    parcel_number,
    neighborhood,
    street_name,
    sample_date,
    pfos, pfoa, pfhxs, pfna, pfhpa, pfda,
    pfas6_sum,
    result_status,
    GREATEST(
        CASE WHEN pfos >= %(limit)s THEN pfos ELSE 0 END,
        CASE WHEN pfoa >= %(limit)s THEN pfoa ELSE 0 END,
        CASE WHEN pfhxs >= %(limit)s THEN pfhxs ELSE 0 END,
        CASE WHEN pfna >= %(limit)s THEN pfna ELSE 0 END,
        CASE WHEN pfhpa >= %(limit)s THEN pfhpa ELSE 0 END,
        CASE WHEN pfda >= %(limit)s THEN pfda ELSE 0 END
    ) AS max_compound,
    (
        CASE WHEN pfos >= %(limit)s THEN pfos ELSE 0 END +
        CASE WHEN pfoa >= %(limit)s THEN pfoa ELSE 0 END +
        CASE WHEN pfhxs >= %(limit)s THEN pfhxs ELSE 0 END +
        CASE WHEN pfna >= %(limit)s THEN pfna ELSE 0 END +
        CASE WHEN pfhpa >= %(limit)s THEN pfhpa ELSE 0 END +
        CASE WHEN pfda >= %(limit)s THEN pfda ELSE 0 END
    ) AS calculated_sum
FROM pfas_results
WHERE COALESCE(pfas6_sum, 0) < GREATEST(
        CASE WHEN pfos >= %(limit)s THEN pfos ELSE 0 END,
        CASE WHEN pfoa >= %(limit)s THEN pfoa ELSE 0 END,
        CASE WHEN pfhxs >= %(limit)s THEN pfhxs ELSE 0 END,
        CASE WHEN pfna >= %(limit)s THEN pfna ELSE 0 END,
        CASE WHEN pfhpa >= %(limit)s THEN pfhpa ELSE 0 END,
        CASE WHEN pfda >= %(limit)s THEN pfda ELSE 0 END
    )
ORDER BY (
        CASE WHEN pfos >= %(limit)s THEN pfos ELSE 0 END +
        CASE WHEN pfoa >= %(limit)s THEN pfoa ELSE 0 END +
        CASE WHEN pfhxs >= %(limit)s THEN pfhxs ELSE 0 END +
        CASE WHEN pfna >= %(limit)s THEN pfna ELSE 0 END +
        CASE WHEN pfhpa >= %(limit)s THEN pfhpa ELSE 0 END +
        CASE WHEN pfda >= %(limit)s THEN pfda ELSE 0 END
    ) - COALESCE(pfas6_sum, 0) DESC;
"""


def _fmt_num(val):
    """Format a Decimal/None as a fixed-width number string."""
    if val is None:
        return "    ND"
    try:
        return f"{float(val):>6.2f}"
    except (TypeError, ValueError):
        return str(val)[:6]


def main():
    parser = argparse.ArgumentParser(
        description="Find pfas_results records where pfas6_sum < max(compound)."
    )
    parser.add_argument(
        "--csv",
        action="store_true",
        help="Emit results as CSV to stdout (full per-compound values).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Limit output to N most-discrepant rows.",
    )
    parser.add_argument(
        "--expect-env",
        choices=sorted(DB_ENV_FINGERPRINTS),
        required=True,
        help="REQUIRED. Environment you intend to read; aborts if the DB differs.",
    )
    args = parser.parse_args()

    db_url = os.environ.get("DATABASE_URL")
    if not db_url:
        sys.exit("ERROR: DATABASE_URL not set. Check your .env file.")

    try:
        conn = psycopg2.connect(db_url)
        conn.set_session(readonly=True)
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            verify_db_identity(cur, args.expect_env, read_only=True,
                               out=sys.stderr if args.csv else sys.stdout)
            cur.execute(QUERY, {"limit": PFAS_REPORTING_LIMIT})
            rows = cur.fetchall()
        conn.close()
    except psycopg2.Error as e:
        sys.exit(f"ERROR: Database query failed: {e}")

    if args.limit:
        rows = rows[: args.limit]

    if not rows:
        print("No inconsistent records found.")
        return

    if args.csv:
        # Convert any Decimal/date values to strings for CSV
        fieldnames = list(rows[0].keys())
        writer = csv.DictWriter(sys.stdout, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: ("" if v is None else str(v)) for k, v in row.items()})
        return

    # Human-readable summary
    print(
        f"Found {len(rows)} pfas_results records where pfas6_sum < max(compound)."
    )
    print(
        "Expected after the D-10 correction: none. Check each against its PDF."
    )
    print()

    header = (
        f"{'doc_id':>9}  {'street':<24}  {'date':<10}  "
        f"{'pfas6':>7}  {'max':>7}  {'calc_sum':>8}  {'status':<12}"
    )
    print(header)
    print("-" * len(header))

    for r in rows:
        doc_id = str(r["laserfiche_doc_id"] or "?")[:9]
        street = (r["street_name"] or "")[:24]
        date = str(r["sample_date"] or "?")[:10]
        pfas6 = _fmt_num(r["pfas6_sum"])
        max_cmp = _fmt_num(r["max_compound"])
        calc = _fmt_num(r["calculated_sum"])
        status = (r["result_status"] or "?")[:12]
        print(
            f"{doc_id:>9}  {street:<24}  {date:<10}  "
            f"{pfas6:>7}  {max_cmp:>7}  {calc:>8}  {status:<12}"
        )

    print()
    print("Tip: rerun with --csv > /tmp/inconsistent.csv for full compound values.")


if __name__ == "__main__":
    main()