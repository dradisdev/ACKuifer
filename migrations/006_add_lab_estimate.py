"""D-11: add the lab-estimate flag behind the popup note "Lab estimate. The actual
value may be higher." (a PFAS6 value the lab flagged E, with no re-run).

    pfas_results.lab_estimate              boolean NOT NULL DEFAULT false
    source_discovery_results.lab_estimate  boolean NOT NULL DEFAULT false

Additive, no backfill, safe to re-run (IF NOT EXISTS). Old code ignores the new
columns. The D-11 code reads them, so run this BEFORE deploying that code, or the
map API and /admin error. (005 is reserved for F-1's feedback table; the two are
independent.)

Staging first:
    set -a && . ~/.ackuifer/staging.env && set +a
    python3 migrations/006_add_lab_estimate.py --expect-env staging

Production only after the staging rehearsal (override DATABASE_URL per command):
    DATABASE_URL="<prod url>" python3 migrations/006_add_lab_estimate.py --expect-env prod

Add --dry-run to check identity and print the plan without writing.
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sqlalchemy import text  # noqa: E402

from app.config import DB_ENV_FINGERPRINTS  # noqa: E402
from app.database import engine  # noqa: E402
from app.db_identity import verify_db_identity  # noqa: E402

STATEMENTS = [
    "ALTER TABLE pfas_results ADD COLUMN IF NOT EXISTS lab_estimate BOOLEAN NOT NULL DEFAULT false",
    "ALTER TABLE source_discovery_results ADD COLUMN IF NOT EXISTS lab_estimate BOOLEAN NOT NULL DEFAULT false",
]

COLUMNS = [("pfas_results", "lab_estimate"), ("source_discovery_results", "lab_estimate")]


def main() -> int:
    p = argparse.ArgumentParser(description="Add lab_estimate columns (D-11)")
    p.add_argument("--expect-env", required=True, choices=sorted(DB_ENV_FINGERPRINTS))
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    with engine.connect() as conn:
        verify_db_identity(conn, args.expect_env)

    if args.dry_run:
        print("Dry run; would execute:")
        for s in STATEMENTS:
            print("   ", s)
        return 0

    with engine.begin() as conn:
        conn.execute(text("SET LOCAL lock_timeout = '10s'"))
        for s in STATEMENTS:
            conn.execute(text(s))

    with engine.connect() as conn:
        for table, col in COLUMNS:
            found = conn.execute(text(
                "SELECT data_type, column_default FROM information_schema.columns "
                "WHERE table_name = :t AND column_name = :c"), {"t": table, "c": col}).first()
            if not found:
                sys.exit(f"ERROR: {table}.{col} missing after migration")
            print(f"    {table}.{col}: {found[0]} default {found[1]}")
    print("Done.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
