"""F-1: the feedback table behind /feedback and the /admin feedback list.

    feedback(id serial PK, created_at timestamptz NOT NULL DEFAULT now(),
             topic text NOT NULL, message text NOT NULL, page text, email text)

No IP address column, by design (privacy page: feedback keeps the message, the page
it was sent from, and the email address if given). Additive, no backfill, safe to
re-run (IF NOT EXISTS). Code before F-1 ignores the table; F-1's code needs it, so
run this BEFORE deploying F-1, or the form and the /admin list error.
Independent of 004 and 006.

Staging first:
    (set -a && . ~/.ackuifer/staging.env && set +a && \\
     python3 migrations/005_add_feedback.py --expect-env staging --dry-run)
    ... then without --dry-run, then --dry-run again ("nothing to do").

Production only after the staging rehearsal:
    (set -a && . ~/.ackuifer/prod.env && set +a && \\
     python3 migrations/005_add_feedback.py --expect-env prod --dry-run)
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
    "CREATE TABLE IF NOT EXISTS feedback ("
    " id SERIAL PRIMARY KEY,"
    " created_at TIMESTAMPTZ NOT NULL DEFAULT now(),"
    " topic TEXT NOT NULL,"
    " message TEXT NOT NULL,"
    " page TEXT,"
    " email TEXT)",
    "CREATE INDEX IF NOT EXISTS feedback_created_at_idx ON feedback (created_at DESC)",
]
EXPECTED_COLUMNS = ["id", "created_at", "topic", "message", "page", "email"]


def _columns(conn) -> list:
    return [r[0] for r in conn.execute(text(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_name = 'feedback' ORDER BY ordinal_position"))]


def main() -> int:
    p = argparse.ArgumentParser(description="Add the feedback table (F-1)")
    p.add_argument("--expect-env", required=True, choices=sorted(DB_ENV_FINGERPRINTS))
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    with engine.connect() as conn:
        if args.dry_run:
            conn.execute(text("SET TRANSACTION READ ONLY"))
        verify_db_identity(conn, args.expect_env, read_only=args.dry_run)
        existing = _columns(conn)
        conn.rollback()

    if existing:
        if existing != EXPECTED_COLUMNS:
            sys.exit(f"ABORT: a feedback table exists with columns {existing}, expected {EXPECTED_COLUMNS}")
        print(f"feedback table already exists with {existing}: nothing to do.")
        return 0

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
        cols = _columns(conn)
    if cols != EXPECTED_COLUMNS:
        sys.exit(f"ERROR: feedback columns after migration are {cols}, expected {EXPECTED_COLUMNS}")
    print(f"    feedback: {cols}")
    print("Done.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
