"""К2 step 4 for chain 6: the catalogue, written live by the Rust worker —
the chain's record of its own write instants, kept through two functions, and
the catalogue's history the worker writes after a products write (the Rust
plan, revision 4).

Revision ID: 0044_k2_catalogue_live
Revises: 0043_ad_spend
Created: 2026-12-05

WHY

Chain 6's writer keeps, in the transaction that writes the catalogue, a record
of the instants it has written at: the row `writes:<table>` of
`meta.chain_watermarks` (`core/pg_catalogue_write.py`, `_land`). The standing
watch reads a row stamped at any other instant as written round the chain,
CRITICAL (`core/pg_chain_invariants.py`). So a live write of `bronze.categories`
or `bronze.products` must keep that record exactly as Python keeps it, and the
worker may write no row of `meta.chain_watermarks`: a grant on the table would
let it write an `executor:` switch, which only a person writes (K0).

Two functions carry the record instead, each running Python's own statements
byte for byte (`tests/unit/test_k2_catalogue_live_revision.py` holds them to
`core.pg_catalogue_write`), on the one key `writes:<table>` of a catalogue
table, and refusing any other table:

- `meta.k2_catalogue_record_open(target)`: the empty record created if absent,
  then locked and returned — `_RECORD_CREATE_SQL` and `_RECORD_LOCK_SQL`, the
  first statements of a write after the owner rows;
- `meta.k2_catalogue_record_close(target, stamps, previous)`: the record
  rewritten — `_RECORD_WRITE_SQL`, the last statement of a write: this write's
  instant, every earlier stamp a row still carries, and `last_ok_at` as the
  write found it.

Both run in the caller's transaction, so the lock and the rewrite are the
write's, as Python's are. SECURITY DEFINER, owned by ks_app — which runs the
migrations, owns `meta` and writes the record today — with `search_path`
pinned to pg_catalog and every table named by its schema. EXECUTE is revoked
from PUBLIC, so no other login reaches `meta.chain_watermarks` through them,
and granted to the worker's login where it exists.

WHAT ELSE IT GRANTS

After a products write commits, Python writes the catalogue's history,
`app.catalogue_versions`, in a transaction of its own
(`_capture_versions`, revision 0036); the worker does the same after its
write. It needs SELECT and INSERT on the table, USAGE on its id sequence, and
MAINTAIN (PostgreSQL 17), which lets it take the capture's `LOCK TABLE … IN
SHARE ROW EXCLUSIVE MODE` with neither UPDATE nor DELETE: the history is
append-only and the worker may not rewrite it. `bronze.categories` and
`bronze.products` were granted by 0042.

DOWNGRADE

Revokes the worker's grants and drops the two functions. A worker built for
this revision refuses every live batch below it (`k2_live.rs`, the revision
check), so Python writes them; set `executor:k2:categories` and
`executor:k2:products` back to `python` first all the same.
"""
from alembic import op

revision = "0044_k2_catalogue_live"
down_revision = "0043_ad_spend"
branch_labels = None
depends_on = None

WORKER = "ks_rust_worker"
OWNER = "ks_app"

# Chain 6's two tables, as `core.pg_catalogue_write.CHAIN_TABLES` names them.
TABLES = ("bronze.products", "bronze.categories")

# `core.pg_catalogue_write`'s record statements, frozen here as they ran when
# this revision was written; the unit test holds each to the module's own.
RECORD_PREFIX = "writes:"
EMPTY_RECORD = '{"stamps": [], "previous": null}'
RECORD_CREATE = (
    "INSERT INTO meta.chain_watermarks (key, value, updated_at) "
    "VALUES ($1, $2, now()) ON CONFLICT (key) DO NOTHING")
RECORD_LOCK = "SELECT value FROM meta.chain_watermarks WHERE key = $1 FOR UPDATE"
_RECORD_WRITE = (
    "UPDATE meta.chain_watermarks SET updated_at = now(), value = "
    "jsonb_build_object("
    "'stamps', (SELECT COALESCE(jsonb_agg(s ORDER BY s), '[]'::jsonb) FROM ("
    "SELECT DISTINCT (extract(epoch FROM mirrored_at) * 1000000)::bigint AS s "
    "FROM {table} WHERE mirrored_at = now() OR "
    "(extract(epoch FROM mirrored_at) * 1000000)::bigint = ANY($2::bigint[])) kept), "
    "'previous', (extract(epoch FROM $3::timestamptz) * 1000000)::bigint"
    ")::text WHERE key = $1")
RECORD_WRITE = {table: _RECORD_WRITE.format(table=table) for table in TABLES}

OPEN = "meta.k2_catalogue_record_open"
CLOSE = "meta.k2_catalogue_record_close"
OPEN_SIGNATURE = f"{OPEN}(text)"
CLOSE_SIGNATURE = f"{CLOSE}(text, bigint[], timestamptz)"

# Each statement runs as written, through EXECUTE … USING, between these
# delimiters: no quote of it is doubled, so the test compares it as it is.
QUOTE = "$sql$"


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _quoted(statement: str) -> str:
    assert QUOTE not in statement and "$function$" not in statement, statement
    return f"{QUOTE}{statement}{QUOTE}"


_SAFE = """SECURITY DEFINER
SET search_path = pg_catalog, pg_temp"""

_TABLES_SQL = ", ".join(_literal(table) for table in TABLES)


def _open_ddl() -> str:
    key = f"{_literal(RECORD_PREFIX)} || target"
    return f"""
CREATE OR REPLACE FUNCTION {OPEN}(target text)
RETURNS text
LANGUAGE plpgsql
{_SAFE}
AS $function$
DECLARE
    stored text;
BEGIN
    IF target IS NULL OR target NOT IN ({_TABLES_SQL}) THEN
        RAISE EXCEPTION 'not a catalogue table: %', target;
    END IF;
    EXECUTE {_quoted(RECORD_CREATE)}
        USING {key}, {_literal(EMPTY_RECORD)}::text;
    EXECUTE {_quoted(RECORD_LOCK)}
        INTO stored USING {key};
    RETURN stored;
END
$function$
"""


def _close_ddl() -> str:
    branches = []
    for index, table in enumerate(TABLES):
        keyword = "IF" if index == 0 else "ELSIF"
        branches.append(
            f"    {keyword} target = {_literal(table)} THEN\n"
            f"        EXECUTE {_quoted(RECORD_WRITE[table])}\n"
            f"            USING {_literal(RECORD_PREFIX + table)}::text, stamps, previous;")
    body = "\n".join(branches)
    return f"""
CREATE OR REPLACE FUNCTION {CLOSE}(target text, stamps bigint[], previous timestamptz)
RETURNS void
LANGUAGE plpgsql
{_SAFE}
AS $function$
BEGIN
{body}
    ELSE
        RAISE EXCEPTION 'not a catalogue table: %', target;
    END IF;
END
$function$
"""


FUNCTION_DDL = (_open_ddl(), _close_ddl())

# ks_app owns them wherever it exists, so they never run as the superuser
# somebody migrated with. Run as ks_app, as production's `migrate` runs, both
# statements change nothing.
OWNERSHIP = f"""
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{OWNER}') THEN
        ALTER FUNCTION {OPEN_SIGNATURE} OWNER TO {OWNER};
        ALTER FUNCTION {CLOSE_SIGNATURE} OWNER TO {OWNER};
    END IF;
END
$$
"""

# PostgreSQL grants EXECUTE on a new function to PUBLIC: taken back, always.
REVOKE_PUBLIC = (
    f"REVOKE EXECUTE ON FUNCTION {OPEN_SIGNATURE} FROM PUBLIC",
    f"REVOKE EXECUTE ON FUNCTION {CLOSE_SIGNATURE} FROM PUBLIC",
)

FUNCTION_GRANTS = (
    f"GRANT EXECUTE ON FUNCTION {OPEN_SIGNATURE} TO {WORKER}",
    f"GRANT EXECUTE ON FUNCTION {CLOSE_SIGNATURE} TO {WORKER}",
)
# The history: read, appended to and locked, never rewritten.
CATALOGUE_GRANTS = (
    f"GRANT SELECT, INSERT, MAINTAIN ON app.catalogue_versions TO {WORKER}",
    f"GRANT USAGE ON SEQUENCE app.catalogue_versions_id_seq TO {WORKER}",
)
WORKER_GRANTS = FUNCTION_GRANTS + CATALOGUE_GRANTS


def _for_the_worker(statements) -> str:
    listed = ",\n            ".join(_literal(s) for s in statements)
    return f"""
    DO $$
    DECLARE
        statement TEXT;
    BEGIN
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{WORKER}') THEN
            FOREACH statement IN ARRAY ARRAY[
            {listed}
            ]::text[] LOOP
                EXECUTE statement;
            END LOOP;
        END IF;
    END
    $$
    """


def _revoke(grant: str) -> str:
    return grant.replace("GRANT ", "REVOKE ", 1).replace(f" TO {WORKER}", f" FROM {WORKER}")


def upgrade() -> None:
    for ddl in FUNCTION_DDL:
        op.execute(ddl)
    op.execute(OWNERSHIP)
    for statement in REVOKE_PUBLIC:
        op.execute(statement)
    op.execute(_for_the_worker(WORKER_GRANTS))


def downgrade() -> None:
    op.execute(_for_the_worker([_revoke(g) for g in reversed(WORKER_GRANTS)]))
    op.execute(f"DROP FUNCTION IF EXISTS {CLOSE_SIGNATURE}")
    op.execute(f"DROP FUNCTION IF EXISTS {OPEN_SIGNATURE}")
