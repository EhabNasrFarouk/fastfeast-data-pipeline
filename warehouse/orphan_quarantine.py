import io
import sys
import json
import polars as pl
from pathlib import Path

root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(root))
from ingestion.file_tracker import get_connection
from warehouse.inserting_tables import LOADERS
from config.config_loader import load_config

metadata = load_config()

# print(metadata)

def build_references(metadata):

    orphan_config = metadata["orphan_handling"]
    warehouse_tables = orphan_config["warehouse_tables"]

    print(f"[QUARANTINE] Warehouse tables: {warehouse_tables}")

    references = {}

    # Read foreign keys from the validation section.
    all_tables = metadata.get("validation", {})

    for table, config in all_tables.items():

        references[table] = []

        foreign_keys = config.get("foreign_keys", {})

        for column, reference in foreign_keys.items():

            # Example: customers.customer_id
            parent_table, parent_column = reference.split(".")

            warehouse_table = warehouse_tables.get(parent_table)

            if warehouse_table is None:
                raise ValueError(
                    f"Warehouse table not found for {parent_table}"
                )

            condition = "TRUE"

            # Only use current SCD records.
            if table in ["orders", "tickets"] and parent_table == "customers":
                condition = "r.is_current"

            references[table].append(
                (
                    column,
                    warehouse_table,
                    parent_column,
                    condition
                )
            )

    print(f"[QUARANTINE] References: {references}")

    return references


REFERENCES = build_references(metadata)



orphan_config = metadata["orphan_handling"]

LOAD_ORDER = orphan_config["load_order"]

ID_COLUMN = orphan_config["id_columns"]


def init_orphan_table(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS orphan_quarantine (
            source_table   VARCHAR,
            record_id      VARCHAR,
            record_raw     VARCHAR,
            missing_refs   VARCHAR,
            status         VARCHAR DEFAULT 'pending',   -- pending | processed
            retry_count    INTEGER DEFAULT 0,
            quarantined_at TIMESTAMP DEFAULT now(),
            processed_at   TIMESTAMP,
            PRIMARY KEY (source_table, record_id)
        )
    """)


# ---------------------------- 1. Detect ----------------------------
def find_orphans(conn, table: str, df: pl.DataFrame) -> pl.DataFrame:
    """Returns (row_number, missing_ref) for every non-null reference that has no parent yet."""
    print(f"[QUARANTINE] Finding orphans in {table}...")
    if not REFERENCES[table]:
        return pl.DataFrame(schema={"row_number": pl.UInt32, "missing_ref": pl.String})
    conn.register("incoming", df.to_arrow())
    print(f"[QUARANTINE] Checking {len(REFERENCES[table])} references for {table}...")
    queries = [
        f"""SELECT t.row_number, '{col} = ' || CAST(t.{col} AS VARCHAR) || ' not in {ref}' AS missing_ref
            FROM incoming t
            WHERE t.{col} IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM {ref} r WHERE r.{ref_col} = t.{col} AND {cond})"""
        for col, ref, ref_col, cond in REFERENCES[table]
    ]
    rows = conn.execute(" UNION ALL ".join(queries)).fetchall()
    result = pl.DataFrame(rows, schema={"row_number": pl.UInt32, "missing_ref": pl.String}, orient="row")
    conn.unregister("incoming")
    return result


# ---------------------------- 2. Quarantine ----------------------------
def quarantine(conn, table: str, df: pl.DataFrame, orphans: pl.DataFrame):
    reasons = orphans.group_by("row_number").agg(pl.col("missing_ref").str.join("; "))
    bad = df.join(reasons, on="row_number")

    records = pl.DataFrame({
        "source_table": [table] * len(bad),
        "record_id": bad[ID_COLUMN[table]].cast(pl.String).to_list(),
        "record_raw": [json.dumps(r, default=str) for r in bad.drop("row_number", "missing_ref").iter_rows(named=True)],
        "missing_refs": bad["missing_ref"].to_list(),
    })
    conn.register("bad_rows", records.to_arrow())
    conn.execute("""
        INSERT INTO orphan_quarantine (source_table, record_id, record_raw, missing_refs)
        SELECT source_table, record_id, record_raw, missing_refs FROM bad_rows
        ON CONFLICT (source_table, record_id) DO UPDATE SET
            record_raw = excluded.record_raw,
            missing_refs = excluded.missing_refs,
            status = 'pending'
    """)
    conn.unregister("bad_rows")


# ---------------------------- Entry point for new data ----------------------------
def load_with_quarantine(table: str, lf: pl.LazyFrame) -> dict:
    """Loads valid rows; rows with missing references go to quarantine."""
    df = lf.collect()
    conn = get_connection()
    init_orphan_table(conn)

    try:
        conn.execute("BEGIN")
        print(df)
        orphans = find_orphans(conn, table, df)
        print(f"[QUARANTINE] Found orphans in {table}: {len(orphans)}")
        bad_rows = orphans["row_number"].unique()
        print(orphans)
        if len(bad_rows) > 0:
            quarantine(conn, table, df, orphans)

        print(f"[QUARANTINE] Loading {table}: {len(df) - len(bad_rows)} rows, quarantined: {len(bad_rows)}")
        good = df.filter(~pl.col("row_number").is_in(bad_rows))
        print(f"[QUARANTINE] Good rows for {table}: {len(good)}")
        print(good.head(5).to_dicts())
        if len(good) > 0:
            LOADERS[table](conn, good)
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()

    return {"loaded": len(good), "quarantined": len(bad_rows)}


# ---------------------------- 3-6. Periodic reprocessing ----------------------------
def reprocess_quarantine() -> dict:
    """Run periodically: reload quarantined rows whose missing parents have arrived."""
    conn = get_connection()
    init_orphan_table(conn)
    summary = {}

    for table in LOAD_ORDER:
        rows = conn.execute("""
            SELECT record_id, record_raw FROM orphan_quarantine
            WHERE source_table = ? AND status = 'pending'
        """, [table]).fetchall()
        if not rows:
            continue

        # Rebuild the records
        raw = "[" + ",".join(r[1] for r in rows) + "]"
        df = pl.read_json(io.BytesIO(raw.encode())).with_row_index("row_number")

        # Which ones still miss a parent?
        orphans = find_orphans(conn, table, df)
        still_missing = orphans["row_number"].unique()
        ready = df.filter(~pl.col("row_number").is_in(still_missing))

        # Count another failed attempt for those still waiting
        waiting = df.filter(pl.col("row_number").is_in(still_missing))[ID_COLUMN[table]].cast(pl.String).to_list()
        if waiting:
            conn.execute(f"""
                UPDATE orphan_quarantine SET retry_count = retry_count + 1
                WHERE source_table = ? AND record_id IN ({",".join("?" * len(waiting))})
            """, [table] + waiting)
        if len(ready) == 0:
            continue

        # Reprocess ready ones and mark them processed in one transaction
        try:
            conn.execute("BEGIN")
            LOADERS[table](conn, ready)
            ids = ready[ID_COLUMN[table]].cast(pl.String).to_list()
            conn.execute(f"""
                UPDATE orphan_quarantine
                SET status = 'processed', processed_at = now()
                WHERE source_table = ? AND record_id IN ({",".join("?" * len(ids))})
            """, [table] + ids)
            conn.execute("COMMIT")
            summary[table] = len(ready)
        except Exception as e:
            conn.execute("ROLLBACK")
            print(f"[QUARANTINE] Reprocessing {table} failed: {e}")

    conn.close()
    print(f"[QUARANTINE] Reprocessed: {summary or 'nothing'}")
    return summary
