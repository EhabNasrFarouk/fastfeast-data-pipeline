import polars as pl
import sys
from pathlib import Path

root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(root))
from ingestion.parser import read_file
from validation.file_validation import validate_file
from ingestion.file_tracker import get_connection


# ------------------------- Ticktets Table -------------------------
def load_tickets_to_dwh(tickets: pl.LazyFrame):    
    # Calculated Columns [first_response_min: INTEGER, resolution_min: INTEGER, sla_first_response_breached: BOOLEAN, sla_resolution_breached: BOOLEAN, is_reopened: BOOLEAN, is_resolved: BOOLEAN]
    tickets = tickets.with_columns(
        first_response_min = (pl.col('first_response_at') - pl.col('created_at')).dt.total_minutes(),
        resolution_min = (pl.col('resolved_at') - pl.col('created_at')).dt.total_minutes(),
        sla_first_response_breached = pl.when(pl.col('first_response_at') > pl.col('sla_first_due_at')).then(True).otherwise(False),
        sla_resolution_breached = pl.when(pl.col('resolved_at') > pl.col('sla_resolve_due_at')).then(True).otherwise(False),
        is_reopened = pl.when(pl.col('status') == 'Reopened').then(True).otherwise(False),
        is_resolved = pl.when(pl.col('status') == 'Resolved').then(True).otherwise(False)
    )

    # Handling Surrogate Keys [customer_sk, agent_sk, driver_sk]
    conn = get_connection()
    tickets = conn.execute("""
            SELECT tickets.*, dim_customer.customer_sk, dim_agent.agent_sk, dim_driver.driver_sk
            FROM tickets
            JOIN dim_customer
            ON tickets.customer_id = dim_customer.customer_id AND is_current = true

            JOIN dim_agent
            ON tickets.agent_id = dim_agent.agent_id AND is_current = true

            JOIN dim_driver
            ON tickets.driver_id = dim_driver.driver_id AND is_current = true
        """).pl().lazy()

    # tickets.collect().write_csv(f"data/tickets_test.csv")
    # print(tickets.collect())

    # Loading the lazy frame to the DWH
    conn.execute("""
        INSERT INTO fact_tickets(
            ticket_id, order_id, customer_sk, driver_sk, restaurant_id, agent_sk, reason_id, priority_id, channel_id,
            status, refund_amount, created_at, first_response_at, resolved_at, sla_first_due_at, sla_resolve_due_at, 
            first_response_min, resolution_min, sla_first_response_breached, sla_resolution_breached, is_reopened, is_resolved
        )

        SELECT ticket_id, order_id, customer_sk, driver_sk, restaurant_id, agent_sk, reason_id, priority_id, channel_id,
            status, refund_amount, created_at, first_response_at, resolved_at, sla_first_due_at, sla_resolve_due_at, 
            first_response_min, resolution_min, sla_first_response_breached, sla_resolution_breached, is_reopened, is_resolved
        FROM tickets
    """)

    conn.close()



file_path = root / "data/tickets_sample_data.csv"
lz = read_file(file_path, "123", "tickets")
rs_lz = validate_file("123", str(file_path), lz, "stream", "tickets")

# print(rs_lz.collect())
load_tickets_to_dwh(rs_lz)
# ---------------------------------------------------------------------