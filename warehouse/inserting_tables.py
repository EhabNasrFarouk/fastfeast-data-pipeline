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
            ON tickets.customer_id = dim_customer.customer_id AND dim_customer.is_current = true

            JOIN dim_agent
            ON tickets.agent_id = dim_agent.agent_id AND dim_agent.is_current = true

            JOIN dim_driver
            ON tickets.driver_id = dim_driver.driver_id AND dim_driver.is_current = true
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



# file_path = root / "data/tickets_sample_data.csv"
# lz = read_file(file_path, "123", "tickets")
# rs_lz = validate_file("123", str(file_path), lz, "stream", "tickets")

# load_tickets_to_dwh(rs_lz)
# ------------------------------------------------------------------

# ------------------------- Ticktet Events Table --------------------
def load_ticket_events_to_dwh(ticket_events: pl.LazyFrame):
    conn = get_connection()

    # Materializing the lazy frame before register it in DuckDB
    conn.register("ticket_events", ticket_events.collect())

    # Getting the agent surrogate key then inserting the data
    conn.execute("""
        INSERT INTO fact_ticket_events(
                event_id, ticket_id, agent_sk, event_ts, old_status, new_status, notes
            )

        SELECT te.event_id, te.ticket_id, ag.agent_sk, te.event_ts, te.old_status, te.new_status, te.notes
        FROM ticket_events AS te
        JOIN dim_agent AS ag
        ON te.agent_id = ag.agent_id 
    """)

    conn.close()



# file_path = root / "data/ticket_events_sample_data.json"
# lz = read_file(file_path, "123", "ticket_events")
# rs_lz = validate_file("123", str(file_path), lz, "stream", "ticket_events")

# load_ticket_events_to_dwh(rs_lz)
# -------------------------------------------------------------------

# ------------------------- Customers Table ------------------------
def load_customer_to_dwh(customers: pl.LazyFrame):
    # 1- Check if the customer is already in the DWH
    #   1.1- If yes, update the last record [is_current -> false, expiration_date -> now()]
    # 
    # 2- Insert the record with [is_current -> true, effective_date -> now(), expiration_date -> null] 
    conn = get_connection()

    # Getting the duplicated keys
    customer_keys = conn.execute("""
        SELECT dim_customer.customer_sk
        FROM customers
        JOIN dim_customer
        ON customers.customer_id = dim_customer.customer_id AND dim_customer.is_current = TRUE
    """).pl().lazy()

    # Updating the old dimensions
    conn.execute("""
        UPDATE dim_customer
        SET
            expiration_date = current_date,
            is_current = FALSE
        WHERE customer_sk IN (SELECT customer_sk FROM customer_keys)
    """)
    
    # Inserting the data
    conn.execute("""
        INSERT INTO dim_customer(customer_id, full_name, email_masked, phone_masked, gender, signup_date,
            region_id, segment_id, effective_date, expiration_date, is_current)

        SELECT customer_id, full_name, email, phone, gender, signup_date, 
            region_id, segment_id, current_date, NULL, true
        FROM customers
    """)

    
    conn.close()



# file_path = root / "data/customers.csv"
# lz = read_file(file_path, "123", "customers")
# rs_lz = validate_file("123", str(file_path), lz, "batch", "customers")

# load_customer_to_dwh(rs_lz)
# -------------------------------------------------------------------

# ------------------------- Agents Table ---------------------------
def load_agent_to_dwh(agents: pl.LazyFrame):
    conn = get_connection()

    # Getting the duplicated keys
    agent_keys = conn.execute("""
        SELECT dim_agent.agent_sk
        FROM agents
        JOIN dim_agent
        ON agents.agent_id = dim_agent.agent_id AND dim_agent.is_current = TRUE
    """).pl().lazy()

    # agent_keys.collect().write_csv(f"data/agents_test.csv")

    # Updating the old dimensions
    conn.execute("""
        UPDATE dim_agent
        SET
            expiration_date = current_date,
            is_current = FALSE
        WHERE agent_sk IN (SELECT agent_sk FROM agent_keys)
    """)
    
    # Inserting the data
    conn.execute("""
        INSERT INTO dim_agent (agent_id, agent_name, email_masked, phone_masked, skill_level, 
            hire_date, avg_handle_time_min, resolution_rate, csat_score, is_active, team_id,
            effective_date, expiration_date, is_current)

        SELECT agent_id, agent_name, agent_email, agent_phone, skill_level, hire_date, 
            avg_handle_time_min, resolution_rate, csat_score, is_active, team_id, current_date, NULL, true
        FROM agents
    """)

    
    conn.close()


# file_path = root / "data/agents.csv"
# lz = read_file(file_path, "123", "agents")
# rs_lz = validate_file("123", str(file_path), lz, "batch", "agents")

# load_agent_to_dwh(rs_lz)
# -------------------------------------------------------------------

# ------------------------- Drivers Table ---------------------------
def load_driver_to_dwh(drivers: pl.LazyFrame):
    conn = get_connection()

    # Getting the duplicated keys
    driver_keys = conn.execute("""
        SELECT dim_driver.driver_sk
        FROM drivers
        JOIN dim_driver
        ON drivers.driver_id = dim_driver.driver_id AND dim_driver.is_current = TRUE
    """).pl().lazy()

    # Updating the old dimensions
    conn.execute("""
        UPDATE dim_driver
        SET
            expiration_date = current_date,
            is_current = FALSE
        WHERE driver_sk IN (SELECT driver_sk FROM driver_keys)
    """)
    
    # Inserting the data
    conn.execute("""
        INSERT INTO dim_driver (driver_id, driver_name, phone_masked, national_id_masked, shift, 
            vehicle_type, hire_date, rating_avg, on_time_rate, cancel_rate, completed_deliveries, 
            is_active, region_id, effective_date, expiration_date, is_current)

        SELECT driver_id, driver_name, driver_phone, national_id, shift, vehicle_type, hire_date, 
            rating_avg, on_time_rate, cancel_rate, completed_deliveries, is_active, region_id, 
            current_date, NULL, true
        FROM drivers
    """)

    
    conn.close()


# file_path = root / "data/drivers.csv"
# lz = read_file(file_path, "123", "drivers")
# rs_lz = validate_file("123", str(file_path), lz, "batch", "drivers")

# load_driver_to_dwh(rs_lz)
# -------------------------------------------------------------------

# ------------------------- Rmaining Dimension Tables ---------------------------
def load_dimensions_to_dwh(lz: pl.LazyFrame, dimension_table: str):
    conn = get_connection()

    # Categories
    if dimension_table == 'categories':
        conn.execute("""
            INSERT OR REPLACE INTO dim_category 
            SELECT category_id, category_name FROM lz
        """)

    # Restaurants
    elif dimension_table == 'restaurants':
        conn.execute("""
            INSERT INTO dim_restaurant (restaurant_id, restaurant_name, price_tier, rating_avg, 
                prep_time_avg_min, is_active, region_id, category_id)
            
            SELECT restaurant_id, restaurant_name, price_tier, rating_avg, prep_time_avg_min, 
                is_active, region_id, category_id
            FROM lz

            ON CONFLICT (restaurant_id) DO UPDATE SET
                restaurant_name = EXCLUDED.restaurant_name,
                price_tier = EXCLUDED.price_tier,
                rating_avg = EXCLUDED.rating_avg,
                prep_time_avg_min = EXCLUDED.prep_time_avg_min,
                is_active = EXCLUDED.is_active,
        """)

    # Segments
    elif dimension_table == 'segments':
        conn.execute("""
            INSERT OR REPLACE INTO dim_segment 
            
            SELECT segment_id, segment_name, discount_pct, priority_support
            FROM lz
        """)
    
    # Teams
    elif dimension_table == 'teams':
        conn.execute("""
            INSERT OR REPLACE INTO dim_team 
            
            SELECT team_id, team_name
            FROM lz
        """)
    
    # Channels
    elif dimension_table == 'channels':
        conn.execute("""
            INSERT OR REPLACE INTO dim_channel 
            
            SELECT channel_id, channel_name
            FROM lz
        """)
    
    # Priorities
    elif dimension_table == 'priorities':
        conn.execute("""
            INSERT OR REPLACE INTO dim_priority 
            
            SELECT priority_id, priority_code, priority_name, sla_first_response_min, sla_resolution_min
            FROM lz
        """)
    
    conn.close()


# dimensions = ["categories", "restaurants", "segments", "teams", "channels", "priorities"]
# for dim in dimensions:
#     file_path = root / f"data/master/{dim}.csv"
#     lz = read_file(file_path, "123", dim)
#     rs_lz = validate_file("123", str(file_path), lz, "batch", dim)
#     load_dimensions_to_dwh(rs_lz, dim)

# -------------------------------------------------------------------
