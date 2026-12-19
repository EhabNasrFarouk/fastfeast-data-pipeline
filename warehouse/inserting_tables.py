import polars as pl
import sys
from pathlib import Path

root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(root))
from ingestion.parser import read_file
from validation.file_validation import validate_file
from ingestion.file_tracker import get_connection



def simple(table, key, cols):
    """Loader for dimensions whose columns map 1:1 from the source file."""
    def loader(conn, df):
        conn.register("incoming", df.to_arrow())
        upsert(conn, table, key, cols, f"SELECT {', '.join(cols)} FROM incoming")
        conn.unregister("incoming")
    return loader
# ------------------------- Ticktets Table -------------------------
def load_tickets_to_dwh(conn, df: pl.DataFrame):
    conn.register("incoming", df.to_arrow())
    conn.execute("""
        INSERT INTO fact_tickets (
            ticket_id, order_id, customer_sk, agent_sk, driver_sk, restaurant_id,
            reason_id, priority_id, channel_id, status, refund_amount,
            created_at, first_response_at, resolved_at, sla_first_due_at, sla_resolve_due_at,
            first_response_min, resolution_min,
            sla_first_response_breached, sla_resolution_breached, is_reopened, is_resolved)
        WITH t AS (
            SELECT ticket_id, order_id, customer_id, agent_id, driver_id, restaurant_id,
                   reason_id, priority_id, channel_id, status,
                   CAST(refund_amount AS DECIMAL(10,2)) AS refund_amount,
                   CAST(created_at AS TIMESTAMP)         AS created_at,
                   CAST(first_response_at AS TIMESTAMP)  AS first_response_at,
                   CAST(resolved_at AS TIMESTAMP)        AS resolved_at,
                   CAST(sla_first_due_at AS TIMESTAMP)   AS sla_first_due_at,
                   CAST(sla_resolve_due_at AS TIMESTAMP) AS sla_resolve_due_at
            FROM incoming
        )
        SELECT t.ticket_id, t.order_id, c.customer_sk, a.agent_sk, d.driver_sk, t.restaurant_id,
               t.reason_id, t.priority_id, t.channel_id, t.status, t.refund_amount,
               t.created_at, t.first_response_at, t.resolved_at, t.sla_first_due_at, t.sla_resolve_due_at,
               date_diff('minute', t.created_at, t.first_response_at),
               date_diff('minute', t.created_at, t.resolved_at),
               COALESCE(t.first_response_at > t.sla_first_due_at, FALSE),
               COALESCE(t.resolved_at > t.sla_resolve_due_at, FALSE),
               t.status = 'Reopened',
               t.status = 'Resolved'
        FROM t
        LEFT JOIN dim_customer c ON c.customer_id = t.customer_id AND c.is_current
        LEFT JOIN dim_agent    a ON a.agent_id    = t.agent_id    AND a.is_current
        LEFT JOIN dim_driver   d ON d.driver_id   = t.driver_id   AND d.is_current
        ON CONFLICT DO NOTHING
    """)
    conn.unregister("incoming")



# file_path = root / "data/tickets_sample_data.csv"
# lz = read_file(file_path, "123", "tickets")
# rs_lz = validate_file("123", str(file_path), lz, "stream", "tickets")

# load_tickets_to_dwh(rs_lz)
# ------------------------------------------------------------------

# ------------------------- Ticktet Events Table --------------------
def load_ticket_events_to_dwh(conn, df: pl.DataFrame):
    conn.register("incoming", df.to_arrow())
    conn.execute("""
        INSERT INTO fact_ticket_events (event_id, ticket_id, agent_sk, event_ts, old_status, new_status, notes)
        SELECT e.event_id, e.ticket_id, a.agent_sk, CAST(e.event_ts AS TIMESTAMP),
               e.old_status, e.new_status, e.notes
        FROM incoming e
        LEFT JOIN dim_agent a ON a.agent_id = e.agent_id AND a.is_current
        ON CONFLICT DO NOTHING
    """)
    conn.unregister("incoming")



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

def upsert(conn, table, key, cols, select_sql):
    """Type-1 load: update existing rows by key, insert the new ones."""
    conn.execute(f"CREATE OR REPLACE TEMP TABLE src AS SELECT * FROM ({select_sql}) AS q({', '.join(cols)})")
    sets = ", ".join(f"{c} = s.{c}" for c in cols if c != key)
    conn.execute(f"UPDATE {table} t SET {sets} FROM src s WHERE t.{key} = s.{key}")
    conn.execute(f"""
        INSERT INTO {table} ({", ".join(cols)})
        SELECT {", ".join(cols)} FROM src s
        WHERE NOT EXISTS (SELECT 1 FROM {table} t WHERE t.{key} = s.{key})
    """)
    conn.execute("DROP TABLE src")


def load_cities(conn, df):
    conn.register("incoming", df.to_arrow())
    upsert(conn, "stg_cities", "city_id", ["city_id", "city_name", "country", "timezone"],
            "SELECT city_id, city_name, country, timezone FROM incoming")
    conn.unregister("incoming")


def load_reason_categories(conn, df):
    conn.register("incoming", df.to_arrow())
    upsert(conn, "stg_reason_categories", "reason_category_id", ["reason_category_id", "category_name"],
            "SELECT reason_category_id, category_name FROM incoming")
    conn.unregister("incoming")


def load_regions(conn, df):
    conn.register("incoming", df.to_arrow())
    upsert(conn, "dim_region", "region_id",
            ["region_id", "rgion_name", "delivery_base_fee", "city_id", "city_name", "country", "timezone"],
            """SELECT r.region_id, r.region_name AS rgion_name, r.delivery_base_fee, r.city_id,
                      c.city_name, c.country, c.timezone
               FROM incoming r LEFT JOIN stg_cities c ON c.city_id = r.city_id""")
    conn.unregister("incoming")


def load_reasons(conn, df):
    conn.register("incoming", df.to_arrow())
    upsert(conn, "dim_reason", "reason_id",
            ["reason_id", "reason_name", "severity_level", "typical_refund_pct", "reason_category_id", "reason_category_name"],
            """SELECT r.reason_id, r.reason_name, r.severity_level, r.typical_refund_pct, r.reason_category_id,
                      c.category_name AS reason_category_name
               FROM incoming r LEFT JOIN stg_reason_categories c ON c.reason_category_id = r.reason_category_id""")
    conn.unregister("incoming")    


def load_restaurants(conn, df):
    conn.register("incoming", df.to_arrow())
    upsert(conn, "dim_restaurant", "restaurant_id",
            ["restaurant_id", "restaurant_name", "price_tier", "rating_avg", "prep_time_avg_min", "is_active", "region_id", "category_id"],
            """SELECT restaurant_id, restaurant_name, price_tier, rating_avg, prep_time_avg_min,
                      CAST(is_active AS BOOLEAN), region_id, category_id FROM incoming""")
    conn.unregister("incoming")


def load_drivers(conn, df):
    conn.register("incoming", df.to_arrow())
    upsert(conn, "dim_driver", "driver_id",
            ["driver_id", "driver_name", "phone_masked", "national_id_masked", "shift", "vehicle_type", "hire_date",
             "rating_avg", "on_time_rate", "cancel_rate", "completed_deliveries", "is_active", "region_id"],
            """SELECT driver_id, driver_name, driver_phone AS phone_masked, national_id AS national_id_masked, shift,
                      vehicle_type, CAST(hire_date AS DATE), rating_avg, on_time_rate, cancel_rate, completed_deliveries,
                      CAST(is_active AS BOOLEAN), region_id FROM incoming""")
    conn.unregister("incoming")


def load_agents(conn, df):
    conn.register("incoming", df.to_arrow())
    upsert(conn, "dim_agent", "agent_id",
            ["agent_id", "agent_name", "email_masked", "phone_masked", "skill_level", "hire_date",
             "avg_handle_time_min", "resolution_rate", "csat_score", "is_active", "team_id"],
            """SELECT agent_id, agent_name, agent_email AS email_masked, agent_phone AS phone_masked, skill_level,
                      CAST(hire_date AS DATE), avg_handle_time_min, resolution_rate, csat_score,
                      CAST(is_active AS BOOLEAN), team_id FROM incoming""")
    conn.unregister("incoming")


def load_customers(conn, df):
    """SCD Type 2: a change in region or segment closes the current row and opens a new one."""
    conn.register("incoming", df.to_arrow())
    conn.execute("""
        UPDATE dim_customer d SET is_current = FALSE, expiration_date = current_date
        FROM incoming i
        WHERE d.customer_id = i.customer_id AND d.is_current
          AND (d.region_id IS DISTINCT FROM i.region_id OR d.segment_id IS DISTINCT FROM i.segment_id)
    """)
    conn.execute("""
        UPDATE dim_customer d
        SET full_name = i.full_name, email_masked = i.email, phone_masked = i.phone, gender = i.gender
        FROM incoming i
        WHERE d.customer_id = i.customer_id AND d.is_current
    """)
    conn.execute("""
        INSERT INTO dim_customer (customer_id, full_name, email_masked, phone_masked, gender, signup_date,
                                  region_id, segment_id, effective_date, expiration_date, is_current)
        SELECT i.customer_id, i.full_name, i.email, i.phone, i.gender, CAST(i.signup_date AS DATE),
               i.region_id, i.segment_id, current_date, NULL, TRUE
        FROM incoming i
        WHERE NOT EXISTS (SELECT 1 FROM dim_customer d WHERE d.customer_id = i.customer_id AND d.is_current)
    """)
    conn.unregister("incoming")

def load_orders_to_dwh(conn, df: pl.DataFrame):
    conn.register("incoming", df.to_arrow())
    conn.execute("""
        INSERT INTO fact_orders (
            order_id, customer_sk, restaurant_id, driver_sk, region_id,
            order_status, payment_method, order_amount, delivery_fee, discount_amount, total_amount,
            order_created_at, delivered_at, delivery_duration_min, is_delivered, is_canceled, is_refunded
        )
        SELECT
            o.order_id, c.customer_sk, o.restaurant_id, d.driver_sk, o.region_id,
            o.order_status, o.payment_method, o.order_amount, o.delivery_fee, o.discount_amount, o.total_amount,
            CAST(o.order_created_at AS TIMESTAMP), CAST(o.delivered_at AS TIMESTAMP),
            date_diff('minute', CAST(o.order_created_at AS TIMESTAMP), CAST(o.delivered_at AS TIMESTAMP)),
            o.order_status = 'Delivered', o.order_status = 'Cancelled', o.order_status = 'Refunded'
        FROM incoming o
        JOIN dim_customer c ON c.customer_id = o.customer_id AND c.is_current
        JOIN dim_driver d   ON d.driver_id = o.driver_id
        ON CONFLICT DO NOTHING
    """)
    conn.unregister("incoming")

LOADERS = {
    # dimensions
    "cities": load_cities,
    "reason_categories": load_reason_categories,
    "regions": load_regions,
    "segments": simple("dim_segment", "segment_id", ["segment_id", "segment_name", "discount_pct", "priority_support"]),
    "channels": simple("dim_channel", "channel_id", ["channel_id", "channel_name"]),
    "categories": simple("dim_category", "category_id", ["category_id", "category_name"]),
    "teams": simple("dim_team", "team_id", ["team_id", "team_name"]),
    "priorities": simple("dim_priority", "priority_id",
                          ["priority_id", "priority_code", "priority_name", "sla_first_response_min", "sla_resolution_min"]),
    "reasons": load_reasons,
    "restaurants": load_restaurants,
    "customers": load_customers,
    "drivers": load_drivers,
    "agents": load_agents,
    # facts
    "orders": load_orders_to_dwh,
    "tickets": load_tickets_to_dwh,
    "ticket_events": load_ticket_events_to_dwh,
}
