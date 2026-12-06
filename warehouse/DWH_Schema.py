import sys
from pathlib import Path

root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(root))
from ingestion.file_tracker import get_connection


def create_schema():
    conn = get_connection()

    # ------------------ Dimensions ------------------
    # Date
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_date (
            date_key        INTEGER PRIMARY KEY,
            full_date       DATE NOT NULL,
            day_of_week     INTEGER,
            day_name        VARCHAR,
            month_number    INTEGER,
            month_name      VARCHAR,
            quarter         INTEGER,
            year            INTEGER,
            is_weekend      BOOLEAN
        )
    """)

    # Region
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_region (
            region_sk            INTEGER PRIMARY KEY,
            region_id            INTEGER NOT NULL,          
            rgion_name           VARCHAR,
            delivery_base_fee    DECIMAL(10,2),
            city_id              INTEGER,
            city_name            VARCHAR,
            country              VARCHAR,
            timezone             VARCHAR
        );
    """)

    # Segment
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_segment (
            segment_sk           INTEGER PRIMARY KEY,
            segment_id           INTEGER NOT NULL,          
            segment_name         VARCHAR,
            discount_pct         INTEGER,
            priority_support     BOOLEAN
        );
    """)
    
    # Customer
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_customer (
            customer_sk     INTEGER PRIMARY KEY,
            customer_id     INTEGER NOT NULL,          
            full_name       VARCHAR,
            email_masked    VARCHAR,
            phone_masked    VARCHAR,
            gender          VARCHAR,
            signup_date     DATE,
            
            -- Foreign Keys
            region_sk       INTEGER REFERENCES dim_region(region_sk),
            segment_sk      INTEGER REFERENCES dim_segment(segment_sk),
            
            -- SCD Type 2 columns
            effective_date  DATE,
            expiration_date DATE,
            is_current      BOOLEAN DEFAULT TRUE
        );
    """)

    # Channel
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_channel (
            channel_sk           INTEGER PRIMARY KEY,
            channel_id           INTEGER NOT NULL,          
            channel_name         VARCHAR
        );
    """)

    # Category
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_category (
            category_sk          INTEGER PRIMARY KEY,
            category_id          INTEGER NOT NULL,          
            category_name        VARCHAR
        );
    """)

    # Restaurnat
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_restaurant (
            restaurant_sk        INTEGER PRIMARY KEY,
            restaurant_id        INTEGER NOT NULL,          
            restaurant_name      VARCHAR,
            price_tier           VARCHAR,
            rating_avg           DECIMAL(10,2),

            prep_time_avg_min    INTEGER,
            is_active            BOOLEAN,

            -- Foreign Keys
            region_sk            INTEGER REFERENCES dim_region(region_sk),
            category_sk          INTEGER REFERENCES dim_category(category_sk)
        );
    """)

    # Team
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_team (
            team_sk          INTEGER PRIMARY KEY,
            team_id          INTEGER NOT NULL,          
            team_name        VARCHAR
        );
    """)

    # Priority
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_priority (
            priority_sk             INTEGER PRIMARY KEY,
            priority_id             INTEGER NOT NULL,          
            priority_code           VARCHAR,
            priority_name           VARCHAR,
            sla_first_response_min  INTEGER,
            sla_resolution_min      INTEGER
        );
    """)

    # Reason
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_reason (
            reason_sk             INTEGER PRIMARY KEY,
            reason_id             INTEGER NOT NULL,          
            reason_name           VARCHAR,
            severity_level        INTEGER,
            typical_refund_pct    DECIMAL(10, 2),
            reason_category_id    INTEGER,
            reason_category_name  VARCHAR
        );
    """)

    # Agent
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_agent (
            agent_sk             INTEGER PRIMARY KEY,
            agent_id             INTEGER NOT NULL,          
            agent_name           VARCHAR,
            email_masked         VARCHAR,
            phone_masked         VARCHAR,
            skill_level          VARCHAR,
            hire_date            DATE,
            avg_handle_time_min  INTEGER,
            resolution_rate      DECIMAL(10, 2),
            csat_score           DECIMAL(10, 2),
            is_active            BOOLEAN,
            team_sk              INTEGER REFERENCES dim_team(team_sk)
        );
    """)

    # Driver
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_driver (
            driver_sk             INTEGER PRIMARY KEY,
            driver_id             INTEGER NOT NULL,          
            driver_name           VARCHAR,
            phone_masked          VARCHAR,
            national_id_masked    VARCHAR,
            shift                 VARCHAR,
            vehicle_type          VARCHAR,
            hire_date             DATE,
            rating_avg            DECIMAL(10, 2),
            on_time_rate          DECIMAL(10, 2),
            cancel_rate           DECIMAL(10, 2),
            completed_deliveries  INTEGER,
            is_active             BOOLEAN,
            region_sk             INTEGER REFERENCES dim_region(region_sk)
        );
    """)


    # ------------------ Facts ------------------
    # Orders
    conn.execute("""
        CREATE TABLE IF NOT EXISTS fact_orders (
            order_id                VARCHAR PRIMARY KEY,  

            -- Foreign Keys
            customer_sk             INTEGER REFERENCES dim_customer(customer_sk),
            restaurant_sk           INTEGER REFERENCES dim_restaurant(restaurant_sk),
            driver_sk               INTEGER REFERENCES dim_driver(driver_sk),
            region_sk               INTEGER REFERENCES dim_region(region_sk),
            
            order_status            VARCHAR,
            payment_method          VARCHAR,
            order_amount            DECIMAL(10, 2),
            delivery_fee            DECIMAL(10, 2),
            discount_amount         DECIMAL(10, 2),
            total_amount            DECIMAL(10, 2),
            order_created_at        TIMESTAMP,
            delivered_at            TIMESTAMP,
            delivery_duration_min   INTEGER,
            is_delivered            BOOLEAN,
            is_canceled             BOOLEAN,
            is_refunded             BOOLEAN
        );
    """)

    # Tickets
    conn.execute("""
        CREATE TABLE IF NOT EXISTS fact_tickets (
            ticket_id                        VARCHAR PRIMARY KEY,  

            -- Foreign Keys
            order_id                         VARCHAR REFERENCES fact_orders(order_id),
            customer_sk                      INTEGER REFERENCES dim_customer(customer_sk),            
            agent_sk                         INTEGER REFERENCES dim_agent(agent_sk),            
            driver_sk                        INTEGER REFERENCES dim_driver(driver_sk),
            restaurant_sk                    INTEGER REFERENCES dim_restaurant(restaurant_sk),
            reason_sk                        INTEGER REFERENCES dim_reason(reason_sk),
            priority_sk                      INTEGER REFERENCES dim_priority(priority_sk),
            channel_sk                       INTEGER REFERENCES dim_channel(channel_sk),

            status                           VARCHAR,            
            refund_amount                    DECIMAL(10, 2),
            created_at                       TIMESTAMP,
            first_response_at                TIMESTAMP,
            resolved_at                      TIMESTAMP,
            sla_first_due_at                 TIMESTAMP,
            sla_resolve_due_at               TIMESTAMP,
            first_response_min               INTEGER,
            resolution_min                   INTEGER,
            sla_first_response_breached      BOOLEAN,
            sla_resolution_breached          BOOLEAN,
            is_reopened                      BOOLEAN,
            is_resolved                      BOOLEAN
        );
    """)

    # Ticket Events
    conn.execute("""
        CREATE TABLE IF NOT EXISTS fact_ticket_events (
            event_id      INTEGER PRIMARY KEY,  

            -- Foreign Keys
            ticket_id     VARCHAR REFERENCES fact_tickets(ticket_id),
            agent_sk      INTEGER REFERENCES dim_agent(agent_sk),            
            
            event_ts      TIMESTAMP,
            old_status    VARCHAR,            
            new_status    VARCHAR,            
            notes         VARCHAR            
        );
    """)

    conn.close()



# create_schema()