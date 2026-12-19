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
            region_id            INTEGER PRIMARY KEY,          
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
            segment_id           INTEGER PRIMARY KEY,          
            segment_name         VARCHAR,
            discount_pct         INTEGER,
            priority_support     BOOLEAN
        );
    """)
    
    # Customer
    conn.execute(""" CREATE SEQUENCE customer_sk_seq START 1; """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_customer (
            customer_sk     INTEGER PRIMARY KEY DEFAULT nextval('customer_sk_seq'),
            customer_id     INTEGER NOT NULL,          
            full_name       VARCHAR,
            email_masked    VARCHAR,
            phone_masked    VARCHAR,
            gender          VARCHAR,
            signup_date     DATE,
            
            -- Foreign Keys
            region_id       INTEGER REFERENCES dim_region(region_id),
            segment_id      INTEGER REFERENCES dim_segment(segment_id),
            
            -- SCD Type 2 columns
            effective_date  DATE,
            expiration_date DATE,
            is_current      BOOLEAN DEFAULT TRUE
        );
    """)

    conn.execute("""
    CREATE TABLE IF NOT EXISTS stg_cities (
        city_id INTEGER PRIMARY KEY, city_name VARCHAR, country VARCHAR, timezone VARCHAR)
""")
    conn.execute("""
    CREATE TABLE IF NOT EXISTS stg_reason_categories (
        reason_category_id INTEGER PRIMARY KEY, category_name VARCHAR)
""")
    # Channel
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_channel (
            channel_id           INTEGER PRIMARY KEY,          
            channel_name         VARCHAR
        );
    """)

    # Category
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_category (
            category_id          INTEGER PRIMARY KEY,          
            category_name        VARCHAR
        );
    """)

    # Restaurnat
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_restaurant (
            restaurant_id        INTEGER PRIMARY KEY,          
            restaurant_name      VARCHAR,
            price_tier           VARCHAR,
            rating_avg           DECIMAL(10,2),

            prep_time_avg_min    INTEGER,
            is_active            BOOLEAN,

            -- Foreign Keys
            region_id            INTEGER REFERENCES dim_region(region_id),
            category_id          INTEGER REFERENCES dim_category(category_id)
        );
    """)

    # Team
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_team (
            team_id          INTEGER PRIMARY KEY,          
            team_name        VARCHAR
        );
    """)

    # Priority
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_priority (
            priority_id             INTEGER PRIMARY KEY,          
            priority_code           VARCHAR,
            priority_name           VARCHAR,
            sla_first_response_min  INTEGER,
            sla_resolution_min      INTEGER
        );
    """)

    # Reason
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_reason (
            reason_id             INTEGER PRIMARY KEY,          
            reason_name           VARCHAR,
            severity_level        INTEGER,
            typical_refund_pct    DECIMAL(10, 2),
            reason_category_id    INTEGER,
            reason_category_name  VARCHAR
        );
    """)

    # Agent
    conn.execute(""" CREATE SEQUENCE agent_sk_seq START 1; """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_agent (
            agent_sk             INTEGER PRIMARY KEY DEFAULT nextval('agent_sk_seq'),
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
            team_id              INTEGER REFERENCES dim_team(team_id),

            -- SCD Type 2 columns
            effective_date  DATE,
            expiration_date DATE,
            is_current      BOOLEAN DEFAULT TRUE
        );
    """)

    # Driver
    conn.execute(""" CREATE SEQUENCE driver_sk_seq START 1; """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_driver (
            driver_sk             INTEGER PRIMARY KEY DEFAULT nextval('driver_sk_seq'),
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
            region_id             INTEGER REFERENCES dim_region(region_id),

            -- SCD Type 2 columns
            effective_date  DATE,
            expiration_date DATE,
            is_current      BOOLEAN DEFAULT TRUE
        );
    """)


    # ------------------ Facts ------------------
    # Orders
    conn.execute("""
        CREATE TABLE IF NOT EXISTS fact_orders (
            order_id                VARCHAR PRIMARY KEY,  

            -- Foreign Keys
            customer_sk             INTEGER REFERENCES dim_customer(customer_sk),
            restaurant_id           INTEGER REFERENCES dim_restaurant(restaurant_id),
            driver_sk               INTEGER REFERENCES dim_driver(driver_sk),
            region_id               INTEGER REFERENCES dim_region(region_id),
            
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
            restaurant_id                    INTEGER REFERENCES dim_restaurant(restaurant_id),
            reason_id                        INTEGER REFERENCES dim_reason(reason_id),
            priority_id                      INTEGER REFERENCES dim_priority(priority_id),
            channel_id                       INTEGER REFERENCES dim_channel(channel_id),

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
            event_id      VARCHAR PRIMARY KEY,  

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


# ------------------------------- Testing Functions -------------------------------
def delete_tables():
    conn = get_connection()

    tables = ["fact_ticket_events", "fact_tickets", "fact_orders", "dim_driver", "dim_agent", 
              "dim_reason", "dim_priority", "dim_team", "dim_restaurant", "dim_category", "dim_channel", 
              "dim_customer", "dim_segment", "dim_region", "dim_date"]
    for t in tables:
        conn.execute(f"""DROP TABLE IF EXISTS {t}""")


    sequences = ["customer_sk_seq", "agent_sk_seq", "driver_sk_seq"]
    for s in sequences:
        conn.execute(f"DROP SEQUENCE IF EXISTS {s}")

    conn.close()

def insert_sample_data():
    conn = get_connection()

    # -------------------------------------------------
    # Dimensions
    # -------------------------------------------------
    # dim_date
    conn.execute("""
        INSERT INTO dim_date VALUES
        (20240101, '2024-01-01', 1, 'Monday',    1, 'January', 1, 2024, FALSE),
        (20240102, '2024-01-02', 2, 'Tuesday',   1, 'January', 1, 2024, FALSE),
        (20240106, '2024-01-06', 6, 'Saturday',  1, 'January', 1, 2024, TRUE),
        (20240107, '2024-01-07', 7, 'Sunday',    1, 'January', 1, 2024, TRUE),
        (20240214, '2024-02-14', 3, 'Wednesday', 2, 'February',1, 2024, FALSE);
    """)

    # dim_region
    conn.execute("""
        INSERT INTO dim_region VALUES
        (1, 'Cairo',    15.00, 101, 'Cairo',     'Egypt', 'Africa/Cairo'),
        (2, 'Giza',     20.00, 102, 'Giza',      'Egypt', 'Africa/Cairo'),
        (3, 'Alexandria',25.00, 103, 'Alexandria','Egypt', 'Africa/Cairo');
    """)

    # dim_segment
    conn.execute("""
        INSERT INTO dim_segment VALUES
        (1, 'Bronze',   0,  FALSE),
        (2, 'Silver',   5,  FALSE),
        (3, 'Gold',     10, TRUE),
        (4, 'Platinum', 15, TRUE);
    """)

    # dim_customer (SCD2 – two versions of customer 1001)
    conn.execute("""
        INSERT INTO dim_customer
            (customer_id, full_name, email_masked, phone_masked, gender, signup_date,
             region_id, segment_id, effective_date, expiration_date, is_current)
        VALUES
            (1001, 'Alice Hassan', 'a***@mail.com', '010****0001', 'F', '2023-05-10',
             1, 2, '2023-05-10', '2023-12-31', FALSE),
            (1001, 'Alice Hassan', 'a***@mail.com', '010****0001', 'F', '2023-05-10',
             1, 3, '2024-01-01', NULL,          TRUE),
            (1002, 'Omar Farouk',  'o***@mail.com', '010****0002', 'M', '2022-11-02',
             2, 1, '2022-11-02', NULL,          TRUE),
            (1003, 'Sara Adel',    's***@mail.com', '010****0003', 'F', '2024-01-15',
             3, 4, '2024-01-15', NULL,          TRUE);
    """)

    # dim_channel
    conn.execute("""
        INSERT INTO dim_channel VALUES
        (1, 'Mobile App'),
        (2, 'Website'),
        (3, 'Call Center'),
        (4, 'Email');
    """)

    # dim_category
    conn.execute("""
        INSERT INTO dim_category VALUES
        (1, 'Fast Food'),
        (2, 'Egyptian'),
        (3, 'Italian'),
        (4, 'Desserts');
    """)

    # dim_restaurant
    conn.execute("""
        INSERT INTO dim_restaurant VALUES
        (1, 'Burger House',  'Budget',  4.20, 20, TRUE,  1, 1),
        (2, 'Abou Tarek',    'Mid',     4.70, 30, TRUE,  1, 2),
        (3, 'Pizza Roma',    'Mid',     4.10, 25, TRUE,  2, 3),
        (4, 'Sweet Corner',  'Budget',  4.50, 15, FALSE, 3, 4);
    """)

    # dim_team
    conn.execute("""
        INSERT INTO dim_team VALUES
        (1, 'Tier 1 Support'),
        (2, 'Escalations'),
        (3, 'Refunds Team');
    """)

    # dim_priority
    conn.execute("""
        INSERT INTO dim_priority VALUES
        (1, 'P1', 'Low',      60,  480),
        (2, 'P2', 'Medium',   30,  240),
        (3, 'P3', 'High',     15,  120),
        (4, 'P4', 'Critical', 5,   60);
    """)

    # dim_reason
    conn.execute("""
        INSERT INTO dim_reason VALUES
        (1, 'Late Delivery',       2, 20.00, 1, 'Delivery'),
        (2, 'Wrong Item',          3, 50.00, 2, 'Order Accuracy'),
        (3, 'Missing Item',        3, 40.00, 2, 'Order Accuracy'),
        (4, 'Cold Food',           1, 15.00, 3, 'Food Quality'),
        (5, 'Payment Issue',       4, 100.00,4, 'Billing');
    """)

    # dim_agent
    conn.execute("""
        INSERT INTO dim_agent (
            agent_id, agent_name, email_masked, phone_masked,
            skill_level, hire_date, avg_handle_time_min,
            resolution_rate, csat_score, is_active, team_id,
            effective_date, expiration_date, is_current
        ) VALUES
            (101, 'Alice Hassan',  'a***@x.com', '010***001', 'senior', DATE '2022-03-01',
            12, 0.95, 4.70, TRUE, 1, DATE '2022-03-01', NULL, TRUE),
            (102, 'Bob Adel',      'b***@x.com', '010***002', 'junior', DATE '2024-01-15',
            18, 0.80, 3.90, TRUE, 1, DATE '2024-01-15', NULL, TRUE),
            (103, 'Carla Nabil',   'c***@x.com', '010***003', 'mid',    DATE '2023-06-10',
            15, 0.88, 4.30, TRUE, 2, DATE '2023-06-10', NULL, TRUE);
    """)

    # dim_driver
    conn.execute("""
        INSERT INTO dim_driver (
            driver_id, driver_name, phone_masked, national_id_masked,
            shift, vehicle_type, hire_date, rating_avg, on_time_rate,
            cancel_rate, completed_deliveries, is_active, region_id,
            effective_date, expiration_date, is_current
        ) VALUES
            (201, 'Omar Samir',   '011***101', 'NID***A1', 'morning', 'motorbike', DATE '2021-09-01',
            4.80, 0.92, 0.03, 1520, TRUE, 1, DATE '2021-09-01', NULL, TRUE),
            (202, 'Mona Fathy',   '011***102', 'NID***A2', 'evening', 'car',       DATE '2022-02-20',
            4.65, 0.89, 0.05,  870, TRUE, 2, DATE '2022-02-20', NULL, TRUE),
            (203, 'Khaled Rashad','011***103', 'NID***A3', 'night',   'motorbike', DATE '2023-11-05',
            4.30, 0.81, 0.09,  310, TRUE, 1, DATE '2023-11-05', NULL, TRUE);
    """)

    # -------------------------------------------------
    # Facts
    # -------------------------------------------------
    # fact_orders
    conn.execute("""
        INSERT INTO fact_orders VALUES
        ('ORD-1001', 2, 1, 1, 1, 'Delivered', 'Card',   150.00, 15.00, 10.00, 155.00,
         '2024-01-01 12:10:00', '2024-01-01 12:50:00', 40, TRUE, FALSE, FALSE),
        ('ORD-1002', 3, 2, 2, 2, 'Delivered', 'Cash',   220.00, 20.00, 0.00,  240.00,
         '2024-01-02 19:00:00', '2024-01-02 19:55:00', 55, TRUE, FALSE, FALSE),
        ('ORD-1003', 4, 3, 3, 3, 'Canceled',  'Wallet', 90.00,  25.00, 0.00,  115.00,
         '2024-01-06 13:30:00', NULL,                  NULL, FALSE, TRUE, FALSE),
        ('ORD-1004', 2, 4, 1, 1, 'Refunded',  'Card',   80.00,  15.00, 0.00,  95.00,
         '2024-01-07 21:15:00', '2024-01-07 21:55:00', 40, TRUE, FALSE, TRUE);
    """)

    # fact_tickets
    conn.execute("""
        INSERT INTO fact_tickets VALUES
        ('TCK-5001', 'ORD-1001', 2, 1, 1, 1, 1, 2, 1, 'Resolved', 0.00,
         '2024-01-01 13:00:00', '2024-01-01 13:10:00', '2024-01-01 14:00:00',
         '2024-01-01 13:30:00', '2024-01-01 17:00:00',
         10, 60, FALSE, FALSE, FALSE, TRUE),
        ('TCK-5002', 'ORD-1004', 2, 2, 1, 4, 2, 3, 2, 'Resolved', 40.00,
         '2024-01-07 22:00:00', '2024-01-07 22:20:00', '2024-01-07 23:30:00',
         '2024-01-07 22:15:00', '2024-01-07 23:00:00',
         20, 90, TRUE,  FALSE, FALSE, TRUE),
        ('TCK-5003', 'ORD-1002', 3, 3, 2, 2, 5, 4, 3, 'Open',     0.00,
         '2024-02-14 10:00:00', '2024-02-14 10:05:00', NULL,
         '2024-02-14 10:05:00', '2024-02-14 11:00:00',
         5, NULL, FALSE, FALSE, FALSE, FALSE);
    """)

    # fact_ticket_events
    conn.execute("""
        INSERT INTO fact_ticket_events VALUES
        (1, 'TCK-5001', 1, '2024-01-01 13:00:00', NULL,       'Open',     'Ticket created by customer'),
        (2, 'TCK-5001', 1, '2024-01-01 13:10:00', 'Open',     'In Progress','Agent picked up'),
        (3, 'TCK-5001', 1, '2024-01-01 14:00:00', 'In Progress','Resolved','Refund approved, order re-sent'),
        (4, 'TCK-5002', 2, '2024-01-07 22:00:00', NULL,       'Open',     'Ticket created'),
        (5, 'TCK-5002', 2, '2024-01-07 22:20:00', 'Open',     'In Progress','Investigating cold food'),
        (6, 'TCK-5002', 2, '2024-01-07 23:30:00', 'In Progress','Resolved','Partial refund issued'),
        (7, 'TCK-5003', 3, '2024-02-14 10:00:00', NULL,       'Open',     'Payment issue reported'),
        (8, 'TCK-5003', 3, '2024-02-14 10:05:00', 'Open',     'In Progress','Escalated to billing');
    """)


    conn.close()
# ---------------------------------------------------------------------------------

# delete_tables()
# create_schema()
# insert_sample_data()