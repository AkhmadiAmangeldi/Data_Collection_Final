import sqlite3

def init_db():
    conn = sqlite3.connect('data/app.db')
    cursor = conn.cursor()
    # Table for Cleaned Data (Job 2)
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS events (
            id TEXT,
            symbol TEXT,
            price_usd REAL,
            change_24h REAL,
            timestamp DATETIME,
            processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    # Table for Analytics (Job 3)
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS daily_summary (
            date TEXT,
            symbol TEXT,
            avg_price REAL,
            max_price REAL,
            min_price REAL,
            total_records INTEGER,
            PRIMARY KEY (date, symbol)
        )
    ''')
    conn.commit()
    conn.close()