import sqlite3
import os
from src.config import DB_PATH

def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute('''CREATE TABLE IF NOT EXISTS events 
        (id TEXT, symbol TEXT, price_usd REAL, change_24h REAL, timestamp DATETIME)''')
    cursor.execute('''CREATE TABLE IF NOT EXISTS daily_summary 
        (date TEXT, symbol TEXT, avg_price REAL, max_price REAL, min_price REAL, total_records INTEGER)''')
    conn.commit()
    conn.close()