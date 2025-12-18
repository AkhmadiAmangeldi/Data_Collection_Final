import sqlite3
import pandas as pd
from src.config import DB_PATH

def generate_daily_summary():
    conn = sqlite3.connect(DB_PATH)
    # Get data from the last 24 hours
    query = "SELECT * FROM events WHERE timestamp >= datetime('now', '-1 day')"
    df = pd.read_sql_query(query, conn)
    
    if df.empty:
        conn.close()
        return "No data to analyze"

    summary = df.groupby('symbol').agg({
        'price_usd': ['mean', 'max', 'min', 'count']
    }).reset_index()
    
    summary.columns = ['symbol', 'avg_price', 'max_price', 'min_price', 'total_records']
    summary['date'] = pd.to_datetime('now').strftime('%Y-%m-%d')

    summary.to_sql('daily_summary', conn, if_exists='replace', index=False)
    conn.close()