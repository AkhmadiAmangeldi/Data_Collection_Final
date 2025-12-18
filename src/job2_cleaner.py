import sqlite3
import pandas as pd
import json
from confluent_kafka import Consumer
from src.config import DB_PATH, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC

def clean_and_store():
    c = Consumer({
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': 'hourly_cleaner_group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True
    })
    c.subscribe([KAFKA_TOPIC])
    
    messages = []
    # Опрашиваем Kafka
    for _ in range(20):
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            continue
        
        # --- БЕЗОПАСНАЯ ПРОВЕРКА JSON ---
        raw_val = msg.value()
        if raw_val: # Проверяем, что сообщение не None и не пустое
            try:
                decoded_val = raw_val.decode('utf-8').strip()
                if decoded_val: # Проверяем, что после декодирования строка не пуста
                    messages.append(json.loads(decoded_val))
            except json.JSONDecodeError:
                print("Skipping invalid JSON message")
                continue

    if not messages:
        return "No data found in Kafka"

    df = pd.DataFrame(messages)
    
    # CLEANING
    df['price_usd'] = pd.to_numeric(df['priceUsd'], errors='coerce')
    df['change_24h'] = pd.to_numeric(df['changePercent24Hr'], errors='coerce')
    df['timestamp'] = pd.to_datetime('now')
    
    # Final Table Selection
    cleaned_df = df[['id', 'symbol', 'price_usd', 'change_24h', 'timestamp']]
    cleaned_df = cleaned_df.dropna()

    conn = sqlite3.connect(DB_PATH)
    cleaned_df.to_sql('events', conn, if_exists='append', index=False)
    conn.close()
    return f"Stored {len(cleaned_df)} rows"