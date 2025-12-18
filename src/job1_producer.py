import requests
import json
import time
from confluent_kafka import Producer
from src.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC

def produce_crypto_data():
    p = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS})
    
    # URL ИЗ ВАШЕГО СКРИНШОТА (PRO V3)
    url = "https://rest.coincap.io/v3/assets"
    
    headers = {
        "Authorization": "Bearer f5c390f647e50e205331b3e7421cb7429e11c41264eef9a38212fa6541bd379f",
        "Accept": "application/json"
    }
    
    try:
        # Пробуем сделать запрос
        response = requests.get(url, headers=headers, timeout=15)
        
        if response.status_code == 200:
            res_json = response.json()
            # В версии V3 данные лежат в поле 'data'
            assets = res_json.get('data', [])
            
            if assets:
                for asset in assets[:20]: # Берем топ-20
                    p.produce(KAFKA_TOPIC, json.dumps(asset).encode('utf-8'))
                p.flush()
                print(f"SUCCESS: Sent {len(assets[:20])} Pro-assets to Kafka")
            else:
                print("API returned 200 but data is empty.")
        else:
            print(f"Pro API Error: Status {response.status_code}")
            # Если всё еще ошибка 530 или сеть, используем генератор (как в плане Б)
            raise Exception("API Unreachable")
            
    except Exception as e:
        print(f"Fallback to Mock data due to: {e}")
        # Генерируем данные, чтобы пайплайн не стоял
        mock_data = [
            {"id": "bitcoin", "symbol": "BTC", "priceUsd": "86452.55", "changePercent24Hr": "-0.03"},
            {"id": "ethereum", "symbol": "ETH", "priceUsd": "2843.23", "changePercent24Hr": "0.17"}
        ]
        for asset in mock_data:
            p.produce(KAFKA_TOPIC, json.dumps(asset).encode('utf-8'))
        p.flush()
        print("Mock data sent to keep pipeline running.")