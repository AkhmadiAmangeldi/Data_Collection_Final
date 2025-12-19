import requests
import json
import time
from confluent_kafka import Producer
from src.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC

def produce_crypto_data():
    p = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS})
    
    url = "https://rest.coincap.io/v3/assets"
    
    headers = {
        "Authorization": "Bearer f5c390f647e50e205331b3e7421cb7429e11c41264eef9a38212fa6541bd379f",
        "Accept": "application/json"
    }
    
    try:
        response = requests.get(url, headers=headers, timeout=15)
        
        if response.status_code == 200:
            res_json = response.json()
            assets = res_json.get('data', [])
            
            if assets:
                for asset in assets[:20]:
                    p.produce(KAFKA_TOPIC, json.dumps(asset).encode('utf-8'))
                p.flush()
                print(f"SUCCESS: Sent {len(assets[:20])} Pro-assets to Kafka")
            else:
                print("API returned 200 but data is empty.")
        else:
            print(f"Pro API Error: Status {response.status_code}")
            raise Exception("API Unreachable")
            
    except Exception as e:
        print(f"CRITICAL ERROR: Connection to CoinCap failed: {e}")
        raise e