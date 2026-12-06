from kafka import KafkaProducer
from datetime import datetime
import json
import random
import time

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Productor de sensores iniciado...")

try:
    while True:
        lectura = {
            "sensor_id": f"S-0{random.randint(1, 4)}",
            "temperatura": round(random.uniform(15, 38), 1),
            "timestamp": datetime.now().isoformat()
        }
        producer.send('telemetria-bruta', value=lectura)
        print(f"Enviado: {lectura}")
        time.sleep(1)
except KeyboardInterrupt:
    print("Productor detenido.")
finally:
    producer.flush()
    producer.close()
    