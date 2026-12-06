from kafka import KafkaProducer
import json
import random
import time

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC = 'telemetria-iot'
print("Productor IoT iniciado. Enviando lecturas...")

try:
    while True:
        lectura = {
            "sensor_id": f"S-0{random.randint(1, 4)}",
            "temperatura": round(random.uniform(15, 38), 1)
        }
        producer.send(TOPIC, value=lectura)
        print(f"Enviado: {lectura}")
        time.sleep(2)
except KeyboardInterrupt:
    print("Productor detenido.")
finally:
    producer.flush()
    producer.close()