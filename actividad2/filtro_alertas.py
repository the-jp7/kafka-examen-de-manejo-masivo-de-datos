from kafka import KafkaConsumer, KafkaProducer
import json

UMBRAL = 30

consumer = KafkaConsumer(
    'telemetria-bruta',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-filtro',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print(f"Filtro iniciado. Umbral: {UMBRAL}°C")

for mensaje in consumer:
    lectura = mensaje.value
    if lectura["temperatura"] > UMBRAL:
        producer.send('alertas-criticas', value=lectura)
        print(f"ALERTA re-publicada: {lectura['sensor_id']} | {lectura['temperatura']}°C")
    else:
        print(f"Descartada: {lectura['sensor_id']} | {lectura['temperatura']}°C")
        