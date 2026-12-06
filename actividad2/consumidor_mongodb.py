from kafka import KafkaConsumer
from pymongo import MongoClient
import json

consumer = KafkaConsumer(
    'alertas-criticas',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-mongodb',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

cliente = MongoClient('mongodb://localhost:27017')
coleccion = cliente['alertas']['alertas_temperatura']

print("Consumidor MongoDB iniciado. Esperando alertas...")

for mensaje in consumer:
    alerta = mensaje.value
    coleccion.insert_one(alerta)
    print(f"Guardada: {alerta['sensor_id']} | {alerta['temperatura']}°C")
