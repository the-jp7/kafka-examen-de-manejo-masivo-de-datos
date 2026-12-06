from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import json

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

consumer = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-iot',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

cliente = MongoClient('mongodb://localhost:27017')
coleccion = cliente['iot']['telemetria_enriquecida']

print("Consumidor IoT iniciado. Esperando mensajes...")

for mensaje in consumer:
    lectura = mensaje.value
    info = sensores_info.get(lectura["sensor_id"], {})

    documento = {
        "sensor_id": lectura["sensor_id"],
        "temperatura": lectura["temperatura"],
        "ubicacion": info.get("ubicacion"),
        "responsable": info.get("responsable"),
        "timestamp": datetime.now().isoformat()
    }

    coleccion.insert_one(documento)
    print(f"Guardado: {documento['sensor_id']} | {documento['temperatura']}°C | {documento['ubicacion']}")