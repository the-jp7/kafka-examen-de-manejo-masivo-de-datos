# Actividad Kafka: Manejo masivo de datos

Pipelines de streaming con Apache Kafka (modo KRaft), MongoDB y Spark Structured Streaming, levantados con Docker.

## Estructura

```
.
├── docker-compose.yml
├── README.md
├── actividad1/
│   ├── productor_iot.py
│   └── consumidor_iot.py
├── actividad2/
│   ├── productor_sensor.py
│   ├── filtro_alertas.py
│   └── consumidor_mongodb.py
└── actividad3/
    ├── spark_conteo.py
    └── spark_ventana.py
```

## Requisitos

- Docker Desktop
- Python 3.12
- Java 17 (para Spark)
- Librerías: `pip install kafka-python pymongo pyspark==3.5.0`
- En Windows, Spark necesita `winutils.exe` y `hadoop.dll` en `C:\hadoop\bin`

## Puesta en marcha

```powershell
docker compose up -d
```

Esto levanta Kafka (`localhost:9092`) y MongoDB (`localhost:27017`).

Topics necesarios:

```powershell
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-iot
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-bruta
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic alertas-criticas
```

---

## Actividad 1: Enriquecimiento de datos en vuelo

| Script | Qué hace |
|---|---|
| `productor_iot.py` | Envía cada 2 segundos al topic `telemetria-iot` una lectura con `sensor_id` (S-01 a S-04) y `temperatura` (15 a 38 °C). |
| `consumidor_iot.py` | Lee del topic, añade `ubicacion`, `responsable` y `timestamp` a partir de un diccionario de sensores y guarda el documento en MongoDB (`iot.telemetria_enriquecida`). |

Ejecución (dos terminales):

```powershell
python consumidor_iot.py
python productor_iot.py
```

## Actividad 2: Pipeline de dos topics

```
productor_sensor.py -> telemetria-bruta -> filtro_alertas.py -> alertas-criticas -> consumidor_mongodb.py -> MongoDB
```

| Script | Qué hace |
|---|---|
| `productor_sensor.py` | Envía cada segundo a `telemetria-bruta` un JSON con `sensor_id`, `temperatura` (15 a 38 °C) y `timestamp`. |
| `filtro_alertas.py` | Consume `telemetria-bruta`. Si la temperatura es mayor a 30 °C la re-publica en `alertas-criticas`; si no, la descarta. |
| `consumidor_mongodb.py` | Lee solo de `alertas-criticas` e inserta cada mensaje en MongoDB (`alertas.alertas_temperatura`). |

Ejecución (tres terminales, en este orden):

```powershell
python consumidor_mongodb.py
python filtro_alertas.py
python productor_sensor.py
```

## Actividad 3: Análisis con Spark Structured Streaming

Requiere el pipeline de la Actividad 2 en marcha (`filtro_alertas.py` y `productor_sensor.py`), porque Spark lee del topic `alertas-criticas`.

| Script | Qué hace |
|---|---|
| `spark_conteo.py` | Cuenta en tiempo real las alertas por sensor y muestra la tabla en consola cada 5 segundos (modo `complete`). |
| `spark_ventana.py` | Calcula la temperatura media por sensor con una ventana deslizante de 30 s que avanza cada 10 s, usando el `timestamp` del mensaje como tiempo del evento y un watermark de 30 s (modo `update`). |

Ejecución (una a la vez, con el entorno virtual activo):

```powershell
python spark_conteo.py
python spark_ventana.py
```

