import requests
import json
import time

CONNECT_URL = "http://localhost:8083"

# Definición de los dos conectores
CONNECTORS = {
    "sink-minio-temperature-json": {
        "connector.class": "io.confluent.connect.s3.S3SinkConnector",
        "tasks.max": "1",
        "topics": "temperature-sensors",
        "s3.bucket.name": "temperature-data",
        "s3.region": "us-east-1",
        "store.url": "http://minio:9000", # Propiedad que te funciona
        "storage.class": "io.confluent.connect.s3.storage.S3Storage",
        "format.class": "io.confluent.connect.s3.format.json.JsonFormat",
        "flush.size": "1", # Bajamos a 1 para ver datos ya
        "partitioner.class": "io.confluent.connect.storage.partitioner.TimeBasedPartitioner",
        "path.format": "'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH",
        "partition.duration.ms": "3600000",
        "timestamp.extractor": "Wallclock",
        "locale": "es-ES",
        "timezone": "UTC",
        "schema.compatibility": "NONE",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false"
    },
    "sink-minio-humidity-csv": {
        "connector.class": "io.confluent.connect.s3.S3SinkConnector",
        "tasks.max": "1",
        "topics": "humidity-sensors",
        "s3.bucket.name": "humidity-data",
        "s3.region": "us-east-1",
        "store.url": "http://minio:9000", # Usamos la misma propiedad que en temperatura
        "storage.class": "io.confluent.connect.s3.storage.S3Storage",
        
        # Eliminamos las credenciales explícitas porque el de temperatura 
        # funciona sin ellas (Kafka Connect ya las conoce)
        
        "format.class": "io.confluent.connect.s3.format.json.JsonFormat",
        "flush.size": "1", # Para ver el archivo inmediatamente
        "partitioner.class": "io.confluent.connect.storage.partitioner.DefaultPartitioner",
        "schema.compatibility": "NONE",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false"
    }
}

def setup_connectors():
    print("=" * 60)
    print("🚀 Iniciando Configuración de Connectors para Sensores")
    print("=" * 60)

    for name, config in CONNECTORS.items():
        # 1. Eliminar si ya existe
        requests.delete(f"{CONNECT_URL}/connectors/{name}")
        
        # 2. Crear connector
        print(f"📦 Desplegando: {name}...")
        payload = {"name": name, "config": config}
        headers = {"Content-Type": "application/json"}
        
        resp = requests.post(f"{CONNECT_URL}/connectors", headers=headers, data=json.dumps(payload))
        
        if resp.status_code in [201, 200]:
            print(f"✅ {name} creado con éxito.")
        else:
            print(f"❌ Error en {name}: {resp.text}")

    # Verificación final
    time.sleep(2)
    print("\n🔍 Estado actual de los conectores:")
    status = requests.get(f"{CONNECT_URL}/connectors").json()
    print(f"Activos: {status}")

if __name__ == "__main__":
    setup_connectors()