import json, time, random
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def get_warming_temp():
    now = datetime.now()
    # Tendencia: +0.5°C por cada hora del día
    hour = now.hour + now.minute / 60.0
    temp = 20.0 + (hour * 0.5) + random.uniform(-0.2, 0.2)
    return round(temp, 2)

print("🌡️ Productor 1: Sensor de Calentamiento Iniciado...")
try:
    while True:
        data = {
            "sensor_id": "SENSOR_01",
            "temperature": get_warming_temp(),
            "timestamp": datetime.now().isoformat(),
            "location": "Warehouse_A"
        }
        producer.send('temperature-sensors', value=data)
        print(f"Sent: {data}")
        time.sleep(2)
except KeyboardInterrupt:
    producer.close()