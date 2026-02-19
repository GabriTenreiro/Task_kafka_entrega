import json, time, random
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def get_humidity():
    hour = datetime.now().hour
    # Tendencia Oculta: Humedad alta en horas nocturnas
    if hour >= 18 or hour < 6:
        base_humidity = 75.0  # Noche húmeda
    else:
        base_humidity = 40.0  # Día seco
    return round(base_humidity + random.uniform(-5, 5), 2)

print("💧 Productor 3: Sensor de Humedad Iniciado...")
try:
    while True:
        data = {
            "sensor_id": "HUM_01",
            "humidity": get_humidity(),
            "timestamp": datetime.now().isoformat(),
            "location": "Garden_Section"
        }
        producer.send('humidity-sensors', value=data)
        print(f"Sent: {data}")
        time.sleep(3)
except KeyboardInterrupt:
    producer.close()