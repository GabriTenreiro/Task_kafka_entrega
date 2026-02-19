import json, time, math, random
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def get_cycle_temp():
    now = datetime.now()
    hour = now.hour + now.minute / 60.0
    # Simula un pico a las 15:00 y un mínimo a las 03:00
    temp = 22.0 + 5.0 * math.sin(2 * math.pi * (hour - 9) / 24) + random.uniform(-0.1, 0.1)
    return round(temp, 2)

print("🌡️ Productor 2: Sensor Ciclo 24h Iniciado...")
try:
    while True:
        data = {
            "sensor_id": "SENSOR_02",
            "temperature": get_cycle_temp(),
            "timestamp": datetime.now().isoformat(),
            "location": "Office_B"
        }
        producer.send('temperature-sensors', value=data)
        print(f"Sent: {data}")
        time.sleep(2)
except KeyboardInterrupt:
    producer.close()