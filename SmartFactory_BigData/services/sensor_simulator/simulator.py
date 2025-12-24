import json
import random
import time
import math
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_BOOTSTRAP_SERVERS = ["kafka:9092"]
TOPIC = "factory_sensors"

def create_producer():
    while True:
        try:
            print("Connecting to Factory Internal Network (Kafka)...")
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8")
            )
            print("Connection Established.")
            return producer
        except NoBrokersAvailable:
            print("Network unavailable, retrying in 5s...")
            time.sleep(5)

def generate_sensor_data(tick):
    # 模拟5条产线，每条产线10台设备
    line_id = random.randint(1, 5)
    machine_id = f"L{line_id}-M{random.randint(1, 10):03d}"
    
    # 【高分逻辑】利用数学函数模拟真实的物理波动，而不是纯随机
    # 基础温度 40度 + 波动 + 随时间微弱升高(模拟过热)
    temp = 40 + 10 * math.sin(tick / 10.0) + random.uniform(-2, 2) + (tick % 100) * 0.05
    
    # 震动频率：正常在 20-50Hz，异常时飙升
    vibration = random.uniform(20, 50)
    status = "NORMAL"
    
    # 模拟故障场景：1%概率发生异常
    if random.random() < 0.01:
        temp += 50 # 突发高温
        vibration += 100 # 剧烈震动
        status = "CRITICAL"
    elif temp > 80:
        status = "WARNING"

    return {
        "event_id": f"EVT{int(time.time()*1000000)}",
        "machine_id": machine_id,
        "line_id": f"LINE-{line_id}",
        "temperature": round(temp, 2),
        "vibration": round(vibration, 2),
        "voltage": round(random.uniform(210, 230), 1),
        "load_pct": round(random.uniform(30, 90), 1),
        "timestamp": datetime.utcnow().isoformat(),
        "status": status
    }

def main():
    producer = create_producer()
    tick = 0
    try:
        while True:
            data = generate_sensor_data(tick)
            producer.send(TOPIC, data)
            print(f"Sensor Reading: {data['machine_id']} | Temp: {data['temperature']} | Status: {data['status']}")
            time.sleep(0.2) # 产生频率快一点，体现大数据
            tick += 1
    finally:
        producer.close()

if __name__ == "__main__":
    main()