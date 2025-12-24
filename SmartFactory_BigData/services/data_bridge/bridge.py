import json
import time
from kafka import KafkaConsumer
import happybase

KAFKA_SERVERS = ["kafka:9092"]
TOPIC = "factory_sensors"
HBASE_HOST = "hbase"
HBASE_TABLE = "machine_state"

def connect_hbase():
    while True:
        try:
            conn = happybase.Connection(HBASE_HOST, port=9090)
            conn.open()
            return conn
        except:
            print("Waiting for HBase...")
            time.sleep(5)

def main():
    conn = connect_hbase()
    # 自动创建表
    if HBASE_TABLE.encode() not in conn.tables():
        conn.create_table(HBASE_TABLE, {'metrics': dict()})
    
    table = conn.table(HBASE_TABLE)
    consumer = KafkaConsumer(
        TOPIC, bootstrap_servers=KAFKA_SERVERS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest", group_id="bridge_group"
    )

    print("Bridge Started: Kafka -> HBase")
    for msg in consumer:
        data = msg.value
        # RowKey 设计：机器ID（反转）以避免热点，这里简单处理用 machine_id
        row_key = data["machine_id"]
        
        # 将最新状态存入 HBase
        try:
            table.put(row_key, {
                b'metrics:temp': str(data["temperature"]).encode(),
                b'metrics:vibration': str(data["vibration"]).encode(),
                b'metrics:status': data["status"].encode(),
                b'metrics:timestamp': data["timestamp"].encode()
            })
            print(f"Updated HBase: {row_key}")
        except:
            conn = connect_hbase() # 重连机制
            table = conn.table(HBASE_TABLE)

if __name__ == "__main__":
    main()