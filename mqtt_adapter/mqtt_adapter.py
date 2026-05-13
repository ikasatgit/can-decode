import os
import json
import logging
import time
import paho.mqtt.client as mqtt
from clickhouse_driver import Client

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger("mqtt-adapter")

# ClickHouse configuration
CH_HOST = os.environ.get("CLICKHOUSE_HOST", "clickhouse")
CH_PORT = int(os.environ.get("CLICKHOUSE_PORT", 9000))
CH_USER = os.environ.get("CLICKHOUSE_USER", "default")
CH_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD")
CH_DB = os.environ.get("CLICKHOUSE_DATABASE", "default")

# MQTT configuration
MQTT_BROKER = os.environ.get("MQTT_BROKER", "test.mosquitto.org")
MQTT_PORT = int(os.environ.get("MQTT_PORT", 1883))
MQTT_TOPICS = os.environ.get("MQTT_TOPICS", "telemetry/+/data")

ch_client = Client(host=CH_HOST, port=CH_PORT, user=CH_USER, password=CH_PASSWORD, database=CH_DB)

def get_device_id(topic):
    """Извлекает device_id из топика (уровень после telemetry/)."""
    parts = topic.split('/')
    if len(parts) >= 3 and parts[0] == 'telemetry':
        return parts[1]   # например, "device123"
    return "unknown"      # или можно брать из payload

def ensure_table(device_id):
    device_clean = device_id.replace('-', '_').replace('.', '_')
    table_name = f"tbl_{device_clean}"
    create_sql = f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            timestamp DateTime DEFAULT now(),
            topic String,
            payload String
        ) ENGINE = MergeTree()
        ORDER BY timestamp
    """
    ch_client.execute(create_sql)
    return table_name

def on_connect(client, userdata, flags, rc):
    logger.info(f"Подключены к MQTT брокеру с кодом {rc}")
    client.subscribe(MQTT_TOPICS)

def on_message(client, userdata, msg):
    try:
        payload_str = msg.payload.decode('utf-8')
        device_id = get_device_id(msg.topic)
        table_name = ensure_table(device_id)

        insert_sql = f"INSERT INTO {table_name} (topic, payload) VALUES"
        ch_client.execute(insert_sql, [(msg.topic, payload_str)])
        logger.debug(f"Вставлено в {table_name}: {payload_str}")
    except Exception as e:
        logger.error(f"Ошибка обработки сообщения: {e}")

def main():
    # Ждём ClickHouse
    for attempt in range(10):
        try:
            ch_client.execute("SELECT 1")
            break
        except Exception:
            logger.warning(f"Ждём ClickHouse... попытка {attempt+1}")
            time.sleep(3)
    else:
        logger.error("ClickHouse недоступен")
        return

    mqtt_client = mqtt.Client()
    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message
    mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
    mqtt_client.loop_forever()

if __name__ == "__main__":
    main()