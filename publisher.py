import json
import logging
import os
import time
import uuid
from mqtt_client import MQTTClient, MQTTClientError

logging.basicConfig(level=logging.INFO)

TOPIC = "sensors/room1"
SCHEMA_FILE = os.path.join(os.path.dirname(__file__), "schema.json")

client = MQTTClient(client_id=f"publisher-{uuid.uuid4().hex[:6]}")
# block=True ensures synchronous connect (avoids publish-before-connect race)
client.connect(block=True)

try:
    # you can loop or send a single message. Example: single message below
    payload = {"temperature": 22.5, "humidity": 55}
    meta = {"source": "publisher-1", "type": "sensor-data"}

    # create and validate message (publisher validates using schema file)
    msg = client.create_message(payload=payload, meta=meta, payload_schema_path=SCHEMA_FILE)
    logging.info("Generated Message: %s", msg)

    client.publish(TOPIC, msg)
    logging.info("Message published to %s", TOPIC)

    # keep alive briefly so background loop can flush if needed
    time.sleep(0.5)

except MQTTClientError as e:
    logging.exception("Failed to publish message: %s", e)
finally:
    client.disconnect()
