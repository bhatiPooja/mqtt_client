import json
import time
import os
import logging
import jsonschema
from mqtt_client import MQTTClient, MQTTClientError

logging.basicConfig(level=logging.INFO)

TOPIC_CONSUME = "sensors/room1"
TOPIC_PUBLISH = "sensors/room1/processed"
SCHEMA_FILE = os.path.join(os.path.dirname(__file__), "schema.json")

# load schema (for validating incoming payload)
with open(SCHEMA_FILE, "r") as f:
    payload_schema = json.load(f)

def process_message(topic, message):
    logging.info("Received message on %s: %s", topic, message)
    try:
        # message is an envelope (string); parse it
        envelope = json.loads(message)
        payload = envelope.get("payload")
        if payload is None:
            logging.error("Message envelope missing payload")
            return

        # validate
        jsonschema.validate(instance=payload, schema=payload_schema)

        # business logic (example)
        student = payload.get("student_id") or payload.get("temperature")
        logging.info("Processing payload: %s", payload)

        # optionally create a result message and publish to another topic
        response = {"status": "processed", "original": payload}
        # reuse mqtt client to create validated envelope for response (no schema path here)
        resp_msg = client.create_message(response, meta={"source": "consumer-service"})
        client.publish(TOPIC_PUBLISH, resp_msg)

    except jsonschema.ValidationError as e:
        logging.error("Payload validation failed: %s", e)
    except Exception as e:
        logging.exception("Error processing message: %s", e)


client = MQTTClient(client_id="consumer-service")
client.connect(block=True)
client.consume(TOPIC_CONSUME, process_message)

logging.info("Consumer ready listening on %s", TOPIC_CONSUME)
try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    logging.info("Shutting down consumer")
    client.disconnect()
