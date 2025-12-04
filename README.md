# MQTT Library (`mqtt_lib`)

A **Python MQTT client library** for publishing, consuming, and creating JSON messages with optional schema validation. Built on **paho-mqtt** and **jsonschema**.

---

## Features

- Publish messages to MQTT topics.
- Consume messages from MQTT topics with callbacks.
- Create JSON messages with metadata and optional **JSON schema validation**.
- Automatic reconnect and message queuing while disconnected.
- Lightweight, reusable library for multiple projects.

---

## Installation

1. Clone the repository:
cd mqtt_lib

2. Install dependencies:
python3 -m venv venv
source venv/bin/activate
pip install .
or 
pip install paho-mqtt 
pip install jsonschema

3. Usage
    1. Publishing Messages: Example using publisher.py
    2. Consuming Messages: Example using consumer.py
    3. JSON Messages: Validated against schema.json

4. Requirements
Python 3.9+
paho-mqtt
jsonschema

5. License
MIT License - use freely in projects.

6. References:
https://pypi.org/project/paho-mqtt/
