"""MQTT client wrapper for Mosquitto (MQTT 3.1.1/5.0)

Provides:
 - publish(topic, payload, qos=0, retain=False)
 - consume(topic, callback, qos=0)
 - create_message(payload, meta=None, payload_schema_path=None, envelope_schema=None)
 - auto reconnect + queue messages while disconnected
"""

from __future__ import annotations
import json
import logging
import threading
import time
import uuid
from datetime import datetime, timezone
from queue import Queue, Empty
from typing import Callable, Dict, Optional, Any, List
from jsonschema import validate, ValidationError
import paho.mqtt.client as mqtt
import os

MessageCallback = Callable[[str, str], None]

logger = logging.getLogger("mqtt_client")
if not logger.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logger.addHandler(handler)
logger.setLevel(logging.INFO)


class MQTTClientError(Exception):
    pass


class PublishItem:
    def __init__(self, topic, payload, qos=0, retain=False):
        self.topic = topic
        self.payload = payload
        self.qos = qos
        self.retain = retain
        self.timestamp = time.time()


class MQTTClient:
    def __init__(
        self,
        broker_host="localhost",
        broker_port=1883,
        client_id=None,
        username=None,
        password=None,
        keepalive=120,
        clean_session=True,
        tls=None,
        max_queue_size=1000,
        reconnect_initial_delay=1.0,
        reconnect_max_delay=60.0,
    ):
        self.broker_host = broker_host
        self.broker_port = broker_port
        self.keepalive = keepalive
        self.client_id = client_id or f"mqtt-py-{uuid.uuid4().hex[:8]}"
        self._username = username
        self._password = password
        self._tls = tls
        self._clean_session = clean_session

        # paho client
        self._client = mqtt.Client(client_id=self.client_id, clean_session=clean_session)

        if username and password:
            self._client.username_pw_set(username, password)

        if tls:
            self._client.tls_set(
                ca_certs=tls.get("ca_certs"),
                certfile=tls.get("certfile"),
                keyfile=tls.get("keyfile"),
            )

        # Callbacks
        self._client.on_connect = self._on_connect
        self._client.on_message = self._on_message
        self._client.on_disconnect = self._on_disconnect

        # State
        self._connected = threading.Event()
        self._stop_event = threading.Event()
        self._lock = threading.RLock()
        self._publish_queue: Queue[PublishItem] = Queue(max_queue_size)
        self._subscriptions: Dict[str, List[MessageCallback]] = {}

        # Reconnect policy
        self._reconnect_initial_delay = reconnect_initial_delay
        self._reconnect_max_delay = reconnect_max_delay
        self._reconnect_thread = None

    # ---------------- Connection ----------------
    def connect(self, block=True, timeout=10.0):
        """
        Connect to broker. If block=True, attempt a synchronous connect before starting
        the background loop to avoid race conditions where publish happens before connect.
        """
        with self._lock:
            self._stop_event.clear()
            logger.info("Connecting to MQTT %s:%s (client_id=%s)", self.broker_host, self.broker_port, self.client_id)

            # Prefer synchronous connect when blocking so callers know connection state.
            try:
                if block:
                    # synchronous connect (will raise on error)
                    self._client.connect(self.broker_host, self.broker_port, self.keepalive)
                else:
                    # async connect for non-blocking usage
                    self._client.connect_async(self.broker_host, self.broker_port, self.keepalive)
            except Exception as exc:
                # fallback to async connect if sync fails for any reason
                logger.warning("Synchronous connect failed: %s falling back to async connect", exc)
                try:
                    self._client.connect_async(self.broker_host, self.broker_port, self.keepalive)
                except Exception:
                    logger.exception("Async connect also failed")
                    raise MQTTClientError("Failed to initiate connection") from exc

            # start network loop
            self._client.loop_start()

            # start reconnect monitor
            if not self._reconnect_thread or not self._reconnect_thread.is_alive():
                self._reconnect_thread = threading.Thread(target=self._reconnect_monitor, daemon=True)
                self._reconnect_thread.start()

        # if caller asked to block, wait for on_connect to set the event
        if block:
            connected = self._connected.wait(timeout)
            if not connected:
                raise MQTTClientError(f"Connection timeout after {timeout} seconds")

    def disconnect(self):
      logger.info("Disconnecting MQTT client")
  
      try:
          # Stop loop BEFORE disconnect
          self.client.loop_stop(force=True)
      except Exception:
          pass
  
      try:
          if self.client.is_connected():
              self.client.disconnect()
      except Exception:
        pass


    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, tb):
        self.disconnect()

    # ---------------- Internal Callbacks ----------------
    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            logger.info("Connected to broker (rc=%s)", rc)
            self._connected.set()
            # re-subscribe to topics
            with self._lock:
                for topic in list(self._subscriptions.keys()):
                    try:
                        client.subscribe(topic)
                        logger.debug("Re-subscribed: %s", topic)
                    except Exception:
                        logger.exception("Failed to re-subscribe to %s", topic)
            # flush queued messages
            self._flush_publish_queue()
        else:
            logger.warning("Failed to connect (rc=%s)", rc)
            self._connected.clear()

    def _on_disconnect(self, client, userdata, rc):
        # rc != 0 indicates an unexpected disconnect
        logger.warning("Disconnected (rc=%s)", rc)
        self._connected.clear()
        # do not call reconnect here — reconnect monitor will handle it
        # small sleep to avoid immediate reconnect storms
        time.sleep(0.5)

    def _on_message(self, client, userdata, msg):
        try:
            payload = msg.payload.decode("utf-8")
        except Exception:
            payload = msg.payload
        topic = msg.topic
        with self._lock:
            callbacks = self._subscriptions.get(topic, []).copy()
        for cb in callbacks:
            try:
                cb(topic, payload)
            except Exception:
                logger.exception("Callback error for topic %s", topic)

    # ---------------- Reconnect Monitor ----------------
    def _reconnect_monitor(self):
        delay = self._reconnect_initial_delay
        while not self._stop_event.is_set():
            if self._connected.is_set():
                # connected, reset delay and sleep briefly
                delay = self._reconnect_initial_delay
                time.sleep(1)
                continue
            try:
                logger.debug("Reconnect monitor: attempting reconnect")
                # paho will manage state; call reconnect() to try immediately
                self._client.reconnect()
            except Exception as exc:
                logger.debug("Reconnect attempt failed: %s", exc)
                time.sleep(delay)
                delay = min(self._reconnect_max_delay, delay * 2)
            else:
                # small pause after successful reconnect
                time.sleep(1)

    # ---------------- Publish ----------------
    def publish(self, topic, payload, qos=0, retain=False):
        """
        Publish payload to topic. If payload is dict/list it will be JSON-encoded.
        If not connected - message is queued and will be flushed on reconnect.
        """
        payload_str = json.dumps(payload, separators=(",", ":"), ensure_ascii=False) if isinstance(payload, (dict, list)) else str(payload)
        item = PublishItem(topic, payload_str, qos, retain)

        # If connected, try to publish. If publish reports error, enqueue.
        if self._connected.is_set():
            try:
                result = self._client.publish(topic, payload_str, qos=qos, retain=retain)
                # result.rc may be MQTT_ERR_SUCCESS or an error code
                if result.rc != mqtt.MQTT_ERR_SUCCESS:
                    logger.warning("Publish error rc=%s, queueing", result.rc)
                    self._enqueue_publish(item)
            except Exception:
                logger.exception("Publish raised exception, queueing message")
                self._enqueue_publish(item)
        else:
            logger.info("Not connected, queueing message")
            self._enqueue_publish(item)

    def _enqueue_publish(self, item: PublishItem):
        try:
            self._publish_queue.put_nowait(item)
        except Exception:
            # queue full: drop oldest, then add
            try:
                _ = self._publish_queue.get_nowait()
                self._publish_queue.put_nowait(item)
                logger.warning("Publish queue full: dropped oldest message")
            except Exception:
                logger.exception("Failed to enqueue publish item")

    def _flush_publish_queue(self):
        logger.info("Flushing publish queue (size=%d)", self._publish_queue.qsize())
        while not self._publish_queue.empty() and self._connected.is_set():
            try:
                item = self._publish_queue.get_nowait()
            except Empty:
                break
            try:
                res = self._client.publish(item.topic, item.payload, qos=item.qos, retain=item.retain)
                if res.rc != mqtt.MQTT_ERR_SUCCESS:
                    logger.warning("Flush publish returned rc=%s; re-enqueueing", res.rc)
                    self._enqueue_publish(item)
                    break
            except Exception:
                logger.exception("Failed to flush queued message; re-enqueueing")
                self._enqueue_publish(item)
                break

    # ---------------- Consume ----------------
    def consume(self, topic, callback, qos=0):
        if not callable(callback):
            raise MQTTClientError("Callback must be callable(topic, payload)")
        with self._lock:
            self._subscriptions.setdefault(topic, []).append(callback)
        if self._connected.is_set():
            try:
                self._client.subscribe(topic, qos)
                logger.info("Subscribed to %s", topic)
            except Exception:
                logger.exception("Subscribe failed for %s", topic)
                raise
        else:
            logger.info("Registered subscription for %s (pending connect)", topic)

    # ---------------- Create Message ----------------
    def create_message(
        self,
        payload: Any,
        meta: Optional[Dict[str, Any]] = None,
        payload_schema_path: Optional[str] = None,
        envelope_schema: Optional[Dict[str, Any]] = None,
    ) -> str:
        """
        Create a JSON envelope with optional JSON schema validation.

        - payload_schema_path: path to a JSON schema file used to validate payload
        - envelope_schema: in-memory JSON schema to validate final envelope
        """
        # Validate payload via schema file if provided
        if payload_schema_path:
            if not os.path.isfile(payload_schema_path):
                raise MQTTClientError(f"Payload schema file not found: {payload_schema_path}")
            try:
                with open(payload_schema_path, "r") as f:
                    payload_schema = json.load(f)
            except Exception as exc:
                raise MQTTClientError(f"Failed to load payload schema: {exc}") from exc

            try:
                validate(instance=payload, schema=payload_schema)
            except ValidationError as exc:
                raise MQTTClientError(f"Payload validation failed: {exc.message}") from exc

        # Build envelope
        envelope = {
            "id": uuid.uuid4().hex,
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "payload": payload,
        }
        if meta is not None:
            envelope["meta"] = meta

        # Validate envelope if requested
        if envelope_schema:
            try:
                validate(instance=envelope, schema=envelope_schema)
            except ValidationError as exc:
                raise MQTTClientError(f"Envelope validation failed: {exc.message}") from exc

        try:
            return json.dumps(envelope, separators=(",", ":"), ensure_ascii=False)
        except (TypeError, ValueError) as exc:
            raise MQTTClientError("Failed to serialize message envelope") from exc

    # ---------------- Utilities ----------------
    def is_connected(self):
        return self._connected.is_set()

    def queued_messages(self):
        # return int number of queued messages
        return self._publish_queue.qsize()
