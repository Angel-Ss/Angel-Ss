import os
import ssl
import queue
import threading
from dataclasses import dataclass
from typing import Callable, Optional, Any, Dict, List

from paho.mqtt import client as mqtt


@dataclass
class TlsSettings:
    enabled: bool = False
    ca_certs_path: Optional[str] = None
    insecure: bool = False
    tls_version: int = ssl.PROTOCOL_TLSv1_2
    cert_reqs: int = ssl.CERT_REQUIRED


@dataclass
class MqttSettings:
    broker: str = "localhost"
    port: int = 1883
    username: Optional[str] = None
    password: Optional[str] = None
    client_id: str = "streamlit_mqtt_client"
    keepalive: int = 60
    qos_sub: int = 1
    qos_pub: int = 1
    tls: TlsSettings = TlsSettings()


class MqttService:
    """Thin wrapper around paho-mqtt with a Streamlit-friendly event queue."""

    def __init__(
        self,
        settings: MqttSettings,
        event_queue: "queue.Queue[Dict[str, Any]]",
        on_decode_message: Optional[Callable[[bytes, str], Any]] = None,
    ) -> None:
        self.settings = settings
        self._q = event_queue
        self._client = mqtt.Client(
            client_id=settings.client_id,
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            protocol=mqtt.MQTTv311,
        )
        self._on_decode = on_decode_message
        self._subscriptions: List[str] = []
        self._lock = threading.Lock()

        # Auth
        if settings.username:
            self._client.username_pw_set(settings.username, settings.password or "")

        # TLS
        if settings.tls and settings.tls.enabled:
            self._configure_tls(settings.tls)

        # Backoff for reconnects
        self._client.reconnect_delay_set(min_delay=1, max_delay=32)

        # Bind callbacks
        self._client.on_connect = self._on_connect
        self._client.on_disconnect = self._on_disconnect
        self._client.on_message = self._on_message
        self._client.on_publish = self._on_publish

    # --------------- Public API ---------------
    def connect(self) -> None:
        try:
            self._client.connect(self.settings.broker, self.settings.port, keepalive=self.settings.keepalive)
            self._client.loop_start()
            self._q.put({"type": "info", "msg": "MQTT client created and loop started"})
        except Exception as exc:
            self._q.put({"type": "error", "msg": f"Connect error: {exc}"})

    def disconnect(self) -> None:
        try:
            self._client.loop_stop()
        except Exception:
            pass
        try:
            self._client.disconnect()
        except Exception:
            pass

    def is_connected(self) -> bool:
        try:
            return bool(self._client.is_connected())
        except Exception:
            return False

    def subscribe(self, topic: str, qos: Optional[int] = None) -> None:
        qos_eff = qos if qos is not None else self.settings.qos_sub
        try:
            self._client.subscribe(topic, qos=qos_eff)
            with self._lock:
                if topic not in self._subscriptions:
                    self._subscriptions.append(topic)
            self._q.put({"type": "info", "msg": f"Subscribed to {topic} (qos={qos_eff})"})
        except Exception as exc:
            self._q.put({"type": "error", "msg": f"Subscribe error on {topic}: {exc}"})

    def publish(self, topic: str, payload: bytes, qos: Optional[int] = None) -> None:
        qos_eff = qos if qos is not None else self.settings.qos_pub
        try:
            info = self._client.publish(topic, payload, qos=qos_eff)
            self._q.put({"type": "info", "msg": f"Published to {topic} rc={getattr(info, 'rc', None)}"})
        except Exception as exc:
            self._q.put({"type": "error", "msg": f"Publish error: {exc}"})

    def set_decoder(self, on_decode_message: Optional[Callable[[bytes, str], Any]]) -> None:
        self._on_decode = on_decode_message

    # --------------- Internal ---------------
    def _configure_tls(self, tls: TlsSettings) -> None:
        ca_path = tls.ca_certs_path
        try:
            if not ca_path or not os.path.exists(ca_path):
                # Fall back to insecure if CA not present
                self._client.tls_set(
                    ca_certs=None,
                    certfile=None,
                    keyfile=None,
                    cert_reqs=ssl.CERT_NONE,
                    tls_version=tls.tls_version,
                )
                self._client.tls_insecure_set(True)
                self._q.put({"type": "info", "msg": "TLS enabled without CA (insecure mode)"})
                return

            self._client.tls_set(
                ca_certs=ca_path,
                certfile=None,
                keyfile=None,
                cert_reqs=tls.cert_reqs,
                tls_version=tls.tls_version,
            )
            self._client.tls_insecure_set(bool(tls.insecure))
            self._q.put({"type": "info", "msg": f"TLS configured (CA: {ca_path})"})
        except Exception as exc:
            self._q.put({"type": "error", "msg": f"TLS configuration error: {exc}"})

    # --------------- Callbacks ---------------
    def _on_connect(self, client: mqtt.Client, userdata, flags, rc, properties=None) -> None:
        code = int(rc) if isinstance(rc, int) else getattr(rc, "value", 1)
        if code == 0:
            self._q.put({"type": "status", "status": "connected"})
            # Re-subscribe on reconnect
            with self._lock:
                subs = list(self._subscriptions)
            for t in subs:
                try:
                    client.subscribe(t, qos=self.settings.qos_sub)
                except Exception:
                    pass
        else:
            self._q.put({"type": "status", "status": "connect_error", "code": code})

    def _on_disconnect(self, client: mqtt.Client, userdata, rc, properties=None) -> None:
        self._q.put({"type": "status", "status": "disconnected", "code": rc})

    def _on_message(self, client: mqtt.Client, userdata, msg) -> None:
        decoded = None
        if self._on_decode:
            try:
                decoded = self._on_decode(msg.payload, msg.topic)
            except Exception:
                decoded = None

        if decoded is not None:
            self._q.put({"type": "message", "decoded": decoded, "topic": msg.topic})
        else:
            raw_str = msg.payload.hex() if isinstance(msg.payload, (bytes, bytearray)) else str(msg.payload)
            self._q.put({"type": "message", "raw": raw_str, "topic": msg.topic})

    def _on_publish(self, client: mqtt.Client, userdata, mid, reason_code, properties=None) -> None:
        self._q.put({"type": "published", "mid": mid, "reason": reason_code})

