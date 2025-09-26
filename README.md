## Streamlit MQTT Autho (CTKP v3)

Run a Streamlit UI to connect to an MQTT broker, subscribe to a topic, and publish CTKP v3 authorization messages. The MQTT client is wrapped by a small `MqttService` to keep UI and transport concerns separated.

### Quick start

```bash
pip install -r requirements.txt
streamlit run app/st_mqtt_autho.py
```

### Configuration

Use the left sidebar to set:

- Broker, Port, Client ID, Username, Password
- Topics for publish/subscribe and QoS levels
- TLS on/off, CA certificate path, insecure mode

If you provide a valid CA file, TLS will validate the server certificate. If not, the client can still connect with TLS in insecure mode.

### CTKP v3 codec

The app expects a module named `ctk_p_3` available on `PYTHONPATH`. If unavailable, decoding falls back to raw payload. Authorization payload construction also requires this module.

### Architecture

- `app/mqtt_service.py`: MQTT wrapper providing connect/disconnect/subscribe/publish and delivering events via a thread-safe queue.
- `app/st_mqtt_autho.py`: Streamlit UI that manages session state, renders controls, and uses `MqttService`.

This separation makes it easier to test, replace the transport, or evolve the UI independently.

