import os
import queue
from typing import Any, Dict

import streamlit as st

try:
    from streamlit_autorefresh import st_autorefresh
except Exception:  # optional dependency in some environments
    st_autorefresh = None

try:
    import ctk_p_3  # Proprietary CTKP v3 codec
except Exception:  # graceful fallback when module is unavailable
    ctk_p_3 = None

from mqtt_service import MqttService, MqttSettings, TlsSettings


# -------------------------
# Defaults / Config
# -------------------------
DEFAULTS = {
    "BROKER": "159.89.253.132",
    "PORT": 6661,
    "CA_CERT_PATH": "",
    "USERNAME": "cafetera",
    "PASSWORD": "9L9azRkBfr",
    "CLIENT_ID": "streamlit_mqtt_client_fixed",
    "TOPIC_PUB": "site/000090/req/authorizations",
    "TOPIC_SUB": "cc/000470/resp",
    "QOS_PUB": 1,
    "QOS_SUB": 1,
}


# -------------------------
# Session state init
# -------------------------
if "svc" not in st.session_state:
    st.session_state["svc"] = None
if "connected" not in st.session_state:
    st.session_state["connected"] = False
if "msg_q" not in st.session_state:
    st.session_state["msg_q"] = queue.Queue()
if "logs" not in st.session_state:
    st.session_state["logs"] = []
if "otp_value" not in st.session_state:
    st.session_state["otp_value"] = "1234567"
if "request_counter" not in st.session_state:
    st.session_state["request_counter"] = 1
if "ref_auth" not in st.session_state:
    st.session_state["ref_auth"] = 1
if "last_msg" not in st.session_state:
    st.session_state["last_msg"] = None


# -------------------------
# Helpers
# -------------------------
def append_log(msg: str) -> None:
    st.session_state["logs"].append(msg)
    if len(st.session_state["logs"]) > 500:
        st.session_state["logs"] = st.session_state["logs"][-500:]


def clear_logs() -> None:
    st.session_state["logs"] = []


def try_decode(payload: bytes, topic: str):
    if ctk_p_3 is None:
        return None
    try:
        return ctk_p_3.decode_message_pretty(payload, topic)
    except Exception:
        try:
            return ctk_p_3.decode_message(payload, topic)
        except Exception:
            return None


def flush_queue_to_state() -> bool:
    q = st.session_state["msg_q"]
    changed = False
    while not q.empty():
        item: Dict[str, Any] = q.get_nowait()
        t = item.get("type", "info")
        if t == "status":
            status = item.get("status")
            if status == "connected":
                st.session_state["connected"] = True
                append_log("✅ MQTT conectado")
            elif status == "disconnected":
                st.session_state["connected"] = False
                append_log("🔌 MQTT desconectado")
            elif status == "connect_error":
                st.session_state["connected"] = False
                append_log(f"❌ Error de conexión: {item.get('code')}")
            changed = True
        elif t == "message":
            decoded = item.get("decoded")
            raw = item.get("raw")
            topic = item.get("topic")
            if decoded is not None:
                st.session_state["last_msg"] = decoded
                append_log(f"📥 {decoded}")
            else:
                st.session_state["last_msg"] = raw
                append_log(f"📥 Mensaje en {topic} (raw): {raw}")
            changed = True
        elif t == "published":
            append_log(f"📤 Publicado mid={item.get('mid')}")
            changed = True
        elif t == "error":
            append_log(f"❗ ERROR: {item.get('msg')}")
            changed = True
        else:
            msg = item.get("msg")
            if msg:
                append_log(str(msg))
                changed = True
    return changed


def build_authorization_payload(otp_value: str) -> bytes:
    if not otp_value:
        otp_value = "1234567"

    req_id = st.session_state["request_counter"]
    ref_auth = st.session_state["ref_auth"]
    st.session_state["request_counter"] = (req_id + 1) & 0xFFFF
    st.session_state["ref_auth"] = ((ref_auth + 1) & 0xFF) or 1

    if ctk_p_3 is None:
        raise RuntimeError("ctk_p_3 no disponible en el entorno")

    header = ctk_p_3.Header(
        command=ctk_p_3.Commands.cmds["CreatedAutorization"],
        origin="000000",
        destination="000090",
        msg_type=ctk_p_3.CTKPConst.msg_type["REQ"],
    )
    post_header = ctk_p_3.PostHeaderReq(response_topic=st.session_state["TOPIC_SUB"], request_id=req_id)
    body = ctk_p_3.AuthorizationMessage(
        ref_authorization=ref_auth,
        authorization_type=ctk_p_3.RespBodyCA.AUTHORIZATION_METHOD_TYPE_INTENCION_DE_COMPRA
        if hasattr(ctk_p_3, "RespBodyCA") else 0x0002,
        user_info_data=0x00,
        otp_value=otp_value,
        products=[
            {"product_id_consola": 0, "quantity": 50, "price_per_liter": 1200, "product_code": 1001, "description": "Diesel"},
        ],
        ticket_type=getattr(ctk_p_3.CTKPConst, "TICKET_CLOUD", 1),
        ticket_data=b"TICKET-XYZ-123",
    )
    return header.encode() + post_header.encode() + body.encode()


def ensure_service():
    if st.session_state.get("svc") is not None:
        return st.session_state["svc"]

    settings = MqttSettings(
        broker=st.session_state["BROKER"],
        port=st.session_state["PORT"],
        username=st.session_state.get("USERNAME") or None,
        password=st.session_state.get("PASSWORD") or None,
        client_id=st.session_state.get("CLIENT_ID", "streamlit_mqtt_client"),
        qos_sub=st.session_state.get("QOS_SUB", 1),
        qos_pub=st.session_state.get("QOS_PUB", 1),
        tls=TlsSettings(
            enabled=bool(st.session_state.get("TLS_ENABLED", False)),
            ca_certs_path=st.session_state.get("CA_CERT_PATH") or None,
            insecure=bool(st.session_state.get("TLS_INSECURE", False)),
        ),
    )

    svc = MqttService(settings=settings, event_queue=st.session_state["msg_q"], on_decode_message=try_decode)
    st.session_state["svc"] = svc
    return svc


# -------------------------
# UI
# -------------------------
st.set_page_config(page_title="MQTT Autho UI", layout="wide")
st.title("MQTT Autho y logs")

# Sidebar config
with st.sidebar:
    st.header("Configuración")
    st.session_state.setdefault("BROKER", DEFAULTS["BROKER"])
    st.session_state.setdefault("PORT", DEFAULTS["PORT"])
    st.session_state.setdefault("CA_CERT_PATH", DEFAULTS["CA_CERT_PATH"])
    st.session_state.setdefault("USERNAME", DEFAULTS["USERNAME"])
    st.session_state.setdefault("PASSWORD", DEFAULTS["PASSWORD"])
    st.session_state.setdefault("CLIENT_ID", DEFAULTS["CLIENT_ID"])
    st.session_state.setdefault("TOPIC_PUB", DEFAULTS["TOPIC_PUB"])
    st.session_state.setdefault("TOPIC_SUB", DEFAULTS["TOPIC_SUB"])
    st.session_state.setdefault("QOS_PUB", DEFAULTS["QOS_PUB"])
    st.session_state.setdefault("QOS_SUB", DEFAULTS["QOS_SUB"])
    st.session_state.setdefault("TLS_ENABLED", True)
    st.session_state.setdefault("TLS_INSECURE", True)

    st.session_state["BROKER"] = st.text_input("Broker", st.session_state["BROKER"])
    st.session_state["PORT"] = st.number_input("Port", value=int(st.session_state["PORT"]))
    st.session_state["CLIENT_ID"] = st.text_input("Client ID", st.session_state["CLIENT_ID"])
    st.session_state["USERNAME"] = st.text_input("Username", st.session_state["USERNAME"])
    st.session_state["PASSWORD"] = st.text_input("Password", st.session_state["PASSWORD"], type="password")
    st.session_state["TOPIC_PUB"] = st.text_input("Topic publish", st.session_state["TOPIC_PUB"])
    st.session_state["TOPIC_SUB"] = st.text_input("Topic subscribe", st.session_state["TOPIC_SUB"])
    st.session_state["QOS_PUB"] = st.select_slider("QoS publish", options=[0, 1, 2], value=int(st.session_state["QOS_PUB"]))
    st.session_state["QOS_SUB"] = st.select_slider("QoS subscribe", options=[0, 1, 2], value=int(st.session_state["QOS_SUB"]))
    st.session_state["TLS_ENABLED"] = st.checkbox("Usar TLS", value=bool(st.session_state["TLS_ENABLED"]))
    st.session_state["CA_CERT_PATH"] = st.text_input("CA cert path (opcional)", st.session_state["CA_CERT_PATH"]).strip()
    st.session_state["TLS_INSECURE"] = st.checkbox("TLS inseguro (sin validar)", value=bool(st.session_state["TLS_INSECURE"]))


# Actions
col1, col2, col3, col4 = st.columns([1, 1, 1, 2])
with col1:
    if st.button("Conectar"):
        svc = ensure_service()
        svc.connect()
        # Subscribe on connect
        svc.subscribe(st.session_state["TOPIC_SUB"], qos=st.session_state["QOS_SUB"])
with col2:
    if st.button("Desconectar"):
        if st.session_state.get("svc"):
            st.session_state["svc"].disconnect()
        st.session_state["svc"] = None
with col3:
    if st.button("Clear Logs"):
        clear_logs()
with col4:
    st.write(f"Estado: {'🟢 Conectado' if st.session_state['connected'] else '🔴 Desconectado'}")


# Input & send
st.session_state["otp_value"] = st.text_input("OTP value (vacío => 1234567):", st.session_state["otp_value"])
if st.button("Enviar autorización (publish)"):
    svc = ensure_service()
    if not svc.is_connected():
        append_log("⚠️ Cliente no conectado aún. Esperá el evento de conexión.")
    else:
        try:
            payload = build_authorization_payload(st.session_state["otp_value"])
            svc.publish(st.session_state["TOPIC_PUB"], payload, qos=st.session_state["QOS_PUB"])
        except Exception as exc:
            append_log(f"❗ ERROR construyendo/publicando payload: {exc}")


# Logs
st.subheader("Logs")
flush_queue_to_state()
logs_to_show = st.session_state["logs"][-200:]
st.text_area("Logs (últimos 200)", value="\n".join(logs_to_show), height=420, key="logs_area")

st.caption("Notas: Publicar no recrea el cliente. Verificá el estado de conexión y los tópicos.")

if st_autorefresh is not None:
    st_autorefresh(interval=1000, key="mqtt_auto_refresh")

