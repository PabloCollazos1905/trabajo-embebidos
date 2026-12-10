import json
import os
import sqlite3
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

import paho.mqtt.client as mqtt
import requests

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ENV_PATH = os.path.join(BASE_DIR, ".env")
DB_PATH = os.path.join(BASE_DIR, "tostadora.db")


def cargar_env(ruta):
    if not os.path.exists(ruta):
        print(f"[ERROR] No se encontro: {ruta}", flush=True)
        sys.exit(1)
    with open(ruta, "r", encoding="utf-8") as f:
        for linea in f:
            linea = linea.strip()
            if not linea or linea.startswith("#") or "=" not in linea:
                continue
            k, v = linea.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


cargar_env(ENV_PATH)

MQTT_BROKER = os.environ.get("MQTT_BROKER", "127.0.0.1")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
MQTT_TOPIC = os.environ.get("MQTT_TOPIC", "sensores/esp32/max6675")
CHANNEL_ID = os.environ.get("THINGSPEAK_CHANNEL_ID", "").strip()
WRITE_API_KEY = os.environ.get("THINGSPEAK_WRITE_API_KEY", "").strip()

INTERVALO_ENVIO_SEG = max(15.2, float(os.environ.get("INTERVALO_ENVIO_SEG", "15.5")))
MIN_THINGSPEAK_SEG = 15.2        # Minimo estricto de ThingSpeak gratuito (evita HTTP 429)
ESPERA_SILENCIO_ESP_SEG = 10.0   # Espera tras desconexion de la ESP32 antes de vaciar pendientes
MAX_BACKOFF_SEG = 120.0
MAX_LOTE = 960

if not CHANNEL_ID or not WRITE_API_KEY or "TU_" in WRITE_API_KEY:
    print("[ERROR] Configura THINGSPEAK_CHANNEL_ID y THINGSPEAK_WRITE_API_KEY en .env", flush=True)
    sys.exit(1)

BULK_URL = f"https://api.thingspeak.com/channels/{CHANNEL_ID}/bulk_update.json"
TZ_LOCAL = timezone(timedelta(hours=-5))

db_lock = threading.Lock()
state_lock = threading.Lock()
ultimo_mqtt_ts = 0.0
primer_pendiente_ts = None


def get_conn():
    conn = sqlite3.connect(DB_PATH, timeout=10.0)
    conn.execute("PRAGMA busy_timeout = 5000;")
    return conn


def init_db():
    with db_lock, get_conn() as conn:
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = FULL;")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS telemetria (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL UNIQUE,
                temp_c REAL,
                target_c REAL,
                heater INTEGER,
                fan INTEGER,
                motor INTEGER,
                state INTEGER,
                profile INTEGER,
                remaining_s INTEGER,
                status TEXT,
                trama_json TEXT,
                enviado_ts TEXT DEFAULT NULL
            )
        """)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_telemetria_pendientes
            ON telemetria (id) WHERE enviado_ts IS NULL
        """)
        conn.commit()
    print(f"[SQLite] Base lista en {DB_PATH} (WAL + synchronous=FULL)", flush=True)


def construir_timestamp(datos):
    if int(datos.get("rtc_ok", 0)) == 1:
        try:
            dt = datetime.strptime(
                f"{datos['date']} {datos['time']}", "%d/%m/%Y %H:%M:%S"
            ).replace(tzinfo=TZ_LOCAL)
            return dt.isoformat(timespec="seconds")
        except (KeyError, ValueError):
            pass
    return datetime.now(TZ_LOCAL).isoformat(timespec="seconds")


def construir_estado(datos):
    alertas = []
    if int(datos.get("emergency", 0)) == 1:
        alertas.append("EMERGENCIA")
    if int(datos.get("temp_ok", 1)) == 0:
        alertas.append("ERR_MAX6675")
    if int(datos.get("rtc_ok", 1)) == 0:
        alertas.append("ERR_RTC")
    return " | ".join(alertas) if alertas else "OK"


def guardar_sqlite(entrada, trama_raw):
    with db_lock, get_conn() as conn:
        cur = conn.execute("""
            INSERT OR IGNORE INTO telemetria (
                timestamp, temp_c, target_c, heater, fan, motor,
                state, profile, remaining_s, status, trama_json, enviado_ts
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
        """, (
            entrada["created_at"], entrada["field1"], entrada["field2"],
            entrada["field3"], entrada["field4"], entrada["field5"],
            entrada["field6"], entrada["field7"], entrada["field8"],
            entrada["status"], trama_raw
        ))
        insertado = cur.rowcount == 1
        pendientes = conn.execute(
            "SELECT COUNT(*) FROM telemetria WHERE enviado_ts IS NULL"
        ).fetchone()[0]
        conn.commit()
    return insertado, pendientes


def contar_pendientes():
    with db_lock, get_conn() as conn:
        return conn.execute(
            "SELECT COUNT(*) FROM telemetria WHERE enviado_ts IS NULL"
        ).fetchone()[0]


def obtener_pendientes(limite=MAX_LOTE):
    with db_lock, get_conn() as conn:
        return conn.execute("""
            SELECT id, timestamp, temp_c, target_c, heater, fan,
                   motor, state, profile, remaining_s, status
            FROM telemetria
            WHERE enviado_ts IS NULL
            ORDER BY id ASC
            LIMIT ?
        """, (limite,)).fetchall()


def marcar_enviados(ids):
    if not ids:
        return
    ahora = datetime.now(TZ_LOCAL).isoformat(timespec="seconds")
    placeholders = ",".join("?" for _ in ids)
    with db_lock, get_conn() as conn:
        conn.execute(
            f"UPDATE telemetria SET enviado_ts = ? WHERE id IN ({placeholders})",
            [ahora, *ids]
        )
        conn.commit()


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print(f"[MQTT] Conectado a {MQTT_BROKER}:{MQTT_PORT} -> '{MQTT_TOPIC}' (QoS 1)", flush=True)
        client.subscribe(MQTT_TOPIC, qos=1)
    else:
        print(f"[MQTT] Error de conexion: {reason_code}", flush=True)


def on_message(client, userdata, msg):
    global ultimo_mqtt_ts, primer_pendiente_ts
    try:
        trama_raw = msg.payload.decode("utf-8")
        datos = json.loads(trama_raw)
        if "temp_c" not in datos:
            return
        ts_iso = construir_timestamp(datos)
        entrada = {
            "created_at": ts_iso,
            "field1": float(datos.get("temp_c", 0.0)),
            "field2": float(datos.get("target_c", 0.0)),
            "field3": int(datos.get("heater", 0)),
            "field4": int(datos.get("fan", 0)),
            "field5": int(datos.get("motor", 0)),
            "field6": int(datos.get("state", 0)),
            "field7": int(datos.get("profile", 0)),
            "field8": int(datos.get("remaining_s", 0)),
            "status": construir_estado(datos),
        }
        insertado, pendientes = guardar_sqlite(entrada, trama_raw)
        ahora = time.monotonic()
        with state_lock:
            ultimo_mqtt_ts = ahora
            if insertado and primer_pendiente_ts is None:
                primer_pendiente_ts = ahora
        if insertado:
            print(
                f"[ESP32 -> SQLite] {ts_iso} | T={entrada['field1']:.2f} C | "
                f"Est={entrada['field6']} | Pendientes: {pendientes}",
                flush=True,
            )
    except Exception as e:
        print(f"[MQTT] Error procesando trama: {e}", flush=True)


def subir_lote(motivo="ciclo"):
    filas = obtener_pendientes(MAX_LOTE)
    if not filas:
        return True

    ids = [f[0] for f in filas]
    updates = [{
        "created_at": f[1], "field1": f[2], "field2": f[3], "field3": f[4],
        "field4": f[5], "field5": f[6], "field6": f[7], "field7": f[8],
        "field8": f[9], "status": f[10]
    } for f in filas]

    try:
        resp = requests.post(
            BULK_URL,
            json={"write_api_key": WRITE_API_KEY, "updates": updates},
            timeout=15,
        )
        cuerpo = resp.text.strip()
        if resp.status_code in (200, 202) and cuerpo != "0":
            marcar_enviados(ids)
            print(
                f"[RPi -> ThingSpeak] OK (HTTP {resp.status_code}, {motivo}) | "
                f"Confirmadas {len(ids)} muestras (IDs {ids[0]}..{ids[-1]})",
                flush=True,
            )
            return True
        if resp.status_code == 401:
            print("[RPi -> ThingSpeak] ERROR 401 (API Key invalida). Revisar .env.", flush=True)
        elif resp.status_code == 429:
            print(f"[RPi -> ThingSpeak] ERROR 429 (Limite de tasa). Se reintentaran {len(ids)} muestras.", flush=True)
        elif cuerpo == "0":
            print(f"[RPi -> ThingSpeak] Rechazado (respuesta 0). Se reintentaran {len(ids)} muestras.", flush=True)
        else:
            print(f"[RPi -> ThingSpeak] ERROR HTTP {resp.status_code}: {cuerpo}", flush=True)
        return False
    except requests.Timeout:
        print(f"[RPi -> ThingSpeak] Timeout. {len(ids)} muestras seguras en SQLite.", flush=True)
        return False
    except requests.RequestException as e:
        print(f"[RPi -> ThingSpeak] Sin red ({e}). {len(ids)} muestras seguras en SQLite.", flush=True)
        return False


def main():
    global primer_pendiente_ts
    init_db()

    cliente = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    cliente.on_connect = on_connect
    cliente.on_message = on_message
    cliente.connect(MQTT_BROKER, MQTT_PORT, 60)
    cliente.loop_start()

    ultimo_envio_ts = -MIN_THINGSPEAK_SEG
    backoff_actual = INTERVALO_ENVIO_SEG
    proximo_reintento_ts = 0.0

    try:
        while True:
            time.sleep(1.0)
            ahora = time.monotonic()

            if ahora < proximo_reintento_ts:
                continue

            pendientes = contar_pendientes()
            if pendientes == 0:
                with state_lock:
                    primer_pendiente_ts = None
                continue

            with state_lock:
                if primer_pendiente_ts is None:
                    primer_pendiente_ts = ahora
                ref_primer_pendiente = primer_pendiente_ts
                ref_ultimo_mqtt = ultimo_mqtt_ts

            desde_ultimo_envio = ahora - ultimo_envio_ts
            desde_primer_pendiente = ahora - ref_primer_pendiente
            silencio_esp = (ahora - ref_ultimo_mqtt) if ref_ultimo_mqtt > 0 else ESPERA_SILENCIO_ESP_SEG

            esp_desconectada = silencio_esp >= ESPERA_SILENCIO_ESP_SEG
            lote_listo = desde_primer_pendiente >= INTERVALO_ENVIO_SEG

            if desde_ultimo_envio >= MIN_THINGSPEAK_SEG and (esp_desconectada or lote_listo):
                motivo = "ESP32 desconectada" if esp_desconectada else "lote 15s"
                ok = subir_lote(motivo=motivo)
                ultimo_envio_ts = time.monotonic()
                if ok:
                    backoff_actual = INTERVALO_ENVIO_SEG
                    proximo_reintento_ts = 0.0
                    with state_lock:
                        primer_pendiente_ts = None
                else:
                    proximo_reintento_ts = ultimo_envio_ts + backoff_actual
                    print(
                        f"[RPi -> ThingSpeak] Backoff: proximo reintento en {int(backoff_actual)} s.",
                        flush=True,
                    )
                    backoff_actual = min(backoff_actual * 2.0, MAX_BACKOFF_SEG)
    except KeyboardInterrupt:
        print("\nDeteniendo logger...", flush=True)
    finally:
        cliente.loop_stop()
        cliente.disconnect()


if __name__ == "__main__":
    main()
