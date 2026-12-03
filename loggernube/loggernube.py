import json
import time
import paho.mqtt.client as mqtt
import requests


MQTT_BROKER = "192.162.128.29"
MQTT_PORT = 1883
MQTT_TOPIC = "sensores/esp32/max6655"


THINGSPEAK_URL = "https://api.thingspeak.com/update"
WRITE_API_KEY = "metan la apykey aqui"
INTERVALO_ENVIO_SEG = 16


ultimo_dato = None




def construir_estado(datos):
    alertas = []
    if int(datos.get("emergency", 0)) == 1:
        alertas.append("EMERGENCIA")
    if int(datos.get("temp_ok", 1)) == 0:
        alertas.append("ERR_MAX6675")
    if int(datos.get("rtc_ok", 1)) == 0:
        alertas.append("ERR_RTC")
    return " | ".join(alertas) if alertas else "OK"




def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print(f"Conectado a Mosquitto local. Escuchando '{MQTT_TOPIC}'...")
        client.subscribe(MQTT_TOPIC)
    else:
        print(f"Error de conexión MQTT. Código: {reason_code}")




def on_message(client, userdata, msg):
    global ultimo_dato
    try:
        datos = json.loads(msg.payload.decode("utf-8"))
        if "temp_c" in datos:
            ultimo_dato = datos
            print(
                f"[ESP32 -> RPi] T={float(datos['temp_c']):.2f} °C | "
                f"Obj={float(datos.get('target_c', 0)):.1f} °C | "
                f"SSR={int(datos.get('heater', 0))} | "
                f"Fan={int(datos.get('fan', 0))} | "
                f"Mot={int(datos.get('motor', 0))} | "
                f"Est={int(datos.get('state', 0))} | "
                f"P={int(datos.get('profile', 0))} | "
                f"Rest={int(datos.get('remaining_s', 0))}s"
            )
    except Exception as e:
        print("Error procesando mensaje MQTT:", e)




cliente = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
cliente.on_connect = on_connect
cliente.on_message = on_message
cliente.connect(MQTT_BROKER, MQTT_PORT, 60)
cliente.loop_start()


try:
    while True:
        datos = ultimo_dato
        if datos is not None:
            payload = {
                "api_key": WRITE_API_KEY,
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
            try:
                respuesta = requests.post(
                    THINGSPEAK_URL,
                    data=payload,
                    timeout=10,
                )
                respuesta.raise_for_status()
                entry_id = respuesta.text.strip()
                if entry_id == "0":
                    print("[RPi -> ThingSpeak] Rechazado (Entry ID: 0). Revisa API Key o intervalo.")
                else:
                    print(
                        f"[RPi -> ThingSpeak] OK | Entry ID: {entry_id} | "
                        f"F1={payload['field1']:.2f} F2={payload['field2']:.1f} "
                        f"F3={payload['field3']} F4={payload['field4']} "
                        f"F5={payload['field5']} F6={payload['field6']} "
                        f"F7={payload['field7']} F8={payload['field8']} | "
                        f"Status={payload['status']}"
                    )
            except Exception as e:
                print("Error enviando a ThingSpeak:", e)
        else:
            print("Aún no se han recibido datos de la ESP32...")


        time.sleep(INTERVALO_ENVIO_SEG)
except KeyboardInterrupt:
    print("\nDeteniendo script...")
finally:
    cliente.loop_stop()
    cliente.disconnect()
