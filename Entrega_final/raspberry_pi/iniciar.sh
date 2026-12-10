#!/usr/bin/env bash
set -euo pipefail

APP_DIR="$HOME/estacion_i2c/logger"
VENV_ACTIVATE="$HOME/prueba_bmp280_env/bin/activate"
LOG_DIR="$APP_DIR/logs"

mkdir -p "$LOG_DIR"

echo "=== 1. Verificando broker MQTT (Mosquitto) ==="
if ! systemctl is-active --quiet mosquitto; then
    echo "Iniciando Mosquitto..."
    sudo systemctl start mosquitto
fi
echo "Mosquitto: $(systemctl is-active mosquitto)"

echo "=== 2. Verificando entorno y archivo .env ==="
if [ ! -f "$APP_DIR/.env" ]; then
    echo "[ERROR] Falta $APP_DIR/.env con las credenciales de ThingSpeak."
    exit 1
fi
source "$VENV_ACTIVATE"

echo "=== 3. Limpiando instancias previas ==="
pkill -f "$APP_DIR/logger_nube.py" 2>/dev/null || true
pkill -f "$APP_DIR/servidor_web.py" 2>/dev/null || true
sleep 1

echo "=== 4. Iniciando logger_nube.py (MQTT -> SQLite WAL -> ThingSpeak) ==="
nohup python3 -u "$APP_DIR/logger_nube.py" > "$LOG_DIR/logger_nube.log" 2>&1 &
LOGGER_PID=$!

echo "=== 5. Iniciando servidor_web.py (Flask en puerto 5000) ==="
nohup python3 -u "$APP_DIR/servidor_web.py" > "$LOG_DIR/servidor_web.log" 2>&1 &
WEB_PID=$!

sleep 2
IP_LOCAL=$(hostname -I | awk '{print $1}')

echo ""
echo "Sistema iniciado correctamente:"
echo "  - logger_nube.py  (PID $LOGGER_PID) -> tail -f $LOG_DIR/logger_nube.log"
echo "  - servidor_web.py (PID $WEB_PID) -> tail -f $LOG_DIR/servidor_web.log"
echo "  - Panel web local: http://${IP_LOCAL}:5000"
echo "  - API JSON:        http://${IP_LOCAL}:5000/api/datos?desde_id=0"
