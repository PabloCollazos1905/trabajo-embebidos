# Sistema IoT de Tostadora de Cafe (ESP32 + Raspberry Pi 3 + SQLite + Web Local + ThingSpeak)

## 1. Arquitectura del Sistema

    +--------------------------------------------------+
    |                    ESP32 (FreeRTOS)              |
    |  - MAX6675 (SPI3)        - DS3231 RTC (I2C)      |
    |  - LCD 16x2 + Botones    - SSR / Motor / Fan     |
    |  - MicroSD (SPI2): tueste.csv / pendiente.csv    |
    |                    + sync.pos (Store & Forward)  |
    +-------------------------+------------------------+
                              | Wi-Fi LAN / MQTT QoS 1 (1 Hz)
                              v
    +--------------------------------------------------+
    |                 Raspberry Pi 3                   |
    |  +--------------------------------------------+  |
    |  | Broker Mosquitto (puerto 1883, LAN)        |  |
    |  +---------------------+----------------------+  |
    |                        | 127.0.0.1:1883          |
    |                        v                         |
    |  +--------------------------------------------+  |
    |  | logger_nube.py (lee credenciales de .env)  |  |
    |  | - Inserta cada trama (UNIQUE timestamp)    |  |
    |  | - Lee pendientes WHERE enviado_ts IS NULL  |  |
    |  | - Sube lotes (bulk_update.json) cada 16 s  |  |
    |  +----------+-----------------------+---------+  |
    |             |                       |            |
    |             v                       |            |
    |  +-----------------------+          |            |
    |  | SQLite: tostadora.db  |          |            |
    |  | (WAL + sync=FULL)     |          |            |
    |  +----------+------------+          |            |
    |             | Solo lectura (RO)     |            |
    |             v                       |            |
    |  +-----------------------+          |            |
    |  | servidor_web.py       |          |            |
    |  | Flask (:5000)         |          |            |
    |  | GET /                 |          |            |
    |  | GET /api/datos        |          |            |
    |  +----------+------------+          |            |
    +-------------|-----------------------|------------+
                  | LAN (100% offline)    | HTTPS POST (cada 16 s)
                  v                       v
      +-----------------------+  +---------------------+
      | Navegador en PC/Movil |  | ThingSpeak Cloud    |
      | http://<IP_PI>:5000   |  | bulk_update.json    |
      +-----------------------+  +---------------------+

## 2. Estrategia de Persistencia y Tolerancia a Fallos

- Nivel ESP32 (corte de Wi-Fi o apagado de Raspberry Pi): vTaskSDLogger guarda el historico en /sdcard/tueste.csv. Si falla la confirmacion MQTT QoS 1 (PUBACK), encola en /sdcard/pendiente.csv con puntero /sdcard/sync.pos y reenvia en orden cronologico al reconectar.
- Nivel Raspberry Pi (corte de Internet o apagado de RPi): logger_nube.py guarda cada trama en tostadora.db con PRAGMA journal_mode=WAL, PRAGMA synchronous=FULL y restriccion UNIQUE(timestamp). La cola de subida persiste en SQLite mediante la columna enviado_ts (nunca solo en RAM).
- Publicacion a ThingSpeak: Cada 16 s se suben lotes de hasta 960 registros pendientes usando bulk_update.json con el created_at del RTC DS3231. Solo se marca enviado_ts tras HTTP 200/202; ante 401, 429, rechazos o timeout, los registros quedan pendientes para reintento con backoff.
- Servidor Web Local: servidor_web.py (Flask) lee tostadora.db en modo solo lectura con consultas parametrizadas (GET /api/datos?desde_id=N). La interfaz templates/index.html opera 100 % offline y muestra el contador de pendientes hacia ThingSpeak.

## 3. Archivos en la Raspberry Pi (~/estacion_i2c/logger/)

- .env: Credenciales externas (MQTT y ThingSpeak) con permisos 600 (excluido de Git; ver raspberry_pi/.env.example).
- logger_nube.py: Suscriptor MQTT, escritor SQLite WAL y sincronizador ThingSpeak.
- servidor_web.py: Servidor Flask local y API JSON (/api/datos?desde_id=N).
- templates/index.html: Panel web en vivo 100 % local.
- tostadora.db: Base de datos SQLite (tabla telemetria).
- iniciar.sh / detener.sh: Scripts reproducibles de arranque y parada.

## 4. Procedimiento de Arranque Reproducible (tras apagado)

### Opcion A - Arranque rapido con script

    cd ~/estacion_i2c/logger
    ./iniciar.sh

Ver logs en vivo:

    tail -f ~/estacion_i2c/logger/logs/logger_nube.log

Detener ambos servicios:

    ~/estacion_i2c/logger/detener.sh

### Opcion B - Arranque manual paso a paso (en orden)

1. Iniciar o verificar Mosquitto:

    sudo systemctl start mosquitto
    sudo systemctl status mosquitto --no-pager

2. Terminal 1 - Activar entorno virtual e iniciar logger_nube.py:

    source ~/prueba_bmp280_env/bin/activate
    cd ~/estacion_i2c/logger
    python3 logger_nube.py

3. Terminal 2 - Activar entorno virtual e iniciar servidor_web.py:

    source ~/prueba_bmp280_env/bin/activate
    cd ~/estacion_i2c/logger
    python3 servidor_web.py

4. Obtener IP de la Raspberry Pi y abrir en el navegador (http://<IP_PI>:5000):

    hostname -I

## 5. Comandos de Verificacion en Sustentacion

Integridad de SQLite, modo WAL y conteos:

    python3 -c "import sqlite3, os; c=sqlite3.connect(os.path.expanduser('~/estacion_i2c/logger/tostadora.db')); print('Integridad:', c.execute('PRAGMA integrity_check;').fetchone()[0]); print('Journal:', c.execute('PRAGMA journal_mode;').fetchone()[0]); print('Total:', c.execute('SELECT COUNT(*) FROM telemetria').fetchone()[0]); print('Enviados:', c.execute('SELECT COUNT(*) FROM telemetria WHERE enviado_ts IS NOT NULL').fetchone()[0]); print('Pendientes:', c.execute('SELECT COUNT(*) FROM telemetria WHERE enviado_ts IS NULL').fetchone()[0])"

Probar API JSON:

    curl -s "http://127.0.0.1:5000/api/datos?desde_id=0&limite=5"

Ver tramas MQTT en vivo:

    mosquitto_sub -h localhost -t "#" -v

## 6. Dependencias (requirements.txt)

Instalacion en un entorno virtual limpio de Python 3:

    python3 -m venv ~/prueba_bmp280_env
    source ~/prueba_bmp280_env/bin/activate
    pip install -r ~/estacion_i2c/logger/requirements.txt

Dependencias principales declaradas en requirements.txt:
- Flask (servidor web local y endpoint JSON /api/datos?desde_id=N)
- paho-mqtt (suscriptor MQTT QoS 1 hacia Mosquitto)
- requests (cliente HTTPS REST hacia ThingSpeak bulk_update.json)

## 7. Esquema de la Base de Datos SQLite (tostadora.db)

Configuracion de integridad y concurrencia:
- PRAGMA journal_mode = WAL (permite lecturas simultaneas de Flask sin bloquear al suscriptor)
- PRAGMA synchronous = FULL (protege la base ante cortes abruptos de energia)
- PRAGMA busy_timeout = 5000

Esquema SQL:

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
    );

    CREATE INDEX IF NOT EXISTS idx_telemetria_pendientes
    ON telemetria (id) WHERE enviado_ts IS NULL;

Columnas clave de persistencia:
- timestamp (UNIQUE): marca de tiempo ISO 8601 tomada del RTC DS3231 de la ESP32; impide duplicados con INSERT OR IGNORE.
- enviado_ts: permanece NULL mientras el registro esta pendiente; se actualiza solo tras recibir HTTP 200/202 de ThingSpeak.

## 8. Resultados de Pruebas de Continuidad (I1)

Ensayos ejecutados sobre la red local Wi-Fi con muestreo de 1 Hz (ESP32 + DS3231) y sincronizacion por lotes cada 16 s hacia ThingSpeak:

| Caso de prueba | Duracion del corte | Registros SQLite (`COUNT(*)`) | Registros ThingSpeak (`Entries`) | Duplicados | Tiempo de puesta al dia | Integridad SQLite (`PRAGMA integrity_check`) | Observaciones reales de la prueba |
| --- | :---: | :---: | :---: | :---: | :---: | :---: | --- |
| P2 - Corte de Internet (LAN activa) | 5 min 12 s | 378 | 378 | 0 | 43 s | ok (wal) | La pagina local siguio actualizando en LAN mientras el contador de pendientes subio hasta 312. Al volver Internet, el backoff completo el ciclo activo y subio el lote por bulk_update.json (HTTP 202); por congestion en la red Wi-Fi los puntos tardaron ~6 s adicionales en reflejarse en la grafica de ThingSpeak. |
| P3 - Desconexion abrupta de la Raspberry Pi | 5 min 04 s | 369 | 369 | 0 | 1 min 07 s (4 ciclos) | ok (wal) | La ESP32 continuo operando y respaldo en /sdcard/pendiente.csv + sync.pos. Tras energizar la RPi y ejecutar ./iniciar.sh, el drenado por MQTT QoS 1 y la subida a ThingSpeak tomaron 4 ciclos de sincronizacion; se noto un retardo extra de ~5 s por carga de red al aparecer el ultimo bloque en ThingSpeak, conservando los created_at del DS3231. |
| W3 - Caida del servidor web local | 15 s | N/A | N/A | 0 | 2 s tras relanzar | ok (wal) | Al detener servidor_web.py, la interfaz mostro "Sin conexion al servidor local" sin errores en la consola del navegador; al relanzar se recupero sola sin recargar la pagina. |
| T3 - Auditoria de fidelidad (5 registros al azar) | - | 5 / 5 coinciden | 5 / 5 coinciden | 0 | - | ok (wal) | Comparacion de 5 filas aleatorias de tostadora.db contra feeds.csv de ThingSpeak: valores identicos y timestamps consistentes (UTC = hora local + 5 h). |
