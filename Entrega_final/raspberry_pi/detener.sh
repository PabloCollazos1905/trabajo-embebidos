#!/usr/bin/env bash
pkill -f "estacion_i2c/logger/logger_nube.py" 2>/dev/null || true
pkill -f "estacion_i2c/logger/servidor_web.py" 2>/dev/null || true
echo "Procesos logger_nube.py y servidor_web.py detenidos."
