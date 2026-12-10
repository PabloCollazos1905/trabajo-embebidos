import os
import sqlite3
from flask import Flask, jsonify, render_template, request

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "tostadora.db")

app = Flask(__name__, template_folder=os.path.join(BASE_DIR, "templates"))


def get_ro_conn():
    conn = sqlite3.connect(DB_PATH, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 5000;")
    conn.execute("PRAGMA query_only = ON;")
    return conn


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/datos")
def api_datos():
    desde_id = request.args.get("desde_id", default=0, type=int)
    limite = request.args.get("limite", default=200, type=int)
    desde_id = max(0, desde_id)
    limite = max(1, min(limite, 1000))

    if not os.path.exists(DB_PATH):
        return jsonify({
            "datos": [],
            "ultimo_id": desde_id,
            "total_registros": 0,
            "enviados_thingspeak": 0,
            "pendientes_thingspeak": 0,
            "estados_envio": {},
            "error": "Base de datos aun no creada"
        })

    try:
        with get_ro_conn() as conn:
            filas = conn.execute(
                """
                SELECT id, timestamp, temp_c, target_c, heater, fan, motor,
                       state, profile, remaining_s, status, enviado_ts
                FROM telemetria
                WHERE id > ?
                ORDER BY id ASC
                LIMIT ?
                """,
                (desde_id, limite),
            ).fetchall()

            total = conn.execute("SELECT COUNT(*) FROM telemetria").fetchone()[0]
            pendientes = conn.execute(
                "SELECT COUNT(*) FROM telemetria WHERE enviado_ts IS NULL"
            ).fetchone()[0]
            enviados = total - pendientes

            recientes = conn.execute(
                """
                SELECT id, enviado_ts
                FROM telemetria
                ORDER BY id DESC
                LIMIT 60
                """
            ).fetchall()

        datos = [dict(f) for f in filas]
        ultimo_id = datos[-1]["id"] if datos else desde_id
        estados_envio = {str(r["id"]): r["enviado_ts"] for r in recientes}

        return jsonify({
            "datos": datos,
            "ultimo_id": ultimo_id,
            "total_registros": total,
            "enviados_thingspeak": enviados,
            "pendientes_thingspeak": pendientes,
            "estados_envio": estados_envio,
        })
    except sqlite3.Error as e:
        return jsonify({"error": str(e)}), 500


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, threaded=True)
