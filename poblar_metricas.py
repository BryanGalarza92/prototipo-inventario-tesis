# poblar_metricas.py
# Lee los CSV del experimento, calcula indicadores consolidados por escenario
# y los inserta en la tabla metricas_experimento de inventario_erp.db.
# Ejecutar una vez completado el experimento con todos los escenarios.

import csv
import sqlite3
from datetime import datetime

# ─────────────────────────────────────────────────────────────────────────────
# CONFIGURACIÓN
# ─────────────────────────────────────────────────────────────────────────────
CSV_ASYNC      = "log_transacciones.csv"
CSV_SYNC       = "log_transacciones_sincrono.csv"
BASE_DATOS_ERP = "inventario_erp.db"

ESCENARIOS = ["ESTABLE", "INESTABLE_10", "INESTABLE_30", "INESTABLE_50"]

# Estados que cuentan como entrega exitosa en el modelo async
ESTADOS_EXITOSOS_ASYNC = ["ENVIADO", "ENVIADO_FORWARD"]


# ─────────────────────────────────────────────────────────────────────────────
# UTILIDAD — Calcular latencia en milisegundos entre creación y entrega
# Devuelve None si algún timestamp está vacío o inválido
# ─────────────────────────────────────────────────────────────────────────────
def calcular_latencia_ms(timestamp_creacion, timestamp_envio):
    if not timestamp_envio or str(timestamp_envio).strip() == "":
        return None
    try:
        fmt  = "%Y-%m-%d %H:%M:%S"
        t0   = datetime.strptime(str(timestamp_creacion), fmt)
        t1   = datetime.strptime(str(timestamp_envio),    fmt)
        diff = (t1 - t0).total_seconds() * 1000   # convertir a milisegundos
        return max(diff, 0)
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# CÁLCULO — Calcular todas las métricas para un subconjunto de filas CSV
# ─────────────────────────────────────────────────────────────────────────────
def calcular_metricas(filas, arquitectura):
    total       = len(filas)
    if total == 0:
        return None

    # Contar exitosas y perdidas según arquitectura
    if arquitectura == "ASINCRONO":
        exitosas = len([f for f in filas if f["estado_final"] in ESTADOS_EXITOSOS_ASYNC])
        perdidas = 0   # async nunca pierde datos
    else:
        exitosas = len([f for f in filas if f["estado_final"] == "ENVIADO"])
        perdidas = len([f for f in filas if f["estado_final"] == "PERDIDA"])

    tasa_exito = round((exitosas / total) * 100, 2)

    # Calcular latencias solo de filas entregadas
    latencias = []
    for f in filas:
        ms = calcular_latencia_ms(f["timestamp_creacion"], f["timestamp_envio_queue"])
        if ms is not None:
            latencias.append(ms)

    latencia_promedio = round(sum(latencias) / len(latencias), 2) if latencias else 0
    latencia_maxima   = round(max(latencias), 2) if latencias else 0

    # Valor económico en riesgo — TX perdidas en modelo sincrónico
    # (cuánto dinero no llegó al ERP)
    valor_en_riesgo = 0.0
    if arquitectura == "SINCRONO":
        for f in filas:
            if f["estado_final"] == "PERDIDA":
                try:
                    valor_en_riesgo += float(f["cantidad"]) * float(f["costo_unitario"])
                except Exception:
                    pass

    # Valor económico recuperado — TX que pasaron por Store and Forward
    # (cuánto dinero se salvó gracias al patrón async)
    valor_recuperado = 0.0
    if arquitectura == "ASINCRONO":
        for f in filas:
            if f["estado_final"] == "ENVIADO_FORWARD":
                try:
                    valor_recuperado += float(f["cantidad"]) * float(f["costo_unitario"])
                except Exception:
                    pass

    return {
        "total_transacciones":        total,
        "transacciones_exitosas":     exitosas,
        "transacciones_perdidas":     perdidas,
        "tasa_exito":                 tasa_exito,
        "latencia_promedio_ms":       latencia_promedio,
        "latencia_maxima_ms":         latencia_maxima,
        "valor_economico_en_riesgo":  round(valor_en_riesgo,  2),
        "valor_economico_recuperado": round(valor_recuperado, 2),
    }


# ─────────────────────────────────────────────────────────────────────────────
# SQLITE — Insertar una fila en metricas_experimento
# ─────────────────────────────────────────────────────────────────────────────
def insertar_metrica(cursor, escenario, arquitectura, metricas):
    cursor.execute("""
        INSERT INTO metricas_experimento
        (escenario_red, arquitectura, total_transacciones, transacciones_exitosas,
         transacciones_perdidas, tasa_exito, latencia_promedio_ms, latencia_maxima_ms,
         valor_economico_en_riesgo, valor_economico_recuperado, timestamp_experimento)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        escenario,
        arquitectura,
        metricas["total_transacciones"],
        metricas["transacciones_exitosas"],
        metricas["transacciones_perdidas"],
        metricas["tasa_exito"],
        metricas["latencia_promedio_ms"],
        metricas["latencia_maxima_ms"],
        metricas["valor_economico_en_riesgo"],
        metricas["valor_economico_recuperado"],
        datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    ))


# ─────────────────────────────────────────────────────────────────────────────
# EJECUCIÓN PRINCIPAL
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("Calculando metricas del experimento...")

    # Cargar los dos CSV
    try:
        async_filas = list(csv.DictReader(open(CSV_ASYNC, encoding="utf-8")))
        print("Async CSV: " + str(len(async_filas)) + " filas")
    except Exception as e:
        print("ERROR leyendo " + CSV_ASYNC + ": " + str(e)); exit(1)

    try:
        sync_filas = list(csv.DictReader(open(CSV_SYNC, encoding="utf-8")))
        print("Sync  CSV: " + str(len(sync_filas)) + " filas")
    except Exception as e:
        print("ERROR leyendo " + CSV_SYNC + ": " + str(e)); exit(1)

    # Conectar a la base de datos ERP
    try:
        conexion = sqlite3.connect(BASE_DATOS_ERP)
        cursor   = conexion.cursor()

        # Limpiar métricas anteriores para no duplicar
        cursor.execute("DELETE FROM metricas_experimento")
        print("Tabla metricas_experimento limpiada.")

        print()
        print("Escenario        | Arq.      | TX    | Exitosas | Perdidas | Tasa   | Lat.prom | Val.riesgo  | Val.recup.")
        print("-" * 110)

        # Calcular e insertar métricas para cada escenario y arquitectura
        for escenario in ESCENARIOS:
            for arquitectura, filas_csv in [("ASINCRONO", async_filas), ("SINCRONO", sync_filas)]:
                subset = [f for f in filas_csv if f["estado_red"] == escenario]
                if not subset:
                    continue

                m = calcular_metricas(subset, arquitectura)
                insertar_metrica(cursor, escenario, arquitectura, m)

                print(
                    escenario.ljust(16) + " | " +
                    arquitectura.ljust(9) + " | " +
                    str(m["total_transacciones"]).rjust(5) + " | " +
                    str(m["transacciones_exitosas"]).rjust(8) + " | " +
                    str(m["transacciones_perdidas"]).rjust(8) + " | " +
                    str(m["tasa_exito"]).rjust(5) + "% | " +
                    str(m["latencia_promedio_ms"]).rjust(7) + "ms | " +
                    ("$" + str(m["valor_economico_en_riesgo"])).rjust(11) + " | " +
                    ("$" + str(m["valor_economico_recuperado"])).rjust(10)
                )

        conexion.commit()
        conexion.close()

        print()
        print("Metricas insertadas en metricas_experimento correctamente.")

    except Exception as e:
        print("ERROR en SQLite: " + str(e))
