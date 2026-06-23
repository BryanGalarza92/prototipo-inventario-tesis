# generar_graficos.py
# Lee los CSV de ambos modelos (async y sincrónico) y genera gráficas comparativas
# en la carpeta resultados/ para incluir en la tesis.
#
# Gráficas generadas:
#   01 — Tasa de entrega exitosa por escenario de red (Async vs Sync)
#   02 — Transacciones PERDIDAS en modelo sincrónico por escenario
#   03 — Latencia promedio de entrega por escenario (Async vs Sync)
#   04 — Tabla resumen con todos los números del experimento
#
# Ejecutar DESPUÉS de completar los 4 escenarios con Clumsy.
# También funciona con datos parciales (solo algunos escenarios).

import os
from datetime import datetime

import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import pandas as pd

# ─────────────────────────────────────────────────────────────────────────────
# CONFIGURACIÓN
# ─────────────────────────────────────────────────────────────────────────────

CSV_ASYNC   = "log_transacciones.csv"           # Store and Forward
CSV_SYNC    = "log_transacciones_sincrono.csv"  # Modelo sincrónico
CARPETA     = "resultados"                       # Carpeta de salida

# Orden fijo de escenarios para que las gráficas siempre queden consistentes
ORDEN_ESCENARIOS = ["ESTABLE", "INESTABLE_10", "INESTABLE_30", "INESTABLE_50"]

# Etiquetas legibles para los ejes de las gráficas
ETIQUETAS_ESCENARIOS = {
    "ESTABLE":       "Estable\n(0% pérdida)",
    "INESTABLE_10":  "Inestable\n(10% pérdida)",
    "INESTABLE_30":  "Inestable\n(30% pérdida)",
    "INESTABLE_50":  "Inestable\n(50% pérdida)"
}

# Colores para los dos modelos — consistentes en todas las gráficas
COLOR_ASYNC = "#2196F3"   # azul — Store and Forward
COLOR_SYNC  = "#F44336"   # rojo — Sincrónico


# ─────────────────────────────────────────────────────────────────────────────
# CARPETA — Crear resultados/ si no existe
# ─────────────────────────────────────────────────────────────────────────────
def crear_carpeta_resultados():
    if not os.path.exists(CARPETA):
        os.makedirs(CARPETA)
        print("Carpeta creada: " + CARPETA + "/")


# ─────────────────────────────────────────────────────────────────────────────
# DATOS — Cargar los CSV en DataFrames de pandas
# Devuelve (df_async, df_sync) o (None, None) si hay error
# ─────────────────────────────────────────────────────────────────────────────
def cargar_datos():
    df_async = None
    df_sync  = None

    # Cargar modelo Store and Forward
    try:
        df_async = pd.read_csv(CSV_ASYNC, encoding="utf-8")
        print("CSV async cargado: " + str(len(df_async)) + " filas — " + CSV_ASYNC)
    except FileNotFoundError:
        print("AVISO: No se encontró " + CSV_ASYNC + " — ejecuta app_movil.py primero.")
    except Exception as error:
        print("ERROR al leer " + CSV_ASYNC + ": " + str(error))

    # Cargar modelo sincrónico
    try:
        df_sync = pd.read_csv(CSV_SYNC, encoding="utf-8")
        print("CSV sync  cargado: " + str(len(df_sync)) + " filas — " + CSV_SYNC)
    except FileNotFoundError:
        print("AVISO: No se encontró " + CSV_SYNC + " — ejecuta app_movil_sincrono.py primero.")
    except Exception as error:
        print("ERROR al leer " + CSV_SYNC + ": " + str(error))

    return df_async, df_sync


# ─────────────────────────────────────────────────────────────────────────────
# MÉTRICAS — Calcular latencia en segundos para cada fila
# Solo aplica a filas con timestamp_envio_queue (no PENDIENTE ni PERDIDA)
# ─────────────────────────────────────────────────────────────────────────────
def calcular_latencia(df):
    latencias = []
    for _, fila in df.iterrows():
        envio = fila["timestamp_envio_queue"]
        # Saltar filas sin timestamp de envío (PENDIENTE o PERDIDA)
        if pd.isna(envio) or str(envio).strip() == "":
            latencias.append(None)
            continue
        try:
            t_creacion = datetime.strptime(str(fila["timestamp_creacion"]), "%Y-%m-%d %H:%M:%S")
            t_envio    = datetime.strptime(str(envio), "%Y-%m-%d %H:%M:%S")
            segundos   = (t_envio - t_creacion).total_seconds()
            latencias.append(max(segundos, 0))   # evitar negativos por diferencia de relojes
        except Exception:
            latencias.append(None)
    df = df.copy()
    df["latencia_segundos"] = latencias
    return df


# ─────────────────────────────────────────────────────────────────────────────
# MÉTRICAS — Calcular tasa de entrega y pérdida por escenario
# Devuelve un dict con los datos listos para graficar
# ─────────────────────────────────────────────────────────────────────────────
def calcular_tasas(df, nombre_modelo):
    resumen = {}
    for escenario in ORDEN_ESCENARIOS:
        subset = df[df["estado_red"] == escenario]
        total  = len(subset)
        if total == 0:
            continue  # escenario aún no ejecutado

        # Contar cada estado final
        enviadas         = len(subset[subset["estado_final"] == "ENVIADO"])
        perdidas         = len(subset[subset["estado_final"] == "PERDIDA"])
        pendientes       = len(subset[subset["estado_final"] == "PENDIENTE"])
        enviado_forward  = len(subset[subset["estado_final"] == "ENVIADO_FORWARD"])

        # Total de transacciones ÚNICAS: excluir filas ENVIADO_FORWARD porque son
        # la misma transacción que ya aparece como PENDIENTE — no son TX nuevas
        total_unico = enviadas + pendientes + perdidas

        # Transacciones entregadas = directas + las que pasaron por FORWARD
        entregadas_total = enviadas + enviado_forward

        # Pendientes reales = PENDIENTE que aún no tienen su FORWARD correspondiente
        pendientes_reales = max(0, pendientes - enviado_forward)

        resumen[escenario] = {
            "total":            total_unico,
            "enviadas":         enviadas,
            "perdidas":         perdidas,
            "pendientes":       pendientes_reales,
            "enviado_forward":  enviado_forward,
            "entregadas_total": entregadas_total,
            "tasa_entrega":     round((entregadas_total / total_unico) * 100, 1) if total_unico > 0 else 0,
            "tasa_perdida":     round((perdidas / total_unico) * 100, 1) if total_unico > 0 else 0,
        }

    print("Resumen " + nombre_modelo + ":")
    for esc, datos in resumen.items():
        print("  " + esc + ": entregadas=" + str(datos["tasa_entrega"]) +
              "% | perdidas=" + str(datos["tasa_perdida"]) + "%")
    return resumen


# ─────────────────────────────────────────────────────────────────────────────
# GRÁFICA 1 — Tasa de entrega exitosa: Store and Forward vs Sincrónico
# La gráfica más importante de la tesis
# ─────────────────────────────────────────────────────────────────────────────
def grafica_tasa_entrega(resumen_async, resumen_sync):
    # Tomar solo los escenarios que tienen datos en ambos modelos
    escenarios_comunes = [e for e in ORDEN_ESCENARIOS if e in resumen_async or e in resumen_sync]
    if not escenarios_comunes:
        print("AVISO: Sin datos suficientes para gráfica 1.")
        return

    etiquetas      = [ETIQUETAS_ESCENARIOS[e] for e in escenarios_comunes]
    tasas_async    = [resumen_async.get(e, {}).get("tasa_entrega", 0) for e in escenarios_comunes]
    tasas_sync     = [resumen_sync.get(e, {}).get("tasa_entrega", 0)  for e in escenarios_comunes]

    x      = range(len(escenarios_comunes))
    ancho  = 0.35   # ancho de cada barra

    fig, ax = plt.subplots(figsize=(10, 6))

    # Barras del modelo async (desplazadas a la izquierda)
    barras_async = ax.bar([i - ancho/2 for i in x], tasas_async, ancho,
                          label="Store and Forward (Asíncrono)",
                          color=COLOR_ASYNC, edgecolor="white", linewidth=0.5)

    # Barras del modelo sync (desplazadas a la derecha)
    barras_sync  = ax.bar([i + ancho/2 for i in x], tasas_sync, ancho,
                          label="Modelo Sincrónico",
                          color=COLOR_SYNC, edgecolor="white", linewidth=0.5)

    # Etiqueta de porcentaje sobre cada barra
    for barra in barras_async:
        altura = barra.get_height()
        ax.text(barra.get_x() + barra.get_width() / 2, altura + 0.5,
                str(altura) + "%", ha="center", va="bottom", fontsize=9, fontweight="bold")

    for barra in barras_sync:
        altura = barra.get_height()
        ax.text(barra.get_x() + barra.get_width() / 2, altura + 0.5,
                str(altura) + "%", ha="center", va="bottom", fontsize=9, fontweight="bold")

    ax.set_xlabel("Escenario de Red (Clumsy)", fontsize=11)
    ax.set_ylabel("Tasa de entrega exitosa (%)", fontsize=11)
    ax.set_title("Tasa de Entrega Exitosa por Escenario de Red\nStore and Forward vs Modelo Sincrónico",
                 fontsize=13, fontweight="bold")
    ax.set_xticks(list(x))
    ax.set_xticklabels(etiquetas, fontsize=10)
    ax.set_ylim(0, 115)
    ax.yaxis.set_major_formatter(mticker.FormatStrFormatter("%.0f%%"))
    ax.legend(fontsize=10)
    ax.grid(axis="y", linestyle="--", alpha=0.5)

    plt.tight_layout()
    ruta = os.path.join(CARPETA, "grafica_01_tasa_entrega.png")
    plt.savefig(ruta, dpi=150)
    plt.close()
    print("Guardada: " + ruta)


# ─────────────────────────────────────────────────────────────────────────────
# GRÁFICA 2 — Transacciones PERDIDAS en el modelo sincrónico por escenario
# Cuantifica el costo de no tener Store and Forward
# ─────────────────────────────────────────────────────────────────────────────
def grafica_transacciones_perdidas(resumen_async, resumen_sync):
    escenarios = [e for e in ORDEN_ESCENARIOS if e in resumen_sync]
    if not escenarios:
        print("AVISO: Sin datos para gráfica 2.")
        return

    etiquetas     = [ETIQUETAS_ESCENARIOS[e] for e in escenarios]
    perdidas_sync = [resumen_sync[e]["perdidas"] for e in escenarios]
    # Async no pierde nada — las que están PENDIENTE se recuperarán con FORWARD
    perdidas_async = [0 for _ in escenarios]

    x     = range(len(escenarios))
    ancho = 0.35

    fig, ax = plt.subplots(figsize=(10, 6))

    barras_async = ax.bar([i - ancho/2 for i in x], perdidas_async, ancho,
                          label="Store and Forward (Asíncrono)",
                          color=COLOR_ASYNC, edgecolor="white")

    barras_sync  = ax.bar([i + ancho/2 for i in x], perdidas_sync, ancho,
                          label="Modelo Sincrónico",
                          color=COLOR_SYNC, edgecolor="white")

    # Etiqueta de cantidad sobre barras
    for barra in barras_sync:
        altura = barra.get_height()
        if altura > 0:
            ax.text(barra.get_x() + barra.get_width() / 2, altura + 0.3,
                    str(int(altura)) + " TX", ha="center", va="bottom",
                    fontsize=9, fontweight="bold", color=COLOR_SYNC)

    ax.text(list(x)[0] - ancho/2, 1, "0 TX", ha="center", va="bottom",
            fontsize=9, fontweight="bold", color=COLOR_ASYNC)

    ax.set_xlabel("Escenario de Red (Clumsy)", fontsize=11)
    ax.set_ylabel("Transacciones perdidas (cantidad)", fontsize=11)
    ax.set_title("Transacciones Perdidas por Escenario de Red\nStore and Forward vs Modelo Sincrónico",
                 fontsize=13, fontweight="bold")
    ax.set_xticks(list(x))
    ax.set_xticklabels(etiquetas, fontsize=10)
    ax.legend(fontsize=10)
    ax.grid(axis="y", linestyle="--", alpha=0.5)

    plt.tight_layout()
    ruta = os.path.join(CARPETA, "grafica_02_transacciones_perdidas.png")
    plt.savefig(ruta, dpi=150)
    plt.close()
    print("Guardada: " + ruta)


# ─────────────────────────────────────────────────────────────────────────────
# GRÁFICA 3 — Latencia promedio de entrega por escenario
# Muestra el tradeoff: async llega siempre pero puede tardar más (FORWARD)
# ─────────────────────────────────────────────────────────────────────────────
def grafica_latencia(df_async, df_sync):
    escenarios_async = []
    latencias_async  = []
    escenarios_sync  = []
    latencias_sync   = []

    for escenario in ORDEN_ESCENARIOS:
        # Async: promedio de latencia de filas ENVIADO + ENVIADO_FORWARD
        subset_a = df_async[
            (df_async["estado_red"] == escenario) &
            (df_async["latencia_segundos"].notna())
        ]
        if len(subset_a) > 0:
            escenarios_async.append(escenario)
            latencias_async.append(round(subset_a["latencia_segundos"].mean(), 2))

        # Sync: promedio de latencia solo de filas ENVIADO (las PERDIDA no tienen timestamp)
        subset_s = df_sync[
            (df_sync["estado_red"] == escenario) &
            (df_sync["latencia_segundos"].notna())
        ]
        if len(subset_s) > 0:
            escenarios_sync.append(escenario)
            latencias_sync.append(round(subset_s["latencia_segundos"].mean(), 2))

    if not escenarios_async and not escenarios_sync:
        print("AVISO: Sin datos de latencia para gráfica 3.")
        return

    fig, ax = plt.subplots(figsize=(10, 6))

    if escenarios_async:
        etiq_a = [ETIQUETAS_ESCENARIOS[e] for e in escenarios_async]
        ax.plot(etiq_a, latencias_async, marker="o", linewidth=2,
                label="Store and Forward (Asíncrono)", color=COLOR_ASYNC)
        for i, val in enumerate(latencias_async):
            ax.annotate(str(val) + "s", (etiq_a[i], val),
                        textcoords="offset points", xytext=(0, 8), ha="center", fontsize=9)

    if escenarios_sync:
        etiq_s = [ETIQUETAS_ESCENARIOS[e] for e in escenarios_sync]
        ax.plot(etiq_s, latencias_sync, marker="s", linewidth=2,
                label="Modelo Sincrónico", color=COLOR_SYNC, linestyle="--")
        for i, val in enumerate(latencias_sync):
            ax.annotate(str(val) + "s", (etiq_s[i], val),
                        textcoords="offset points", xytext=(0, -14), ha="center", fontsize=9)

    ax.set_xlabel("Escenario de Red (Clumsy)", fontsize=11)
    ax.set_ylabel("Latencia promedio de entrega (segundos)", fontsize=11)
    ax.set_title("Latencia Promedio de Entrega por Escenario de Red\n(solo transacciones entregadas exitosamente)",
                 fontsize=13, fontweight="bold")
    ax.legend(fontsize=10)
    ax.grid(linestyle="--", alpha=0.5)

    plt.tight_layout()
    ruta = os.path.join(CARPETA, "grafica_03_latencia_promedio.png")
    plt.savefig(ruta, dpi=150)
    plt.close()
    print("Guardada: " + ruta)


# ─────────────────────────────────────────────────────────────────────────────
# GRÁFICA 4 — Tabla resumen con todos los números del experimento
# Lista para copiar directamente al capítulo de resultados de la tesis
# ─────────────────────────────────────────────────────────────────────────────
def grafica_tabla_resumen(resumen_async, resumen_sync):
    filas = []
    for escenario in ORDEN_ESCENARIOS:
        datos_a = resumen_async.get(escenario, {})
        datos_s = resumen_sync.get(escenario, {})

        if not datos_a and not datos_s:
            continue  # escenario sin datos todavía

        fila = [
            escenario.replace("_", " "),
            # Async
            str(datos_a.get("total", "-")),
            str(datos_a.get("entregadas_total", "-")),
            str(datos_a.get("enviado_forward", "-")),
            str(datos_a.get("tasa_entrega", "-")) + "%",
            # Sync
            str(datos_s.get("total", "-")),
            str(datos_s.get("enviadas", "-")),
            str(datos_s.get("perdidas", "-")),
            str(datos_s.get("tasa_entrega", "-")) + "%",
        ]
        filas.append(fila)

    if not filas:
        print("AVISO: Sin datos para la tabla resumen.")
        return

    encabezados = [
        "Escenario",
        "A: Total", "A: Entregadas", "A: Via FORWARD", "A: Tasa",
        "S: Total", "S: Enviadas",   "S: Perdidas",    "S: Tasa"
    ]

    fig, ax = plt.subplots(figsize=(14, len(filas) * 1.2 + 2.5))
    ax.axis("off")

    tabla = ax.table(
        cellText=filas,
        colLabels=encabezados,
        cellLoc="center",
        loc="center"
    )
    tabla.auto_set_font_size(False)
    tabla.set_fontsize(9)
    tabla.scale(1, 1.8)

    # Colorear encabezados
    for col in range(len(encabezados)):
        tabla[0, col].set_facecolor("#37474F")
        tabla[0, col].set_text_props(color="white", fontweight="bold")

    # Colorear filas alternadas para legibilidad
    for fila_idx in range(1, len(filas) + 1):
        color_fila = "#ECEFF1" if fila_idx % 2 == 0 else "white"
        for col in range(len(encabezados)):
            tabla[fila_idx, col].set_facecolor(color_fila)
            # Colorear la columna de PERDIDAS en rojo suave
            if col == 7:
                valor = filas[fila_idx - 1][7]
                if valor not in ["-", "0"]:
                    tabla[fila_idx, col].set_facecolor("#FFCDD2")

    ax.set_title(
        "Tabla Resumen del Experimento\n"
        "A = Store and Forward (Asíncrono)  |  S = Modelo Sincrónico",
        fontsize=12, fontweight="bold", pad=20
    )

    plt.tight_layout()
    ruta = os.path.join(CARPETA, "grafica_04_tabla_resumen.png")
    plt.savefig(ruta, dpi=150, bbox_inches="tight")
    plt.close()
    print("Guardada: " + ruta)


# ─────────────────────────────────────────────────────────────────────────────
# EJECUCIÓN PRINCIPAL
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("\nGenerando gráficas comparativas del experimento...")
    print("=" * 60)

    # Preparar carpeta de salida
    crear_carpeta_resultados()

    # Cargar los datos de ambos modelos
    df_async, df_sync = cargar_datos()

    if df_async is None and df_sync is None:
        print("\nERROR: No hay datos disponibles. Ejecuta los experimentos primero.")
        exit(1)

    print("=" * 60)

    # Calcular latencias en ambos DataFrames
    if df_async is not None:
        df_async = calcular_latencia(df_async)
        resumen_async = calcular_tasas(df_async, "Store and Forward")
    else:
        resumen_async = {}

    if df_sync is not None:
        df_sync  = calcular_latencia(df_sync)
        resumen_sync  = calcular_tasas(df_sync, "Sincrónico")
    else:
        resumen_sync = {}

    print("=" * 60)

    # Generar las 4 gráficas
    grafica_tasa_entrega(resumen_async, resumen_sync)
    grafica_transacciones_perdidas(resumen_async, resumen_sync)

    if df_async is not None and df_sync is not None:
        grafica_latencia(df_async, df_sync)
    else:
        print("AVISO: Gráfica 3 requiere ambos CSV.")

    grafica_tabla_resumen(resumen_async, resumen_sync)

    print("=" * 60)
    print("Listo. Revisa la carpeta: " + CARPETA + "/")
    print("=" * 60 + "\n")
