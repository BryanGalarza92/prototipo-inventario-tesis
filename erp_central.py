# erp_central.py
# Simula el sistema ERP central de la empresa retail ecuatoriana.
# Escucha la cola RabbitMQ 'inventario_queue', procesa cada transacción recibida,
# actualiza el stock en inventario_erp.db y registra el historial completo.
# Corre continuamente hasta que el operador presione Ctrl+C.

import json
import sqlite3
import time
from datetime import datetime

import pika
import pika.exceptions

# ─────────────────────────────────────────────────────────────────────────────
# CONFIGURACIÓN — Debe coincidir con los valores en app_movil.py
# ─────────────────────────────────────────────────────────────────────────────

RABBITMQ_HOST    = "localhost"
RABBITMQ_PUERTO  = 5672
RABBITMQ_USUARIO = "guest"
RABBITMQ_CLAVE   = "guest"
RABBITMQ_COLA    = "inventario_queue"

BASE_DATOS_ERP   = "inventario_erp.db"

# Movimientos que SUMAN stock al inventario central
MOVIMIENTOS_SUMA = ["ENTRADA", "TRASPASO_ENTRADA", "AJUSTE_POSITIVO", "NOTA_CREDITO"]

# Movimientos que RESTAN stock al inventario central
MOVIMIENTOS_RESTA = ["SALIDA", "TRASPASO_SALIDA", "AJUSTE_NEGATIVO", "RESERVA"]

# Contador global de mensajes procesados en esta sesión
total_recibidos = 0


# ─────────────────────────────────────────────────────────────────────────────
# SQLITE — Crear las tablas del ERP si no existen
# Tabla 'inventario': stock actual por sucursal y producto
# Tabla 'historial': registro de todas las transacciones recibidas
# ─────────────────────────────────────────────────────────────────────────────
def inicializar_sqlite_erp():
    try:
        conexion = sqlite3.connect(BASE_DATOS_ERP)
        cursor = conexion.cursor()

        # Tabla de stock actual — una fila por combinación sucursal+producto
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS inventario (
                sucursal              TEXT NOT NULL,
                producto_codigo       TEXT NOT NULL,
                producto_nombre       TEXT NOT NULL,
                stock_actual          INTEGER DEFAULT 0,
                ultima_actualizacion  TEXT,
                PRIMARY KEY (sucursal, producto_codigo)
            )
        """)

        # Tabla de historial — cada transacción recibida queda aquí
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS historial_transacciones (
                id                  TEXT PRIMARY KEY,
                sucursal            TEXT NOT NULL,
                producto_codigo     TEXT NOT NULL,
                producto_nombre     TEXT NOT NULL,
                codigo_barras       TEXT NOT NULL,
                tipo_movimiento     TEXT NOT NULL,
                cantidad            INTEGER NOT NULL,
                costo_unitario      REAL NOT NULL,
                estado_red          TEXT NOT NULL,
                timestamp_creacion  TEXT NOT NULL,
                timestamp_recibido  TEXT NOT NULL
            )
        """)

        # ── Tabla 1: catálogo de productos con stock mínimo/máximo y unidad de medida ──
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS productos (
                producto_codigo  TEXT PRIMARY KEY,
                producto_nombre  TEXT NOT NULL,
                codigo_barras    TEXT UNIQUE NOT NULL,
                categoria        TEXT NOT NULL,
                costo_unitario   REAL NOT NULL,
                unidad_medida    TEXT NOT NULL,
                stock_minimo     INTEGER DEFAULT 5,
                stock_maximo     INTEGER DEFAULT 100,
                activo           INTEGER DEFAULT 1
            )
        """)

        # ── Tabla 2: catálogo de sucursales con datos geográficos y conectividad ──
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS sucursales (
                sucursal_codigo       TEXT PRIMARY KEY,
                sucursal_nombre       TEXT NOT NULL,
                zona_geografica       TEXT NOT NULL,
                tipo_sucursal         TEXT NOT NULL,
                conectividad_promedio TEXT NOT NULL
            )
        """)

        # ── Tabla 3: métricas consolidadas por escenario y arquitectura ──
        # Se llena al finalizar cada escenario del experimento
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS metricas_experimento (
                id                          INTEGER PRIMARY KEY AUTOINCREMENT,
                escenario_red               TEXT NOT NULL,
                arquitectura                TEXT NOT NULL,
                total_transacciones         INTEGER,
                transacciones_exitosas      INTEGER,
                transacciones_perdidas      INTEGER,
                tasa_exito                  REAL,
                latencia_promedio_ms        REAL,
                latencia_maxima_ms          REAL,
                valor_economico_en_riesgo   REAL,
                valor_economico_recuperado  REAL,
                timestamp_experimento       TEXT
            )
        """)

        # ── Tabla 4: trazabilidad completa del ciclo Store and Forward ──
        # Registra cada etapa: creación → SQLite → queue → confirmación ERP
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS log_sincronizacion (
                id                         INTEGER PRIMARY KEY AUTOINCREMENT,
                transaction_id             TEXT,
                sucursal                   TEXT,
                producto_codigo            TEXT,
                timestamp_creacion         TEXT,
                timestamp_almacenado_sqlite TEXT,
                timestamp_enviado_queue    TEXT,
                timestamp_confirmado_erp   TEXT,
                tiempo_espera_segundos     REAL,
                intentos_reenvio           INTEGER DEFAULT 0,
                resultado                  TEXT
            )
        """)

        conexion.commit()

        # Migrar columnas nuevas en historial_transacciones (operación segura e idempotente)
        migrar_columnas_historial(conexion)

        conexion.close()
        print("Base de datos ERP lista: " + BASE_DATOS_ERP)
    except Exception as error:
        print("ERROR al inicializar inventario_erp.db: " + str(error))


# ─────────────────────────────────────────────────────────────────────────────
# SQLITE — Agregar columnas nuevas a historial_transacciones si aún no existen
# Se usa PRAGMA table_info para verificar antes de ALTER TABLE (SQLite no tiene
# ALTER TABLE IF NOT EXISTS, por eso verificamos manualmente)
# ─────────────────────────────────────────────────────────────────────────────
def migrar_columnas_historial(conexion):
    try:
        cursor = conexion.cursor()

        # Obtener lista de columnas actuales de la tabla
        cursor.execute("PRAGMA table_info(historial_transacciones)")
        columnas_actuales = [fila[1] for fila in cursor.fetchall()]

        # Columnas nuevas a agregar: (nombre_columna, tipo_sql)
        columnas_nuevas = [
            ("latencia_ms",                    "REAL"),
            ("valor_economico_transaccion",    "REAL"),
            ("arquitectura",                   "TEXT"),
            ("tiempo_reconciliacion_segundos", "REAL"),
        ]

        # Agregar solo las que aún no existen
        for nombre, tipo in columnas_nuevas:
            if nombre not in columnas_actuales:
                cursor.execute(
                    "ALTER TABLE historial_transacciones ADD COLUMN " + nombre + " " + tipo
                )
                print("  Columna nueva: historial_transacciones." + nombre)

        conexion.commit()
    except Exception as error:
        print("ERROR al migrar columnas de historial_transacciones: " + str(error))


# ─────────────────────────────────────────────────────────────────────────────
# SQLITE — Actualizar el stock según el tipo de movimiento recibido
# Si la combinación sucursal+producto no existe, la crea con stock inicial 0
# ─────────────────────────────────────────────────────────────────────────────
def actualizar_stock(transaccion):
    try:
        conexion = sqlite3.connect(BASE_DATOS_ERP)
        cursor = conexion.cursor()

        sucursal        = transaccion["sucursal"]
        producto_codigo = transaccion["producto_codigo"]
        producto_nombre = transaccion["producto_nombre"]
        tipo            = transaccion["tipo_movimiento"]
        cantidad        = int(transaccion["cantidad"])
        ahora           = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # Insertar registro si no existe para esta sucursal y producto
        cursor.execute("""
            INSERT OR IGNORE INTO inventario
            (sucursal, producto_codigo, producto_nombre, stock_actual, ultima_actualizacion)
            VALUES (?, ?, ?, 0, ?)
        """, (sucursal, producto_codigo, producto_nombre, ahora))

        # Determinar si el movimiento suma o resta al stock
        if tipo in MOVIMIENTOS_SUMA:
            cursor.execute("""
                UPDATE inventario
                SET stock_actual = stock_actual + ?,
                    ultima_actualizacion = ?
                WHERE sucursal = ? AND producto_codigo = ?
            """, (cantidad, ahora, sucursal, producto_codigo))

        elif tipo in MOVIMIENTOS_RESTA:
            cursor.execute("""
                UPDATE inventario
                SET stock_actual = stock_actual - ?,
                    ultima_actualizacion = ?
                WHERE sucursal = ? AND producto_codigo = ?
            """, (cantidad, ahora, sucursal, producto_codigo))

        conexion.commit()
        conexion.close()
    except Exception as error:
        print("ERROR al actualizar stock en ERP: " + str(error))


# ─────────────────────────────────────────────────────────────────────────────
# SQLITE — Guardar la transacción en el historial del ERP
# ─────────────────────────────────────────────────────────────────────────────
def guardar_en_historial(transaccion):
    try:
        conexion = sqlite3.connect(BASE_DATOS_ERP)
        cursor = conexion.cursor()
        cursor.execute("""
            INSERT OR IGNORE INTO historial_transacciones
            (id, sucursal, producto_codigo, producto_nombre, codigo_barras,
             tipo_movimiento, cantidad, costo_unitario, estado_red,
             timestamp_creacion, timestamp_recibido)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            transaccion.get("id", "sin_id"),
            transaccion["sucursal"],
            transaccion["producto_codigo"],
            transaccion["producto_nombre"],
            transaccion["codigo_barras"],
            transaccion["tipo_movimiento"],
            transaccion["cantidad"],
            transaccion["costo_unitario"],
            transaccion.get("estado_red", ""),
            transaccion.get("timestamp_creacion", ""),
            datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        ))
        conexion.commit()
        conexion.close()
    except Exception as error:
        print("ERROR al guardar en historial: " + str(error))


# ─────────────────────────────────────────────────────────────────────────────
# SQLITE — Obtener resumen del stock actual para mostrarlo en consola
# ─────────────────────────────────────────────────────────────────────────────
def obtener_resumen_stock():
    try:
        conexion = sqlite3.connect(BASE_DATOS_ERP)
        conexion.row_factory = sqlite3.Row
        cursor = conexion.cursor()

        # Total de registros en inventario y en historial
        total_productos = cursor.execute("SELECT COUNT(*) FROM inventario").fetchone()[0]
        total_historial = cursor.execute("SELECT COUNT(*) FROM historial_transacciones").fetchone()[0]

        # Sucursales con stock registrado
        sucursales = cursor.execute(
            "SELECT DISTINCT sucursal FROM inventario ORDER BY sucursal"
        ).fetchall()

        conexion.close()
        return total_productos, total_historial, [s["sucursal"] for s in sucursales]
    except Exception as error:
        print("ERROR al leer resumen: " + str(error))
        return 0, 0, []


# ─────────────────────────────────────────────────────────────────────────────
# RABBITMQ — Función callback: se ejecuta automáticamente por cada mensaje recibido
# pika llama a esta función con los 4 parámetros estándar del protocolo AMQP
# ─────────────────────────────────────────────────────────────────────────────
def procesar_mensaje(canal, method, properties, body):
    global total_recibidos

    try:
        # Decodificar el JSON del mensaje
        texto = body.decode("utf-8")
        transaccion = json.loads(texto)

        # Actualizar stock en la base de datos ERP
        actualizar_stock(transaccion)

        # Guardar en el historial de transacciones
        guardar_en_historial(transaccion)

        # Confirmar a RabbitMQ que el mensaje fue procesado (ACK manual)
        # Sin esto, RabbitMQ reencola el mensaje si el ERP se cae
        canal.basic_ack(delivery_tag=method.delivery_tag)

        # Incrementar contador y mostrar en consola
        total_recibidos += 1
        signo = "+" if transaccion["tipo_movimiento"] in MOVIMIENTOS_SUMA else "-"
        print(
            "[RX " + str(total_recibidos).zfill(4) + "] " +
            transaccion["sucursal"] + " | " +
            transaccion["producto_nombre"][:25].ljust(25) + " | " +
            transaccion["tipo_movimiento"].ljust(18) + " | " +
            signo + str(transaccion["cantidad"]).rjust(3) + " uds"
        )

    except Exception as error:
        # Si algo falla, rechazar el mensaje para que RabbitMQ lo reencole
        print("ERROR al procesar mensaje: " + str(error))
        canal.basic_nack(delivery_tag=method.delivery_tag, requeue=True)


# ─────────────────────────────────────────────────────────────────────────────
# RABBITMQ — Conectar al broker y configurar el consumidor
# Devuelve (conexion, canal) o (None, None) si falla
# ─────────────────────────────────────────────────────────────────────────────
def conectar_y_configurar():
    try:
        credenciales = pika.PlainCredentials(RABBITMQ_USUARIO, RABBITMQ_CLAVE)
        parametros = pika.ConnectionParameters(
            host=RABBITMQ_HOST,
            port=RABBITMQ_PUERTO,
            credentials=credenciales,
            heartbeat=60,            # mantener la conexión viva durante el experimento
            socket_timeout=10
        )
        conexion = pika.BlockingConnection(parametros)
        canal = conexion.channel()

        # Declarar la cola (debe ser igual que en app_movil.py)
        canal.queue_declare(queue=RABBITMQ_COLA, durable=True)

        # Procesar de a un mensaje a la vez para no saturar el ERP
        canal.basic_qos(prefetch_count=1)

        # Registrar el callback que se llama por cada mensaje
        canal.basic_consume(
            queue=RABBITMQ_COLA,
            on_message_callback=procesar_mensaje,
            auto_ack=False       # ACK manual para garantizar procesamiento
        )

        return conexion, canal
    except Exception as error:
        print("ERROR al conectar a RabbitMQ: " + str(error))
        return None, None


# ─────────────────────────────────────────────────────────────────────────────
# RESUMEN FINAL — Mostrar estadísticas al cerrar el ERP con Ctrl+C
# ─────────────────────────────────────────────────────────────────────────────
def mostrar_resumen_final():
    total_prod, total_hist, sucursales = obtener_resumen_stock()

    print("\n" + "=" * 60)
    print("  ERP CENTRAL — SESION FINALIZADA")
    print("=" * 60)
    print("  Mensajes procesados esta sesion : " + str(total_recibidos))
    print("  Registros en historial ERP      : " + str(total_hist))
    print("  Combinaciones sucursal/producto : " + str(total_prod))
    print("  Sucursales con movimientos      : " + str(len(sucursales)))
    if sucursales:
        print("  Sucursales: " + ", ".join(sucursales))
    print("  Base de datos: " + BASE_DATOS_ERP)
    print("=" * 60 + "\n")


# ─────────────────────────────────────────────────────────────────────────────
# EJECUCIÓN PRINCIPAL — Conectar y escuchar mensajes hasta Ctrl+C
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("\nIniciando erp_central.py — ERP receptor de inventario")
    print("Cola: " + RABBITMQ_COLA + " | Host: " + RABBITMQ_HOST)

    # Preparar la base de datos ERP
    inicializar_sqlite_erp()

    # Conectar a RabbitMQ
    conexion, canal = conectar_y_configurar()
    if canal is None:
        print("No se pudo conectar a RabbitMQ. Verifica que el broker esté corriendo.")
        exit(1)

    print("\nERP listo. Esperando transacciones de las sucursales...")
    print("Presiona Ctrl+C para detener.\n")
    print("-" * 60)

    # Loop de reconexión — si la conexión cae (por Clumsy u otro motivo),
    # el ERP espera 5 segundos y vuelve a conectar sin cerrarse
    while True:
        try:
            canal.start_consuming()

        except KeyboardInterrupt:
            # El operador detuvo el ERP manualmente — salida limpia
            print("\nDeteniendo ERP...")
            try:
                canal.stop_consuming()
                conexion.close()
            except Exception:
                pass
            mostrar_resumen_final()
            break

        except Exception as error:
            # Conexión perdida (heartbeat timeout, red caída, etc.) — reconectar
            print("\n[RECONEXION] Conexion perdida: " + str(error))
            print("[RECONEXION] Reintentando en 5 segundos...")
            try:
                conexion.close()
            except Exception:
                pass

            import time
            time.sleep(5)

            # Intentar reconectar hasta lograrlo
            conexion, canal = conectar_y_configurar()
            while canal is None:
                print("[RECONEXION] Sin conexion, reintentando en 5 segundos...")
                time.sleep(5)
                conexion, canal = conectar_y_configurar()

            print("[RECONEXION] Conexion restaurada. Siguiendo en espera...\n")
            print("-" * 60)
