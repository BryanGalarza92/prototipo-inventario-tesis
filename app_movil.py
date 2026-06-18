# app_movil.py
# Simula una aplicación móvil de inventario para sucursales retail ecuatorianas.
# Implementa el patrón Store and Forward:
#   - STORE: si no hay red, guarda la transacción en SQLite local
#   - FORWARD: cuando vuelve la red, envía todo lo acumulado a RabbitMQ
# También soporta lector de código de barras USB/Bluetooth en modo SCANNER.

import csv
import json
import os
import random
import sqlite3
import time
from datetime import datetime

import pika
import pika.exceptions

# ─────────────────────────────────────────────────────────────────────────────
# CONFIGURACIÓN — Ajustar estos valores antes de cada escenario del experimento
# ─────────────────────────────────────────────────────────────────────────────

SUCURSAL_ACTIVA     = "SUC_01"       # Identificador de la sucursal que se simula
MODO                = "SIMULADO"     # "SIMULADO" genera automático | "SCANNER" usa lector físico
ESCENARIO_RED       = "INESTABLE_50" # ESTABLE | INESTABLE_10 | INESTABLE_30 | INESTABLE_50
INTERVALO_SEGUNDOS  = 2              # Pausa entre transacciones en modo SIMULADO
TOTAL_TRANSACCIONES = 200            # Transacciones a generar por escenario

# Datos de conexión RabbitMQ
RABBITMQ_HOST    = "localhost"
RABBITMQ_PUERTO  = 5672
RABBITMQ_USUARIO = "guest"
RABBITMQ_CLAVE   = "guest"
RABBITMQ_COLA    = "inventario_queue"

# Archivos del proyecto
ARCHIVO_PRODUCTOS = "productos.json"
BASE_DATOS_LOCAL  = "inventario_local.db"
ARCHIVO_CSV       = "log_transacciones.csv"

# Tipos de movimiento válidos para inventario retail
TIPOS_MOVIMIENTO = [
    "ENTRADA",
    "SALIDA",
    "TRASPASO_ENTRADA",
    "TRASPASO_SALIDA",
    "AJUSTE_POSITIVO",
    "AJUSTE_NEGATIVO",
    "RESERVA",
    "NOTA_CREDITO"
]

# Campos obligatorios del CSV — NO cambiar el orden ni los nombres
CAMPOS_CSV = [
    "timestamp_creacion",
    "sucursal",
    "producto_codigo",
    "producto_nombre",
    "codigo_barras",
    "tipo_movimiento",
    "cantidad",
    "costo_unitario",
    "estado_red",
    "almacenado_sqlite",
    "timestamp_envio_queue",
    "estado_final"
]


# ─────────────────────────────────────────────────────────────────────────────
# PRODUCTOS — Cargar el catálogo desde el archivo generado por generar_dataset.py
# ─────────────────────────────────────────────────────────────────────────────
def cargar_productos():
    try:
        with open(ARCHIVO_PRODUCTOS, "r", encoding="utf-8") as archivo:
            productos = json.load(archivo)
        print("Catálogo cargado: " + str(len(productos)) + " productos disponibles.")
        return productos
    except FileNotFoundError:
        print("ERROR: No se encontró " + ARCHIVO_PRODUCTOS)
        print("       Ejecuta primero: python generar_dataset.py")
        return []
    except Exception as error:
        print("ERROR al cargar productos: " + str(error))
        return []


# ─────────────────────────────────────────────────────────────────────────────
# CSV — Crear el archivo de log con encabezados si todavía no existe
# ─────────────────────────────────────────────────────────────────────────────
def inicializar_csv():
    if not os.path.exists(ARCHIVO_CSV):
        try:
            with open(ARCHIVO_CSV, "w", newline="", encoding="utf-8") as archivo:
                escritor = csv.DictWriter(archivo, fieldnames=CAMPOS_CSV)
                escritor.writeheader()
            print("Archivo de log creado: " + ARCHIVO_CSV)
        except Exception as error:
            print("ERROR al crear CSV: " + str(error))


# ─────────────────────────────────────────────────────────────────────────────
# CSV — Agregar una fila al log de transacciones
# ─────────────────────────────────────────────────────────────────────────────
def registrar_en_csv(fila):
    try:
        with open(ARCHIVO_CSV, "a", newline="", encoding="utf-8") as archivo:
            escritor = csv.DictWriter(archivo, fieldnames=CAMPOS_CSV)
            escritor.writerow(fila)
    except Exception as error:
        print("ERROR al escribir en CSV: " + str(error))


# ─────────────────────────────────────────────────────────────────────────────
# SQLITE — Crear la tabla de transacciones pendientes si no existe
# ─────────────────────────────────────────────────────────────────────────────
def inicializar_sqlite():
    try:
        conexion = sqlite3.connect(BASE_DATOS_LOCAL)
        cursor = conexion.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS transacciones_pendientes (
                id                 TEXT PRIMARY KEY,
                sucursal           TEXT NOT NULL,
                producto_codigo    TEXT NOT NULL,
                producto_nombre    TEXT NOT NULL,
                codigo_barras      TEXT NOT NULL,
                tipo_movimiento    TEXT NOT NULL,
                cantidad           INTEGER NOT NULL,
                costo_unitario     REAL NOT NULL,
                estado_red         TEXT NOT NULL,
                timestamp_creacion TEXT NOT NULL,
                estado             TEXT DEFAULT 'PENDIENTE'
            )
        """)
        conexion.commit()
        conexion.close()
        print("Base de datos local lista: " + BASE_DATOS_LOCAL)
    except Exception as error:
        print("ERROR al inicializar SQLite: " + str(error))


# ─────────────────────────────────────────────────────────────────────────────
# SQLITE — Guardar una transacción localmente cuando no hay red (STORE)
# ─────────────────────────────────────────────────────────────────────────────
def guardar_en_sqlite(transaccion):
    try:
        conexion = sqlite3.connect(BASE_DATOS_LOCAL)
        cursor = conexion.cursor()
        cursor.execute("""
            INSERT OR IGNORE INTO transacciones_pendientes
            (id, sucursal, producto_codigo, producto_nombre, codigo_barras,
             tipo_movimiento, cantidad, costo_unitario, estado_red, timestamp_creacion)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            transaccion["id"],
            transaccion["sucursal"],
            transaccion["producto_codigo"],
            transaccion["producto_nombre"],
            transaccion["codigo_barras"],
            transaccion["tipo_movimiento"],
            transaccion["cantidad"],
            transaccion["costo_unitario"],
            transaccion["estado_red"],
            transaccion["timestamp_creacion"]
        ))
        conexion.commit()
        conexion.close()
    except Exception as error:
        print("ERROR al guardar en SQLite: " + str(error))


# ─────────────────────────────────────────────────────────────────────────────
# SQLITE — Obtener todas las transacciones que aún están PENDIENTE de enviar
# ─────────────────────────────────────────────────────────────────────────────
def obtener_pendientes_sqlite():
    try:
        conexion = sqlite3.connect(BASE_DATOS_LOCAL)
        conexion.row_factory = sqlite3.Row   # permite acceder por nombre de columna
        cursor = conexion.cursor()
        cursor.execute("""
            SELECT * FROM transacciones_pendientes
            WHERE estado = 'PENDIENTE'
            ORDER BY timestamp_creacion ASC
        """)
        filas = cursor.fetchall()
        conexion.close()
        return [dict(fila) for fila in filas]
    except Exception as error:
        print("ERROR al leer pendientes de SQLite: " + str(error))
        return []


# ─────────────────────────────────────────────────────────────────────────────
# SQLITE — Marcar una transacción como ENVIADO después del forward exitoso
# ─────────────────────────────────────────────────────────────────────────────
def marcar_como_enviado(tx_id):
    try:
        conexion = sqlite3.connect(BASE_DATOS_LOCAL)
        cursor = conexion.cursor()
        cursor.execute(
            "UPDATE transacciones_pendientes SET estado = 'ENVIADO' WHERE id = ?",
            (tx_id,)
        )
        conexion.commit()
        conexion.close()
    except Exception as error:
        print("ERROR al actualizar estado en SQLite: " + str(error))


# ─────────────────────────────────────────────────────────────────────────────
# RABBITMQ — Conectar en un hilo separado con timeout duro de 3 segundos
# pika.BlockingConnection ignora socket_timeout durante el handshake AMQP en
# Windows cuando Clumsy descarta paquetes intermedios. El hilo con join(timeout)
# garantiza que nunca esperamos más de 3 segundos sin importar lo que haga pika.
# ─────────────────────────────────────────────────────────────────────────────
def conectar_rabbitmq():
    import threading

    # Resultado compartido entre el hilo y el hilo principal
    resultado = {"conexion": None, "canal": None, "error": None}

    def _intentar():
        try:
            credenciales = pika.PlainCredentials(RABBITMQ_USUARIO, RABBITMQ_CLAVE)
            parametros = pika.ConnectionParameters(
                host=RABBITMQ_HOST,
                port=RABBITMQ_PUERTO,
                credentials=credenciales,
                socket_timeout=2,
                connection_attempts=1,
                retry_delay=0
            )
            conn  = pika.BlockingConnection(parametros)
            canal = conn.channel()
            canal.queue_declare(queue=RABBITMQ_COLA, durable=True)
            resultado["conexion"] = conn
            resultado["canal"]    = canal
        except Exception as error:
            resultado["error"] = error

    # Lanzar la conexión en un hilo con timeout duro de 3 segundos
    hilo = threading.Thread(target=_intentar, daemon=True)
    hilo.start()
    hilo.join(timeout=3)

    if resultado["canal"] is None:
        msg = str(resultado["error"]) if resultado["error"] else "timeout"
        print("  [SIN RED] RabbitMQ no disponible: " + msg)
        return None, None

    return resultado["conexion"], resultado["canal"]


# ─────────────────────────────────────────────────────────────────────────────
# RABBITMQ — Publicar un mensaje en la cola y devolver True si fue exitoso
# ─────────────────────────────────────────────────────────────────────────────
def enviar_a_rabbitmq(canal, transaccion):
    try:
        mensaje = json.dumps(transaccion, ensure_ascii=False)
        canal.basic_publish(
            exchange="",
            routing_key=RABBITMQ_COLA,
            body=mensaje.encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=2,             # mensaje persistente en disco
                content_type="application/json"
            )
        )
        return True
    except Exception as error:
        print("  [ERROR ENVÍO] Falló la publicación: " + str(error))
        return False


# ─────────────────────────────────────────────────────────────────────────────
# UTILIDAD — Generar un ID único para cada transacción
# Combina timestamp en milisegundos y un número aleatorio
# ─────────────────────────────────────────────────────────────────────────────
def generar_id():
    ms = str(int(time.time() * 1000))
    aleatorio = str(random.randint(1000, 9999))
    return ms + "_" + aleatorio


# ─────────────────────────────────────────────────────────────────────────────
# TRANSACCIÓN — Crear una transacción aleatoria para el modo SIMULADO
# ─────────────────────────────────────────────────────────────────────────────
def generar_transaccion_simulada(productos):
    producto = random.choice(productos)
    tipo     = random.choice(TIPOS_MOVIMIENTO)
    cantidad = random.randint(1, 30)

    return {
        "id":                generar_id(),
        "sucursal":          SUCURSAL_ACTIVA,
        "producto_codigo":   producto["codigo"],
        "producto_nombre":   producto["nombre"],
        "codigo_barras":     producto["codigo_barras"],
        "tipo_movimiento":   tipo,
        "cantidad":          cantidad,
        "costo_unitario":    producto["costo_unitario"],
        "estado_red":        ESCENARIO_RED,
        "timestamp_creacion": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    }


# ─────────────────────────────────────────────────────────────────────────────
# SCANNER — Buscar un producto por su código EAN-13 en el catálogo cargado
# ─────────────────────────────────────────────────────────────────────────────
def buscar_producto_por_barras(codigo_barras, productos):
    for producto in productos:
        if producto["codigo_barras"] == codigo_barras.strip():
            return producto
    return None


# ─────────────────────────────────────────────────────────────────────────────
# CORE — Procesar una transacción: enviar a RabbitMQ o guardar en SQLite
# Aquí vive el patrón Store and Forward
# ─────────────────────────────────────────────────────────────────────────────
def procesar_transaccion(transaccion):
    # Intentar conectar a RabbitMQ
    conexion, canal = conectar_rabbitmq()

    if canal is not None:
        # HAY RED: intentar enviar directamente
        enviado = enviar_a_rabbitmq(canal, transaccion)

        # Cerrar la conexión al terminar
        try:
            conexion.close()
        except Exception:
            pass

        if enviado:
            # Transacción entregada: registrar en CSV como ENVIADO
            registrar_en_csv({
                "timestamp_creacion":    transaccion["timestamp_creacion"],
                "sucursal":              transaccion["sucursal"],
                "producto_codigo":       transaccion["producto_codigo"],
                "producto_nombre":       transaccion["producto_nombre"],
                "codigo_barras":         transaccion["codigo_barras"],
                "tipo_movimiento":       transaccion["tipo_movimiento"],
                "cantidad":              transaccion["cantidad"],
                "costo_unitario":        transaccion["costo_unitario"],
                "estado_red":            transaccion["estado_red"],
                "almacenado_sqlite":     "NO",
                "timestamp_envio_queue": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "estado_final":          "ENVIADO"
            })
            print("  [OK] ENVIADO -> " + transaccion["producto_nombre"] +
                  " | " + transaccion["tipo_movimiento"] +
                  " | cant: " + str(transaccion["cantidad"]))
            return True

    # SIN RED o envío fallido: guardar localmente (STORE)
    guardar_en_sqlite(transaccion)
    registrar_en_csv({
        "timestamp_creacion":    transaccion["timestamp_creacion"],
        "sucursal":              transaccion["sucursal"],
        "producto_codigo":       transaccion["producto_codigo"],
        "producto_nombre":       transaccion["producto_nombre"],
        "codigo_barras":         transaccion["codigo_barras"],
        "tipo_movimiento":       transaccion["tipo_movimiento"],
        "cantidad":              transaccion["cantidad"],
        "costo_unitario":        transaccion["costo_unitario"],
        "estado_red":            transaccion["estado_red"],
        "almacenado_sqlite":     "SI",
        "timestamp_envio_queue": "",
        "estado_final":          "PENDIENTE"
    })
    print("  [STORE] Sin red -> guardado en SQLite: " + transaccion["producto_nombre"])
    return False


# ─────────────────────────────────────────────────────────────────────────────
# FORWARD — Intentar enviar las transacciones pendientes cuando regresa la red
# Se llama automáticamente en cada ciclo del experimento
# ─────────────────────────────────────────────────────────────────────────────
def sincronizar_pendientes():
    pendientes = obtener_pendientes_sqlite()

    # Si no hay pendientes, no hace nada
    if not pendientes:
        return

    print("  [FORWARD] " + str(len(pendientes)) + " transacciones pendientes. Intentando sincronizar...")

    # Un solo intento de conexión para enviar todo el lote
    conexion, canal = conectar_rabbitmq()
    if canal is None:
        print("  [FORWARD] Sin conexión todavía. Se reintentará en el próximo ciclo.")
        return

    enviados = 0
    for tx in pendientes:
        exito = enviar_a_rabbitmq(canal, tx)
        if exito:
            # Marcar como enviado en SQLite
            marcar_como_enviado(tx["id"])
            # Registrar el forward en el CSV con estado ENVIADO_FORWARD
            registrar_en_csv({
                "timestamp_creacion":    tx["timestamp_creacion"],
                "sucursal":              tx["sucursal"],
                "producto_codigo":       tx["producto_codigo"],
                "producto_nombre":       tx["producto_nombre"],
                "codigo_barras":         tx["codigo_barras"],
                "tipo_movimiento":       tx["tipo_movimiento"],
                "cantidad":              tx["cantidad"],
                "costo_unitario":        tx["costo_unitario"],
                "estado_red":            tx["estado_red"],
                "almacenado_sqlite":     "SI",
                "timestamp_envio_queue": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "estado_final":          "ENVIADO_FORWARD"
            })
            enviados += 1
        else:
            # Si falla uno, la red se cortó de nuevo: detener el lote
            break

    # Cerrar la conexión del lote
    try:
        conexion.close()
    except Exception:
        pass

    restantes = len(pendientes) - enviados
    print("  [FORWARD] Enviados: " + str(enviados) + " | Aún pendientes: " + str(restantes))


# ─────────────────────────────────────────────────────────────────────────────
# MODO SIMULADO — Genera 200 transacciones automáticas para el experimento
# No requiere intervención manual. Cambia ESCENARIO_RED antes de ejecutar.
# ─────────────────────────────────────────────────────────────────────────────
def modo_simulado(productos):
    print("\n" + "=" * 60)
    print("  MODO: SIMULADO")
    print("  Sucursal : " + SUCURSAL_ACTIVA)
    print("  Escenario: " + ESCENARIO_RED)
    print("  Total TX : " + str(TOTAL_TRANSACCIONES))
    print("=" * 60 + "\n")

    for numero in range(1, TOTAL_TRANSACCIONES + 1):
        print("[TX " + str(numero).zfill(3) + "/" + str(TOTAL_TRANSACCIONES) + "]", end=" ")

        # Crear transacción aleatoria
        transaccion = generar_transaccion_simulada(productos)

        # Intentar enviar o almacenar (Store and Forward)
        procesar_transaccion(transaccion)

        # Intentar reenviar los pendientes acumulados en SQLite
        sincronizar_pendientes()

        # Pausa entre transacciones
        time.sleep(INTERVALO_SEGUNDOS)

    print("\n" + "=" * 60)
    print("  Experimento finalizado.")
    print("  Revisa el log en: " + ARCHIVO_CSV)
    print("=" * 60 + "\n")


# ─────────────────────────────────────────────────────────────────────────────
# MODO SCANNER — Espera el input de un lector de código de barras USB/Bluetooth
# El lector funciona como teclado: envía el EAN-13 y presiona Enter automáticamente
# ─────────────────────────────────────────────────────────────────────────────
def modo_scanner(productos):
    print("\n" + "=" * 60)
    print("  MODO: SCANNER")
    print("  Sucursal : " + SUCURSAL_ACTIVA)
    print("  Escenario: " + ESCENARIO_RED)
    print("  Conecta el lector y escanea un producto.")
    print("  Escribe 'salir' para terminar la sesión.")
    print("=" * 60 + "\n")

    while True:
        # El lector de barras envía el EAN-13 y presiona Enter automáticamente
        entrada = input("Escanea código de barras: ").strip()

        if entrada.lower() == "salir":
            print("Sesión cerrada.")
            break

        if not entrada:
            continue

        # Buscar el producto en el catálogo cargado
        producto = buscar_producto_por_barras(entrada, productos)
        if producto is None:
            print("  ADVERTENCIA: Código no encontrado en catálogo → " + entrada)
            continue

        print("  Producto encontrado: " + producto["nombre"] +
              " | Precio: $" + str(producto["costo_unitario"]))

        # Pedir el tipo de movimiento al operador
        print("  Tipos válidos: " + ", ".join(TIPOS_MOVIMIENTO))
        tipo = input("  Tipo de movimiento: ").strip().upper()
        if tipo not in TIPOS_MOVIMIENTO:
            print("  ERROR: Tipo de movimiento no válido. Transacción cancelada.")
            continue

        # Pedir la cantidad al operador
        try:
            cantidad = int(input("  Cantidad: ").strip())
            if cantidad <= 0:
                print("  ERROR: La cantidad debe ser mayor a 0. Transacción cancelada.")
                continue
        except ValueError:
            print("  ERROR: Ingresa un número entero válido. Transacción cancelada.")
            continue

        # Construir la transacción con los datos del producto y operador
        transaccion = {
            "id":                generar_id(),
            "sucursal":          SUCURSAL_ACTIVA,
            "producto_codigo":   producto["codigo"],
            "producto_nombre":   producto["nombre"],
            "codigo_barras":     producto["codigo_barras"],
            "tipo_movimiento":   tipo,
            "cantidad":          cantidad,
            "costo_unitario":    producto["costo_unitario"],
            "estado_red":        ESCENARIO_RED,
            "timestamp_creacion": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }

        # Procesar (Store and Forward)
        procesar_transaccion(transaccion)
        sincronizar_pendientes()


# ─────────────────────────────────────────────────────────────────────────────
# EJECUCIÓN PRINCIPAL — Punto de entrada del script
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("\nIniciando app_movil.py — Patrón Store and Forward")
    print("Sucursal: " + SUCURSAL_ACTIVA + " | Modo: " + MODO + " | Red: " + ESCENARIO_RED)

    # Paso 1: cargar el catálogo de productos
    productos = cargar_productos()
    if not productos:
        print("No se puede continuar sin catálogo. Ejecuta generar_dataset.py primero.")
        exit(1)

    # Paso 2: preparar el CSV y la base de datos local
    inicializar_csv()
    inicializar_sqlite()

    # Paso 3: iniciar en el modo configurado
    if MODO == "SCANNER":
        modo_scanner(productos)
    else:
        modo_simulado(productos)
