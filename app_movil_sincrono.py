# app_movil_sincrono.py
# Modelo SINCRÓNICO de la app móvil — usado para comparar contra Store and Forward.
#
# Diferencia fundamental con app_movil.py:
#   - NO tiene almacenamiento local en SQLite
#   - Si RabbitMQ no responde: reintenta MAX_REINTENTOS veces, bloqueando la ejecución
#   - Si todos los reintentos fallan: la transacción se registra como PERDIDA
#   - Las transacciones PERDIDAS representan pérdida real de datos de negocio
#
# El campo estado_final="PERDIDA" en el CSV es el dato clave para la tesis:
# demuestra cuánta información pierde el modelo sincrónico bajo red inestable.

import csv
import json
import os
import random
import time
from datetime import datetime

import pika
import pika.exceptions

# ─────────────────────────────────────────────────────────────────────────────
# CONFIGURACIÓN — Usar los mismos valores que en app_movil.py para comparación justa
# ─────────────────────────────────────────────────────────────────────────────

SUCURSAL_ACTIVA     = "SUC_01"       # Debe coincidir con app_movil.py
MODO                = "SIMULADO"     # "SIMULADO" o "SCANNER"
ESCENARIO_RED       = "INESTABLE_10" # ESTABLE | INESTABLE_10 | INESTABLE_30 | INESTABLE_50
INTERVALO_SEGUNDOS  = 2              # Igual que en app_movil.py para comparación justa
TOTAL_TRANSACCIONES = 200            # Igual que en app_movil.py

# Reintentos antes de declarar una transacción como PERDIDA
# En un sistema sincrónico real, se reintenta un número limitado de veces
MAX_REINTENTOS      = 2              # 1 intento original + 2 reintentos = 3 intentos máximo
ESPERA_REINTENTO    = 1              # segundos de espera entre cada reintento

# Datos de conexión RabbitMQ — iguales que en app_movil.py
RABBITMQ_HOST    = "localhost"
RABBITMQ_PUERTO  = 5672
RABBITMQ_USUARIO = "guest"
RABBITMQ_CLAVE   = "guest"
RABBITMQ_COLA    = "inventario_queue"

# Archivos del modelo sincrónico — CSV propio para no mezclar datos con el async
ARCHIVO_PRODUCTOS = "productos.json"
ARCHIVO_CSV       = "log_transacciones_sincrono.csv"

# Tipos de movimiento — iguales que en app_movil.py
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

# Mismos 12 campos obligatorios que en app_movil.py para poder comparar los CSV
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

# Contadores globales para el resumen final — métricas clave de la tesis
total_enviadas = 0
total_perdidas = 0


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
# RABBITMQ — Intentar conectar y publicar en un hilo con timeout duro de 3s
# Mismo fix que app_movil.py: pika.BlockingConnection ignora socket_timeout
# durante el handshake AMQP en Windows cuando Clumsy descarta paquetes
# ─────────────────────────────────────────────────────────────────────────────
def intentar_envio(transaccion):
    import threading

    resultado = {"exito": False, "error": None}

    def _enviar():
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
            conexion = pika.BlockingConnection(parametros)
            canal = conexion.channel()
            canal.queue_declare(queue=RABBITMQ_COLA, durable=True)
            mensaje = json.dumps(transaccion, ensure_ascii=False)
            canal.basic_publish(
                exchange="",
                routing_key=RABBITMQ_COLA,
                body=mensaje.encode("utf-8"),
                properties=pika.BasicProperties(
                    delivery_mode=2,
                    content_type="application/json"
                )
            )
            conexion.close()
            resultado["exito"] = True
        except Exception as error:
            resultado["error"] = error

    # Lanzar con timeout duro de 3 segundos
    hilo = threading.Thread(target=_enviar, daemon=True)
    hilo.start()
    hilo.join(timeout=3)

    if not resultado["exito"]:
        msg = str(resultado["error"]) if resultado["error"] else "timeout"
        print("  [FALLO] No se pudo enviar: " + msg)
        return False

    return True


# ─────────────────────────────────────────────────────────────────────────────
# CORE — Procesar una transacción en modo sincrónico
# Reintenta MAX_REINTENTOS veces. Si todos fallan: PERDIDA (sin almacenamiento local)
# Este es el comportamiento que diferencia al modelo sincrónico del Store and Forward
# ─────────────────────────────────────────────────────────────────────────────
def procesar_transaccion_sincrono(transaccion):
    global total_enviadas, total_perdidas

    enviado    = False
    intentos   = 0

    # Intentar enviar hasta MAX_REINTENTOS veces — bloqueando la ejecución en cada intento
    while intentos <= MAX_REINTENTOS and not enviado:
        if intentos > 0:
            # Reintento: esperar antes de volver a intentar (comportamiento sincrónico real)
            print("  [REINTENTO " + str(intentos) + "/" + str(MAX_REINTENTOS) + "] Esperando " +
                  str(ESPERA_REINTENTO) + "s...")
            time.sleep(ESPERA_REINTENTO)

        enviado = intentar_envio(transaccion)
        intentos += 1

    if enviado:
        # Éxito: registrar como ENVIADO en el CSV
        total_enviadas += 1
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
            "almacenado_sqlite":     "NO",   # el modelo sincrónico NUNCA usa SQLite
            "timestamp_envio_queue": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "estado_final":          "ENVIADO"
        })
        print("  [OK] ENVIADO -> " + transaccion["producto_nombre"] +
              " | " + transaccion["tipo_movimiento"] +
              " | cant: " + str(transaccion["cantidad"]) +
              " | intentos: " + str(intentos))

    else:
        # Todos los reintentos fallaron: transacción PERDIDA — no hay recuperación
        total_perdidas += 1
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
            "almacenado_sqlite":     "NO",   # no existe almacenamiento local
            "timestamp_envio_queue": "",     # nunca llegó a la cola
            "estado_final":          "PERDIDA"
        })
        print("  [PERDIDA] Sin red tras " + str(intentos) + " intento(s) -> " +
              transaccion["producto_nombre"])


# ─────────────────────────────────────────────────────────────────────────────
# UTILIDAD — Generar un ID único para cada transacción (igual que app_movil.py)
# ─────────────────────────────────────────────────────────────────────────────
def generar_id():
    ms        = str(int(time.time() * 1000))
    aleatorio = str(random.randint(1000, 9999))
    return ms + "_" + aleatorio


# ─────────────────────────────────────────────────────────────────────────────
# TRANSACCIÓN — Crear una transacción aleatoria (igual que app_movil.py)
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
# SCANNER — Buscar producto por código EAN-13 (igual que app_movil.py)
# ─────────────────────────────────────────────────────────────────────────────
def buscar_producto_por_barras(codigo_barras, productos):
    for producto in productos:
        if producto["codigo_barras"] == codigo_barras.strip():
            return producto
    return None


# ─────────────────────────────────────────────────────────────────────────────
# RESUMEN FINAL — Mostrar métricas al terminar el experimento
# Estos números son los que van directo a las tablas de la tesis
# ─────────────────────────────────────────────────────────────────────────────
def mostrar_resumen_final():
    tasa_exito  = round((total_enviadas / TOTAL_TRANSACCIONES) * 100, 1) if TOTAL_TRANSACCIONES > 0 else 0
    tasa_perdida = round((total_perdidas / TOTAL_TRANSACCIONES) * 100, 1) if TOTAL_TRANSACCIONES > 0 else 0

    print("\n" + "=" * 60)
    print("  MODELO SINCRONICO — RESUMEN DEL EXPERIMENTO")
    print("=" * 60)
    print("  Escenario de red  : " + ESCENARIO_RED)
    print("  Sucursal          : " + SUCURSAL_ACTIVA)
    print("  Total generadas   : " + str(TOTAL_TRANSACCIONES))
    print("  Enviadas OK       : " + str(total_enviadas) + " (" + str(tasa_exito) + "%)")
    print("  PERDIDAS          : " + str(total_perdidas) + " (" + str(tasa_perdida) + "%)")
    print("  Log guardado en   : " + ARCHIVO_CSV)
    print("=" * 60 + "\n")


# ─────────────────────────────────────────────────────────────────────────────
# MODO SIMULADO — Genera 200 transacciones automáticas para el experimento
# ─────────────────────────────────────────────────────────────────────────────
def modo_simulado(productos):
    print("\n" + "=" * 60)
    print("  MODELO: SINCRONICO")
    print("  Sucursal : " + SUCURSAL_ACTIVA)
    print("  Escenario: " + ESCENARIO_RED)
    print("  Total TX : " + str(TOTAL_TRANSACCIONES))
    print("  Reintentos maximos: " + str(MAX_REINTENTOS))
    print("=" * 60 + "\n")

    for numero in range(1, TOTAL_TRANSACCIONES + 1):
        print("[TX " + str(numero).zfill(3) + "/" + str(TOTAL_TRANSACCIONES) + "]", end=" ")

        # Crear transacción aleatoria
        transaccion = generar_transaccion_simulada(productos)

        # Intentar enviar de forma sincrónica — sin almacenamiento local
        procesar_transaccion_sincrono(transaccion)

        # Pausa entre transacciones (igual que modelo async para comparación justa)
        time.sleep(INTERVALO_SEGUNDOS)

    mostrar_resumen_final()


# ─────────────────────────────────────────────────────────────────────────────
# MODO SCANNER — Igual que app_movil.py pero sin almacenamiento local
# ─────────────────────────────────────────────────────────────────────────────
def modo_scanner(productos):
    print("\n" + "=" * 60)
    print("  MODELO: SINCRONICO — MODO SCANNER")
    print("  Sucursal : " + SUCURSAL_ACTIVA)
    print("  Escenario: " + ESCENARIO_RED)
    print("  ADVERTENCIA: Las transacciones fallidas se pierden sin recuperacion.")
    print("  Escribe 'salir' para terminar.")
    print("=" * 60 + "\n")

    while True:
        entrada = input("Escanea codigo de barras: ").strip()

        if entrada.lower() == "salir":
            mostrar_resumen_final()
            break

        if not entrada:
            continue

        producto = buscar_producto_por_barras(entrada, productos)
        if producto is None:
            print("  ADVERTENCIA: Codigo no encontrado -> " + entrada)
            continue

        print("  Producto: " + producto["nombre"] + " | $" + str(producto["costo_unitario"]))
        print("  Tipos validos: " + ", ".join(TIPOS_MOVIMIENTO))
        tipo = input("  Tipo de movimiento: ").strip().upper()
        if tipo not in TIPOS_MOVIMIENTO:
            print("  ERROR: Tipo no valido. Transaccion cancelada.")
            continue

        try:
            cantidad = int(input("  Cantidad: ").strip())
            if cantidad <= 0:
                print("  ERROR: Cantidad debe ser mayor a 0. Transaccion cancelada.")
                continue
        except ValueError:
            print("  ERROR: Numero entero requerido. Transaccion cancelada.")
            continue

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

        procesar_transaccion_sincrono(transaccion)


# ─────────────────────────────────────────────────────────────────────────────
# EJECUCIÓN PRINCIPAL
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("\nIniciando app_movil_sincrono.py — Modelo Sincronico")
    print("Sucursal: " + SUCURSAL_ACTIVA + " | Modo: " + MODO + " | Red: " + ESCENARIO_RED)
    print("NOTA: Sin red, las transacciones se pierden. No hay almacenamiento local.")

    # Cargar catálogo de productos
    productos = cargar_productos()
    if not productos:
        print("No se puede continuar sin catalogo. Ejecuta generar_dataset.py primero.")
        exit(1)

    # Preparar el CSV
    inicializar_csv()

    # Iniciar en el modo configurado
    if MODO == "SCANNER":
        modo_scanner(productos)
    else:
        modo_simulado(productos)
