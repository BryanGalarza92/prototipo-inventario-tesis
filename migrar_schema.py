# migrar_schema.py
# Enriquece el esquema de inventario_erp.db con 4 tablas nuevas y
# 4 columnas adicionales en historial_transacciones.
#
# SEGURO DE EJECUTAR MÚLTIPLES VECES — usa CREATE TABLE IF NOT EXISTS
# y verifica columnas antes de ALTER TABLE para no duplicar ni borrar datos.
#
# Ejecutar una vez después de tener inventario_erp.db creado:
#   python migrar_schema.py

import sqlite3
import os

# ─────────────────────────────────────────────────────────────────────────────
# CONFIGURACIÓN
# ─────────────────────────────────────────────────────────────────────────────
BASE_DATOS_ERP = "inventario_erp.db"


# ─────────────────────────────────────────────────────────────────────────────
# TABLAS NUEVAS — Crear las 4 tablas si aún no existen
# ─────────────────────────────────────────────────────────────────────────────
def crear_tablas_nuevas(cursor):

    # Tabla 1: catálogo de productos con metadatos completos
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
    print("  [OK] Tabla 'productos' lista.")

    # Tabla 2: catálogo de sucursales con datos geográficos y conectividad
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS sucursales (
            sucursal_codigo       TEXT PRIMARY KEY,
            sucursal_nombre       TEXT NOT NULL,
            zona_geografica       TEXT NOT NULL,
            tipo_sucursal         TEXT NOT NULL,
            conectividad_promedio TEXT NOT NULL
        )
    """)
    print("  [OK] Tabla 'sucursales' lista.")

    # Tabla 3: métricas consolidadas por escenario y arquitectura
    # Se llena al finalizar cada escenario del experimento
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS metricas_experimento (
            id                         INTEGER PRIMARY KEY AUTOINCREMENT,
            escenario_red              TEXT NOT NULL,
            arquitectura               TEXT NOT NULL,
            total_transacciones        INTEGER,
            transacciones_exitosas     INTEGER,
            transacciones_perdidas     INTEGER,
            tasa_exito                 REAL,
            latencia_promedio_ms       REAL,
            latencia_maxima_ms         REAL,
            valor_economico_en_riesgo  REAL,
            valor_economico_recuperado REAL,
            timestamp_experimento      TEXT
        )
    """)
    print("  [OK] Tabla 'metricas_experimento' lista.")

    # Tabla 4: trazabilidad completa del ciclo Store and Forward
    # Registra cada etapa: creación -> SQLite -> queue -> confirmación ERP
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS log_sincronizacion (
            id                          INTEGER PRIMARY KEY AUTOINCREMENT,
            transaction_id              TEXT,
            sucursal                    TEXT,
            producto_codigo             TEXT,
            timestamp_creacion          TEXT,
            timestamp_almacenado_sqlite TEXT,
            timestamp_enviado_queue     TEXT,
            timestamp_confirmado_erp    TEXT,
            tiempo_espera_segundos      REAL,
            intentos_reenvio            INTEGER DEFAULT 0,
            resultado                   TEXT
        )
    """)
    print("  [OK] Tabla 'log_sincronizacion' lista.")


# ─────────────────────────────────────────────────────────────────────────────
# COLUMNAS NUEVAS — Agregar 4 columnas a historial_transacciones
# SQLite no soporta ALTER TABLE IF NOT EXISTS, así que verificamos manualmente
# ─────────────────────────────────────────────────────────────────────────────
def agregar_columnas_historial(cursor):

    # Leer columnas actuales de la tabla para no duplicar
    cursor.execute("PRAGMA table_info(historial_transacciones)")
    columnas_actuales = [fila[1] for fila in cursor.fetchall()]

    # Columnas a agregar: (nombre, tipo_sql, descripcion)
    columnas_nuevas = [
        ("latencia_ms",                    "REAL", "milisegundos entre creacion y entrega"),
        ("valor_economico_transaccion",    "REAL", "cantidad * costo_unitario"),
        ("arquitectura",                   "TEXT", "ASINCRONO o SINCRONO"),
        ("tiempo_reconciliacion_segundos", "REAL", "segundos en el ciclo Store-and-Forward"),
    ]

    for nombre, tipo, descripcion in columnas_nuevas:
        if nombre not in columnas_actuales:
            cursor.execute(
                "ALTER TABLE historial_transacciones ADD COLUMN " + nombre + " " + tipo
            )
            print("  [+] Columna agregada: " + nombre + " (" + descripcion + ")")
        else:
            print("  [=] Columna ya existe: " + nombre)


# ─────────────────────────────────────────────────────────────────────────────
# VERIFICACIÓN — Mostrar el esquema final para confirmar que todo quedó bien
# ─────────────────────────────────────────────────────────────────────────────
def mostrar_esquema_final(conexion):
    cursor = conexion.cursor()
    tablas = cursor.execute(
        "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
    ).fetchall()

    print("\nESQUEMA FINAL DE " + BASE_DATOS_ERP)
    print("=" * 55)
    for (nombre,) in tablas:
        if nombre == "sqlite_sequence":
            continue   # tabla interna de SQLite, no relevante
        columnas = cursor.execute("PRAGMA table_info(" + nombre + ")").fetchall()
        print("[" + nombre + "]  —  " + str(len(columnas)) + " columnas")
        for col in columnas:
            print("  " + col[1].ljust(35) + col[2])
        print()


# ─────────────────────────────────────────────────────────────────────────────
# DATOS — Calcular dígito verificador EAN-13
# Algoritmo estándar: pesos alternos 1 y 3 sobre los primeros 12 dígitos
# ─────────────────────────────────────────────────────────────────────────────
def calcular_ean13(numero_producto):
    base = "200" + str(numero_producto).zfill(9)
    suma = 0
    for i, caracter in enumerate(base):
        suma += int(caracter) * (1 if i % 2 == 0 else 3)
    verificador = (10 - (suma % 10)) % 10
    return base + str(verificador)


# ─────────────────────────────────────────────────────────────────────────────
# DATOS — Poblar tabla productos con los 25 productos del catálogo
# Usa INSERT OR IGNORE para no duplicar si ya existen
# ─────────────────────────────────────────────────────────────────────────────
def poblar_productos(cursor):

    # Catálogo base: (nombre, categoria, costo_unitario, unidad_medida, stock_min, stock_max)
    catalogo = [
        # Bebidas — rango USD 0.15 a 1.50
        ("Agua purificada 500ml",          "Bebidas",          0.15, "UND",     10, 200),
        ("Jugo de naranja natural 250ml",  "Bebidas",          0.75, "UND",     10, 200),
        ("Gaseosa cola 600ml",             "Bebidas",          1.20, "UND",     10, 200),
        # Abarrotes — rango USD 0.45 a 4.50
        ("Arroz blanco 1kg",               "Abarrotes",        0.85, "KG",      20, 300),
        ("Aceite vegetal 1 litro",         "Abarrotes",        2.50, "LITRO",   15, 200),
        ("Sal yodada 500g",                "Abarrotes",        0.45, "UND",     20, 300),
        ("Fideos spaghetti 500g",          "Abarrotes",        0.95, "UND",     20, 300),
        ("Atun en lata 180g",              "Abarrotes",        1.80, "UND",     15, 200),
        ("Azucar blanca 1kg",              "Abarrotes",        1.10, "KG",      20, 300),
        # Lacteos — rango USD 0.95 a 3.80
        ("Leche entera 1 litro",           "Lacteos",          0.95, "LITRO",   15, 150),
        ("Yogur natural 200g",             "Lacteos",          1.25, "UND",     10, 100),
        ("Queso fresco 250g",              "Lacteos",          2.40, "UND",     10, 100),
        ("Mantequilla 250g",               "Lacteos",          3.80, "UND",      8,  80),
        # Cuidado personal — rango USD 0.85 a 4.20
        ("Jabon de bano 100g",             "Cuidado Personal", 0.85, "UND",     10, 100),
        ("Shampoo 400ml",                  "Cuidado Personal", 4.20, "UND",     10, 100),
        # Limpieza — rango USD 3.90 a 5.50
        ("Papel higienico paquete x4",     "Limpieza",         3.90, "PAQUETE", 10, 100),
        ("Detergente en polvo 500g",       "Limpieza",         4.75, "UND",     10, 100),
        ("Desinfectante multiusos 1L",     "Limpieza",         5.50, "LITRO",   10, 100),
        # Electronica — rango USD 38.50 a 285.00
        ("Licuadora 2 litros",             "Electronica",     38.50, "UND",      2,  20),
        ("Plancha de ropa 1200W",          "Electronica",     45.00, "UND",      2,  20),
        ("Televisor LED 32 pulgadas",      "Electronica",    285.00, "UND",      2,  20),
        # Muebles y hogar — rango USD 320.00 a 1600.00
        ("Colchon 2 plazas",               "Muebles y Hogar", 320.00, "UND",    1,  10),
        ("Cocina de gas 4 hornillas",      "Muebles y Hogar", 480.00, "UND",    1,  10),
        ("Refrigeradora 250 litros",       "Muebles y Hogar", 850.00, "UND",    1,  10),
        ("Aire acondicionado 12000 BTU",   "Muebles y Hogar",1600.00, "UND",    1,   5),
    ]

    insertados  = 0
    ya_existian = 0

    for indice, (nombre, categoria, costo, unidad, stock_min, stock_max) in enumerate(catalogo, start=1):
        codigo_producto = "PRD_" + str(indice).zfill(3)
        codigo_barras   = calcular_ean13(indice)

        resultado = cursor.execute("""
            INSERT OR IGNORE INTO productos
            (producto_codigo, producto_nombre, codigo_barras, categoria,
             costo_unitario, unidad_medida, stock_minimo, stock_maximo, activo)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)
        """, (codigo_producto, nombre, codigo_barras, categoria,
              costo, unidad, stock_min, stock_max))

        if resultado.rowcount > 0:
            insertados += 1
        else:
            ya_existian += 1

    print("  Productos insertados : " + str(insertados))
    print("  Ya existian          : " + str(ya_existian))


# ─────────────────────────────────────────────────────────────────────────────
# DATOS — Poblar tabla sucursales con las 18 sucursales del experimento
# Distribución realista: zonas URBANA/PERIFERICA/RURAL con conectividad acorde
# ─────────────────────────────────────────────────────────────────────────────
def poblar_sucursales(cursor):

    # (codigo, nombre, zona_geografica, tipo_sucursal, conectividad_promedio)
    # Distribución: 6 URBANA-ALTA, 7 PERIFERICA-MEDIA, 5 RURAL-BAJA
    sucursales = [
        # Zona urbana — alta conectividad (centros de ciudad)
        ("SUC_01", "Sucursal Centro Norte",    "URBANA",     "SUPERMERCADO", "ALTA"),
        ("SUC_02", "Sucursal Centro Sur",      "URBANA",     "SUPERMERCADO", "ALTA"),
        ("SUC_03", "Sucursal Norte 1",         "URBANA",     "SUPERMERCADO", "ALTA"),
        ("SUC_04", "Sucursal Norte 2",         "URBANA",     "SUPERMERCADO", "ALTA"),
        ("SUC_05", "Sucursal Sur 1",           "URBANA",     "SUPERMERCADO", "ALTA"),
        ("SUC_06", "Sucursal Sur 2",           "URBANA",     "SUPERMERCADO", "ALTA"),
        # Zona periférica — conectividad media (barrios periféricos y ciudades medianas)
        ("SUC_07", "Sucursal Periferica Norte","PERIFERICA",  "SUPERMERCADO", "MEDIA"),
        ("SUC_08", "Sucursal Periferica Sur",  "PERIFERICA",  "SUPERMERCADO", "MEDIA"),
        ("SUC_09", "Sucursal Periferica Este", "PERIFERICA",  "SUPERMERCADO", "MEDIA"),
        ("SUC_10", "Sucursal Periferica Oeste","PERIFERICA",  "SUPERMERCADO", "MEDIA"),
        ("SUC_11", "Sucursal Periferica 1",    "PERIFERICA",  "SUPERMERCADO", "MEDIA"),
        ("SUC_12", "Sucursal Periferica 2",    "PERIFERICA",  "SUPERMERCADO", "MEDIA"),
        ("SUC_13", "Sucursal Periferica 3",    "PERIFERICA",  "SUPERMERCADO", "MEDIA"),
        # Zona rural — baja conectividad (poblaciones remotas — escenario crítico de la tesis)
        ("SUC_14", "Sucursal Rural Norte",     "RURAL",      "SUPERMERCADO", "BAJA"),
        ("SUC_15", "Sucursal Rural Sur",       "RURAL",      "SUPERMERCADO", "BAJA"),
        ("SUC_16", "Sucursal Rural Este",      "RURAL",      "SUPERMERCADO", "BAJA"),
        ("SUC_17", "Sucursal Rural Oeste",     "RURAL",      "SUPERMERCADO", "BAJA"),
        ("SUC_18", "Sucursal Rural Centro",    "RURAL",      "SUPERMERCADO", "BAJA"),
    ]

    insertadas  = 0
    ya_existian = 0

    for fila in sucursales:
        resultado = cursor.execute("""
            INSERT OR IGNORE INTO sucursales
            (sucursal_codigo, sucursal_nombre, zona_geografica,
             tipo_sucursal, conectividad_promedio)
            VALUES (?, ?, ?, ?, ?)
        """, fila)

        if resultado.rowcount > 0:
            insertadas += 1
        else:
            ya_existian += 1

    print("  Sucursales insertadas: " + str(insertadas))
    print("  Ya existian          : " + str(ya_existian))


# ─────────────────────────────────────────────────────────────────────────────
# EJECUCIÓN PRINCIPAL
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("\nMigrando esquema de " + BASE_DATOS_ERP + " ...")

    # Verificar que la base de datos existe
    if not os.path.exists(BASE_DATOS_ERP):
        print("ERROR: No se encontró " + BASE_DATOS_ERP)
        print("       Ejecuta primero: python erp_central.py  (se detiene con Ctrl+C)")
        exit(1)

    try:
        conexion = sqlite3.connect(BASE_DATOS_ERP)
        cursor   = conexion.cursor()

        print("\n1. Creando tablas nuevas...")
        crear_tablas_nuevas(cursor)

        print("\n2. Agregando columnas a historial_transacciones...")
        agregar_columnas_historial(cursor)

        print("\n3. Poblando tabla productos (25 productos)...")
        poblar_productos(cursor)

        print("\n4. Poblando tabla sucursales (18 sucursales)...")
        poblar_sucursales(cursor)

        conexion.commit()

        print("\n5. Verificando esquema y datos resultantes...")
        mostrar_esquema_final(conexion)

        conexion.close()
        print("Migración completada sin errores.")

    except Exception as error:
        print("ERROR durante la migración: " + str(error))
