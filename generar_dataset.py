# generar_dataset.py
# Genera el catálogo de 25 productos con códigos EAN-13 sintéticos y las 18 sucursales.
# Guarda los resultados en productos.json y sucursales.json para que los otros scripts los usen.
# NOTA: Todos los datos son completamente sintéticos, no corresponden a empresas reales.

import json
import os

# ─────────────────────────────────────────────────────────────────────────────
# FUNCIÓN: Calcular el dígito verificador de un código EAN-13
# Recibe los primeros 12 dígitos y devuelve el dígito 13 (verificador)
# Algoritmo estándar EAN-13: pesos alternos 1 y 3, módulo 10
# ─────────────────────────────────────────────────────────────────────────────
def calcular_digito_verificador(doce_digitos):
    suma = 0
    for i, caracter in enumerate(doce_digitos):
        digito = int(caracter)
        # Posiciones impares (0, 2, 4...) peso 1 — posiciones pares (1, 3, 5...) peso 3
        if i % 2 == 0:
            suma += digito * 1
        else:
            suma += digito * 3
    verificador = (10 - (suma % 10)) % 10
    return verificador


# ─────────────────────────────────────────────────────────────────────────────
# FUNCIÓN: Generar un código EAN-13 sintético
# Usa el prefijo 200 (reservado para uso interno según estándar GS1)
# El número_producto va del 1 al 25 para identificar cada producto
# ─────────────────────────────────────────────────────────────────────────────
def generar_ean13(numero_producto):
    # Prefijo 200 = uso interno/sintético. Luego 9 dígitos del número de producto con ceros.
    base = "200" + str(numero_producto).zfill(9)  # Ejemplo: "200000000001"
    verificador = calcular_digito_verificador(base)
    codigo_completo = base + str(verificador)
    return codigo_completo


# ─────────────────────────────────────────────────────────────────────────────
# CATÁLOGO BASE: 25 productos en 7 categorías
# Formato: (nombre, categoria, costo_unitario)
# Todos los nombres y precios son sintéticos para el experimento
# ─────────────────────────────────────────────────────────────────────────────
PRODUCTOS_BASE = [
    # Categoría 1: Bebidas (3 productos) — rango USD 0.15 a 1.50
    ("Agua purificada 500ml",        "Bebidas",          0.15),
    ("Jugo de naranja natural 250ml","Bebidas",          0.75),
    ("Gaseosa cola 600ml",           "Bebidas",          1.20),

    # Categoría 2: Abarrotes (6 productos) — rango USD 0.45 a 4.50
    ("Arroz blanco 1kg",             "Abarrotes",        0.85),
    ("Aceite vegetal 1 litro",       "Abarrotes",        2.50),
    ("Sal yodada 500g",              "Abarrotes",        0.45),
    ("Fideos spaghetti 500g",        "Abarrotes",        0.95),
    ("Atún en lata 180g",            "Abarrotes",        1.80),
    ("Azúcar blanca 1kg",            "Abarrotes",        1.10),

    # Categoría 3: Lácteos (4 productos) — rango USD 0.95 a 3.80
    ("Leche entera 1 litro",         "Lácteos",          0.95),
    ("Yogur natural 200g",           "Lácteos",          1.25),
    ("Queso fresco 250g",            "Lácteos",          2.40),
    ("Mantequilla 250g",             "Lácteos",          3.80),

    # Categoría 4: Cuidado personal (2 productos) — rango USD 0.85 a 4.20
    ("Jabón de baño 100g",           "Cuidado personal", 0.85),
    ("Shampoo 400ml",                "Cuidado personal", 4.20),

    # Categoría 5: Limpieza (3 productos) — rango USD 3.90 a 5.50
    ("Papel higiénico paquete x4",   "Limpieza",         3.90),
    ("Detergente en polvo 500g",     "Limpieza",         4.75),
    ("Desinfectante multiusos 1L",   "Limpieza",         5.50),

    # Categoría 6: Electrónica (3 productos) — rango USD 38.50 a 285.00
    ("Licuadora 2 litros",           "Electrónica",      38.50),
    ("Plancha de ropa 1200W",        "Electrónica",      45.00),
    ('Televisor LED 32"',            "Electrónica",     285.00),

    # Categoría 7: Muebles y hogar (4 productos) — rango USD 320.00 a 1600.00
    ("Colchón 2 plazas",             "Muebles y hogar",  320.00),
    ("Cocina de gas 4 hornillas",    "Muebles y hogar",  480.00),
    ("Refrigeradora 250 litros",     "Muebles y hogar",  850.00),
    ("Aire acondicionado 12000 BTU", "Muebles y hogar", 1600.00),
]


# ─────────────────────────────────────────────────────────────────────────────
# FUNCIÓN: Construir la lista completa de productos con todos sus campos
# Genera el código del producto (PRD_001 a PRD_025) y el EAN-13 sintético
# ─────────────────────────────────────────────────────────────────────────────
def crear_catalogo_productos():
    catalogo = []
    for indice, (nombre, categoria, costo) in enumerate(PRODUCTOS_BASE, start=1):
        # Código interno del producto: PRD_001, PRD_002, ..., PRD_025
        codigo_producto = "PRD_" + str(indice).zfill(3)

        # Generar código de barras EAN-13 sintético para este producto
        codigo_barras = generar_ean13(indice)

        # Agregar el producto al catálogo como diccionario
        producto = {
            "codigo":          codigo_producto,
            "nombre":          nombre,
            "categoria":       categoria,
            "costo_unitario":  costo,
            "codigo_barras":   codigo_barras
        }
        catalogo.append(producto)

    return catalogo


# ─────────────────────────────────────────────────────────────────────────────
# LISTA DE SUCURSALES: 18 sucursales identificadas como SUC_01 a SUC_18
# Ciudades ecuatorianas reales usadas solo como referencia geográfica pública
# No representan ninguna empresa o negocio real
# ─────────────────────────────────────────────────────────────────────────────
CIUDADES_ECUADOR = [
    ("Quito",          "Sierra Norte"),
    ("Guayaquil",      "Costa Centro"),
    ("Cuenca",         "Sierra Sur"),
    ("Ambato",         "Sierra Centro"),
    ("Santo Domingo",  "Costa Norte"),
    ("Manta",          "Costa Centro"),
    ("Ibarra",         "Sierra Norte"),
    ("Riobamba",       "Sierra Centro"),
    ("Loja",           "Sierra Sur"),
    ("Esmeraldas",     "Costa Norte"),
    ("Machala",        "Costa Sur"),
    ("Portoviejo",     "Costa Centro"),
    ("Latacunga",      "Sierra Centro"),
    ("Babahoyo",       "Costa Centro"),
    ("Quevedo",        "Costa Centro"),
    ("Nueva Loja",     "Amazonía Norte"),
    ("Tulcán",         "Sierra Norte"),
    ("Milagro",        "Costa Centro"),
]


# ─────────────────────────────────────────────────────────────────────────────
# FUNCIÓN: Construir la lista de 18 sucursales con todos sus campos
# ─────────────────────────────────────────────────────────────────────────────
def crear_lista_sucursales():
    sucursales = []
    for indice, (ciudad, zona) in enumerate(CIUDADES_ECUADOR, start=1):
        # Código de sucursal: SUC_01, SUC_02, ..., SUC_18
        codigo_sucursal = "SUC_" + str(indice).zfill(2)

        sucursal = {
            "codigo": codigo_sucursal,
            "nombre": "Sucursal " + ciudad,
            "ciudad": ciudad,
            "zona":   zona
        }
        sucursales.append(sucursal)

    return sucursales


# ─────────────────────────────────────────────────────────────────────────────
# FUNCIÓN: Guardar datos en un archivo JSON
# Recibe la lista de datos y el nombre del archivo donde guardarlos
# ─────────────────────────────────────────────────────────────────────────────
def guardar_json(datos, nombre_archivo):
    try:
        with open(nombre_archivo, "w", encoding="utf-8") as archivo:
            # indent=4 para que sea legible; ensure_ascii=False para acentos
            json.dump(datos, archivo, indent=4, ensure_ascii=False)
        print("Archivo guardado correctamente: " + nombre_archivo)
    except Exception as error:
        print("ERROR al guardar " + nombre_archivo + ": " + str(error))


# ─────────────────────────────────────────────────────────────────────────────
# FUNCIÓN: Mostrar resumen en consola para verificar que todo quedó bien
# ─────────────────────────────────────────────────────────────────────────────
def mostrar_resumen(catalogo, sucursales):
    print("\n" + "="*60)
    print("RESUMEN DEL DATASET GENERADO")
    print("="*60)

    # Contar productos por categoría
    conteo_categorias = {}
    for producto in catalogo:
        categoria = producto["categoria"]
        if categoria not in conteo_categorias:
            conteo_categorias[categoria] = 0
        conteo_categorias[categoria] += 1

    print("\nPRODUCTOS (" + str(len(catalogo)) + " en total):")
    for categoria, cantidad in conteo_categorias.items():
        print("  " + categoria + ": " + str(cantidad) + " productos")

    print("\nEJEMPLO DE PRODUCTO (primero del catálogo):")
    primer_producto = catalogo[0]
    for campo, valor in primer_producto.items():
        print("  " + campo + ": " + str(valor))

    print("\nSUCURSALES (" + str(len(sucursales)) + " en total):")
    for sucursal in sucursales:
        print("  " + sucursal["codigo"] + " — " + sucursal["nombre"] + " (" + sucursal["zona"] + ")")

    print("\nARCHIVOS GENERADOS:")
    print("  productos.json")
    print("  sucursales.json")
    print("="*60 + "\n")


# ─────────────────────────────────────────────────────────────────────────────
# EJECUCIÓN PRINCIPAL
# Solo se ejecuta cuando corres: python generar_dataset.py
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("Generando catálogo de productos y lista de sucursales...")

    # Crear catálogo de 25 productos
    catalogo_productos = crear_catalogo_productos()

    # Crear lista de 18 sucursales
    lista_sucursales = crear_lista_sucursales()

    # Guardar en archivos JSON
    guardar_json(catalogo_productos, "productos.json")
    guardar_json(lista_sucursales,   "sucursales.json")

    # Mostrar resumen para verificar
    mostrar_resumen(catalogo_productos, lista_sucursales)
