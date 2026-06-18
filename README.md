# Prototipo de Laboratorio — Store and Forward vs Modelo Sincrónico

**Tesis de Ingeniería de Sistemas**  
Comparación de arquitecturas de comunicación bajo condiciones de red inestable  
Contexto: empresas retail ecuatorianas con sucursales distribuidas

---

## Descripción

Este prototipo simula dos arquitecturas de comunicación para el registro de transacciones de inventario en una red de 18 sucursales retail:

- **Modelo Asíncrono (Store and Forward):** cuando no hay red, la transacción se almacena localmente en SQLite y se reenvía automáticamente a RabbitMQ cuando la conexión se restaura. Garantiza cero pérdida de datos.

- **Modelo Sincrónico:** intenta enviar la transacción directamente a RabbitMQ. Si falla tras reintentos, la transacción se pierde permanentemente.

El experimento mide el impacto de 4 niveles de pérdida de paquetes (simulados con Clumsy) sobre la tasa de entrega y el valor económico en riesgo.

---

## Resultados del Experimento

| Escenario | Store and Forward | Sincrónico — Perdidas | Valor económico perdido |
|---|---|---|---|
| ESTABLE (0%) | 100% entregadas | 0% | $0.00 |
| INESTABLE_10 (10%) | 100% entregadas | 0% | $0.00 |
| INESTABLE_30 (30%) | 100% entregadas | **81%** | **$273,108.45** |
| INESTABLE_50 (50%) | 100% entregadas | **99.5%** | **$461,748.25** |

> Con 30% de pérdida de paquetes, el modelo sincrónico pierde 8 de cada 10 transacciones.  
> El patrón Store and Forward mantiene 0% de pérdida en todos los escenarios.

---

## Stack Tecnológico

| Componente | Tecnología |
|---|---|
| Lenguaje | Python 3.14 |
| Message Broker | RabbitMQ 4.3.0 |
| Persistencia local | SQLite 3 |
| Persistencia central | SQLite 3 |
| Simulación de red | Clumsy 0.3 (Windows) |
| Análisis de datos | pandas |
| Visualización | matplotlib |

---

## Requisitos Previos

1. **Python 3.10+** — [python.org](https://www.python.org)
2. **RabbitMQ** corriendo en `localhost:5672` con credenciales `guest/guest`
   - Descarga: [rabbitmq.com](https://www.rabbitmq.com/download.html)
3. **Clumsy 0.3** para simular pérdida de paquetes (solo Windows)
   - Descarga: [jagt.github.io/clumsy](https://jagt.github.io/clumsy/)
4. Dependencias Python:

```bash
pip install pika matplotlib pandas
```

---

## Instalación

```bash
git clone <url-del-repositorio>
cd prototipo_inventario
pip install pika matplotlib pandas
```

---

## Estructura del Proyecto

```
prototipo_inventario/
├── generar_dataset.py        # Genera catálogo de 25 productos y 18 sucursales
├── app_movil.py              # Modelo Store and Forward (asíncrono)
├── app_movil_sincrono.py     # Modelo sincrónico (sin almacenamiento local)
├── erp_central.py            # Consumidor RabbitMQ — ERP central
├── migrar_schema.py          # Crea y puebla el esquema de inventario_erp.db
├── poblar_metricas.py        # Calcula e inserta métricas del experimento
├── generar_graficos.py       # Genera gráficas comparativas en resultados/
├── productos.json            # Catálogo generado (25 productos EAN-13)
├── sucursales.json           # Lista de 18 sucursales
├── log_transacciones.csv     # Log del modelo Store and Forward
├── log_transacciones_sincrono.csv  # Log del modelo sincrónico
└── resultados/
    ├── grafica_01_tasa_entrega.png
    ├── grafica_02_transacciones_perdidas.png
    ├── grafica_03_latencia_promedio.png
    └── grafica_04_tabla_resumen.png
```

---

## Cómo Reproducir el Experimento

### Paso 1 — Generar el dataset

```bash
python generar_dataset.py
```

### Paso 2 — Preparar la base de datos ERP

```bash
python migrar_schema.py
```

### Paso 3 — Iniciar el ERP (mantener corriendo en terminal separada)

```bash
python erp_central.py
```

### Paso 4 — Ejecutar los 4 escenarios

Para cada escenario edita `ESCENARIO_RED` en `app_movil.py` y `app_movil_sincrono.py`:

| Escenario | `ESCENARIO_RED` | Clumsy Drop |
|---|---|---|
| 1 | `"ESTABLE"` | 0% (desactivado) |
| 2 | `"INESTABLE_10"` | 10% |
| 3 | `"INESTABLE_30"` | 30% |
| 4 | `"INESTABLE_50"` | 50% |

```bash
# Modelo Store and Forward
python app_movil.py

# Modelo sincrónico (mismo escenario)
python app_movil_sincrono.py
```

### Paso 5 — Calcular métricas y generar gráficas

```bash
python poblar_metricas.py
python generar_graficos.py
```

Las gráficas se guardan en `resultados/`.

---

## Catálogo de Productos

25 productos sintéticos en 7 categorías con códigos EAN-13 internos (prefijo 200):

| Categoría | Productos | Rango de precio |
|---|---|---|
| Bebidas | Agua, Jugo, Gaseosa | $0.15 – $1.20 |
| Abarrotes | Arroz, Aceite, Sal, Fideos, Atún, Azúcar | $0.45 – $2.50 |
| Lácteos | Leche, Yogur, Queso, Mantequilla | $0.95 – $3.80 |
| Cuidado Personal | Jabón, Shampoo | $0.85 – $4.20 |
| Limpieza | Papel higiénico, Detergente, Desinfectante | $3.90 – $5.50 |
| Electrónica | Licuadora, Plancha, Televisor | $38.50 – $285.00 |
| Muebles y Hogar | Colchón, Cocina, Refrigeradora, Aire acondicionado | $320.00 – $1,600.00 |

---

## Sucursales

18 sucursales distribuidas en 3 zonas geográficas:

| Zona | Sucursales | Conectividad |
|---|---|---|
| URBANA | SUC_01 – SUC_06 | ALTA |
| PERIFERICA | SUC_07 – SUC_13 | MEDIA |
| RURAL | SUC_14 – SUC_18 | BAJA |

---

## Tipos de Movimiento de Inventario

`ENTRADA` · `SALIDA` · `TRASPASO_ENTRADA` · `TRASPASO_SALIDA` · `AJUSTE_POSITIVO` · `AJUSTE_NEGATIVO` · `RESERVA` · `NOTA_CREDITO`

---

## Notas Metodológicas

- Los códigos EAN-13 son **sintéticos** (prefijo 200, reservado para uso interno según GS1). No corresponden a productos reales.
- Los datos de empresas y sucursales son **completamente ficticios**.
- Clumsy actúa a nivel de driver de red en Windows, simulando condiciones reales de inestabilidad.
- El experimento usa 200 transacciones por escenario por modelo (800 total para el modelo sincrónico).
- La latencia del modelo async en escenarios inestables incluye el tiempo de espera en SQLite hasta el reenvío (FORWARD).

---

## Licencia

Proyecto académico — Universidad · Ingeniería de Sistemas · 2026  
Uso libre para fines educativos y de investigación.
