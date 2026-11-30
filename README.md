# FinGuard Lakehouse

Proyecto final **DP-750 (Práctica 17)** · Eric Emmanuel Ramírez Duanca · Máster en Inteligencia Artificial y Big Data, Tajamar.

## 1. Descripción

Pipeline de ingeniería de datos en **Databricks** para el procesamiento incremental de clientes y transacciones bancarias con detección de fraude. Genera dos lotes diarios sintéticos (`dia_1` y `dia_2`), ingiere ficheros CSV y JSON en Unity Catalog, valida la calidad aislando errores en cuarentena, consolida cambios con `MERGE INTO` en Delta Lake, publica **3 Data Marts** en Gold protegidos con *Column Masking* y orquesta todo el flujo mediante un **Lakeflow Job** con 12 pruebas automáticas integradas.

**Fuente de datos:** Datos sintéticos deterministas (`random.seed(42)`) sin información personal real ni credenciales en el repositorio.

| Bloque DP-750 | Qué se implementa | Evidencia (`docs/capturas/`) |
| :--- | :--- | :--- |
| **A · Entorno y Unity Catalog** | Catálogo `fintech_dp750`, 3 esquemas Medallion, Volume `raw_landing`, tablas administradas, vista y cómputo Serverless | `01`, `02` |
| **B · Seguridad y gobierno** | *Column Masking* (IBAN y email), vista restringida `v_alertas_analistas`, `GRANT`/`REVOKE`, comentarios, etiquetas (`TAGS`) y linaje | `08`, `09`, `10` |
| **C · Ingesta y transformación** | CSV + JSON → Bronze → Silver → Gold con PySpark y Spark SQL (limpieza, conversión a EUR, `JOIN` y reglas de fraude) | `03`, `04`, `06`, `07` |
| **D · Delta e incremental** | `MERGE INTO` por clave de negocio (`dia_1` → `dia_2`), `DESCRIBE HISTORY`, actualización de estados/segmentos y 3 Data Marts | `15`, `16` |
| **E · Calidad y errores** | 5 reglas de rechazo, tabla `silver.transacciones_cuarentena` con motivos y `gold.metricas_calidad` | `05`, `15` |
| **F · Orquestación** | Lakeflow Job `finguard_pipeline_dp750` de 5 tareas, parámetro `lote`, reintentos y prueba de fallo controlado (`dia_99`) | `12`, `13`, `14` |
| **G · Optimización** | Medición Antes vs. Después con Liquid Clustering (`tx_date`, `status`), `OPTIMIZE FULL` y poda de columnas | `17` |
| **H · Ciclo de vida (parcial)** | Repositorio GitHub, notebooks parametrizados, 12 pruebas automáticas (`06_tests`) integradas en el Job y pasos de reproducción (sin Asset Bundles ni CI/CD) | `11`, `13` |

**Documentación:** [Informe técnico (Markdown)](docs/proyecto.md) · [Informe técnico (PDF)](docs/proyecto.pdf) · [Configuración del Job](jobs/configuracion.md) · [Presentación](presentation/dp750-project.pptx)

---

## 2. Arquitectura

![Arquitectura FinGuard Lakehouse](docs/arquitectura.png)

| Notebook (`notebooks/`) | Función |
| :--- | :--- |
| `00_setup_y_datos.py` | Crea catálogo, esquemas (`bronze`, `silver`, `gold`), Volume y genera los ficheros sintéticos de `dia_1` y `dia_2`. |
| `01_ingesta_bronze.py` | Ingesta idempotente de CSV y JSON desde `raw_landing/{lote}` añadiendo metadatos de carga. |
| `02_calidad_y_silver.py` | Limpieza, deduplicación, 5 reglas de calidad (cuarentena), conversión a EUR y `MERGE INTO` en Silver. |
| `03_datamarts_gold.py` | Construye los 3 Data Marts analíticos y publica las métricas de calidad en Gold. |
| `04_seguridad_y_gobierno.py` | Aplica comentarios, etiquetas `pii`, funciones de *Column Masking*, vista restringida y `GRANT`/`REVOKE`. |
| `05_optimizacion.py` | Benchmark Antes/Después de Liquid Clustering + `OPTIMIZE FULL` y guarda métricas en `gold.metricas_optimizacion`. |
| `06_tests.py` | Ejecuta 12 pruebas automáticas de integridad, reconciliación financiera y seguridad; detiene el Job si alguna falla. |
| `07_verificacion_incremental.py` | Consultas de verificación de `dia_2`, `DESCRIBE HISTORY` y evolución de clientes/transacciones. |

---

## 3. Tecnologías

* **Databricks (Free Edition)** con cómputo **Serverless**
* **Unity Catalog:** catálogo, esquemas, Volume, tablas administradas, vista, funciones SQL de masking, privilegios, etiquetas y linaje
* **Delta Lake:** `MERGE INTO`, `DESCRIBE HISTORY`, `DESCRIBE DETAIL`, Liquid Clustering y `OPTIMIZE FULL`
* **PySpark, Spark SQL y Python**
* **Lakeflow Jobs**
* **GitHub**

---

## 4. Instalación y reproducción

### Requisitos
* Workspace de Databricks con Unity Catalog y cómputo Serverless.
* Permiso para crear catálogos (si el entorno limita esta acción, cambiar `CATALOG = "fintech_dp750"` por `"workspace"`).

### Pasos
1. Importa la carpeta `notebooks/` en tu workspace dentro de `dp750-finguard`.
2. Ejecuta `00_setup_y_datos.py` una sola vez (crea la estructura y los ficheros de `dia_1` y `dia_2`).
3. Ejecuta en orden `01` → `02` → `03` → `04` → `06` con el valor por defecto `lote = dia_1`.
4. Crea el Lakeflow Job `finguard_pipeline_dp750` siguiendo [`jobs/configuracion.md`](jobs/configuracion.md) con el parámetro de Job `lote = dia_2` y ejecútalo (carga incremental).
5. Lanza el Job con **Run now with different settings** cambiando `lote = dia_99` para verificar el fallo controlado y los reintentos.
6. Ejecuta `07_verificacion_incremental.py` para comprobar el `MERGE INTO` y `DESCRIBE HISTORY`.
7. Ejecuta `05_optimizacion.py` una sola vez para registrar la comparativa Antes/Después.

### Parámetros
| Parámetro | Valor por defecto | Valores admitidos | Uso |
| :--- | :--- | :--- | :--- |
| `lote` | `dia_1` (en notebooks) / `dia_2` (en Job) | `dia_1`, `dia_2`, `dia_99` (fallo) | Controla el lote procesado en `01`, `02` y `06`. |
| `catalogo` | `fintech_dp750` | Nombre de catálogo | Catálogo destino en `04` y `06`. |
| `grupo` | `account users` | Grupo de cuenta | Grupo receptor de `GRANT`/`REVOKE` en `04`. |

---

## 5. Resumen de resultados reales

### Cargas incrementales y calidad
| Lote | Leídos | Duplicados lote | Rechazados | Válidos | Tasa de calidad |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `dia_1` | 200 | 3 | 12 | 185 | 93,91 % |
| `dia_2` | 82 | 0 | 4 | 78 | 95,12 % |

* **`silver.clientes`:** 50 filas tras `dia_1` → **55 filas** tras `dia_2` (+5 nuevos, 5 actualizados de `Standard` a `Premium`).
* **`silver.transacciones`:** 185 filas tras `dia_1` → **245 filas** tras `dia_2` (+60 nuevas, 10 duplicados de `dia_1` ignorados, 8 estados actualizados vía `MERGE INTO`).
* **`silver.transacciones_cuarentena`:** 12 filas tras `dia_1` → **16 filas** tras `dia_2`.
* **`gold.dm_alertas_fraude`:** 10 alertas tras `dia_1` → **16 alertas** tras `dia_2` (0 visibles en `gold.v_alertas_analistas` para usuarios fuera de `finguard_admins`).

### Lakeflow Job (`finguard_pipeline_dp750`)
| Ejecución | Parámetro | Resultado | Duración acumulada tareas |
| :--- | :--- | :--- | :--- |
| Carga incremental | `lote = dia_2` | **Succeeded** (5/5 tareas, 12/12 tests `PASS`) | 1 min 38 s (`18s + 26s + 17s + 20s + 17s`) |
| Prueba de error | `lote = dia_99` | **Failed** en `01_ingesta_bronze` tras reintentos; 4 tareas posteriores bloqueadas | — |

### Optimización (`silver.transacciones`)
| Fase | Ficheros Delta | Tamaño (bytes) | Tiempos en cliente (s) | Mediana (s) |
| :--- | :---: | :---: | :---: | :---: |
| **ANTES** (`SELECT *`, sin clustering) | 2 | 15.033 | `1,368` · `0,670` · `0,703` | **0,703** |
| **DESPUÉS** (Liquid Clustering + `OPTIMIZE FULL` + poda) | 1 | 10.020 | `0,736` · `0,713` · `0,778` | **0,736** |

`OPTIMIZE FULL` compactó la tabla a **1 único fichero (-50 %)** reduciendo su tamaño un **33,3 %**. La latencia no mejora de forma significativa al tratarse de una tabla pequeña (~10 KB) dominada por el tiempo de planificación Serverless.

---

## 6. Estructura del repositorio

```text
dp750-finguard/
├── README.md
├── .gitignore
├── docs/
│   ├── arquitectura.png
│   ├── proyecto.md
│   ├── proyecto.pdf
│   └── capturas/                # Evidencias 01 a 17
├── jobs/
│   └── configuracion.md
├── notebooks/
│   ├── 00_setup_y_datos.py
│   ├── 01_ingesta_bronze.py
│   ├── 02_calidad_y_silver.py
│   ├── 03_datamarts_gold.py
│   ├── 04_seguridad_y_gobierno.py
│   ├── 05_optimizacion.py
│   ├── 06_tests.py
│   └── 07_verificacion_incremental.py
└── presentation/
    └── dp750-project.pptx
```
