# FinGuard Lakehouse — Proyecto Final DP-750

**Autor:** Eric Emmanuel Ramírez Duanca  
**Programa:** Máster en Inteligencia Artificial y Big Data — Tajamar  
**Práctica:** Práctica 17 — Proyecto Final DP-750  
**Fecha:** 30 de noviembre de 2026  
**Repositorio GitHub:** `https://github.com/Ericroblw/dp750-finguard`  
**Certificación de referencia:** Microsoft DP-750 — Azure Databricks Data Engineer Associate

---

## 1. Objetivo del proyecto

Diseñar, implementar, validar y documentar una solución completa de ingeniería de datos sobre **Databricks** utilizando arquitectura **Medallion**, **Unity Catalog**, **Delta Lake** y **Lakeflow Jobs**. El sistema (**FinGuard**) procesa de forma incremental datos de clientes y transacciones bancarias, garantiza su calidad aislando registros corruptos en cuarentena, aplica controles de seguridad y gobierno sobre datos sensibles (PII), automatiza la ejecución de extremo a extremo con pruebas integradas y evalúa el impacto de técnicas de optimización de Delta Lake.

El proyecto cubre de forma práctica y demostrable los **8 bloques de competencias de la certificación DP-750 (A–H)** utilizando cómputo **Serverless** en Databricks Free Edition.

---

## 2. Caso de uso y fuentes de datos

### Escenario de negocio
Una entidad financiera recibe lotes diarios con información de clientes y operaciones bancarias procedentes de distintos canales. Los datos crudos presentan incidencias habituales en entornos reales: registros duplicados dentro del mismo fichero y entre días distintos, correos electrónicos sin normalizar, importes negativos o nulos, divisas no soportadas, referencias a clientes inexistentes y cambios de estado en transacciones previas (`PENDING` → `COMPLETED` o `REVERSED`) o de segmento comercial (`Standard` → `Premium`).

Además, el equipo de riesgos necesita detectar operaciones potencialmente fraudulentas (importes elevados o compras en el extranjero de madrugada) mientras el equipo de cumplimiento exige proteger la información personal identificable (IBAN y correo electrónico) y restringir la visibilidad de alertas críticas.

### Fuentes de datos utilizadas
Se han generado datos sintéticos reproducibles (`random.seed(42)`) mediante el notebook `00_setup_y_datos.py`, depositados directamente en un **Volume de Unity Catalog** (`/Volumes/fintech_dp750/bronze/raw_landing/`) divididos en dos jornadas operativas:

| Lote | Fichero | Formato | Registros | Contenido y casuística inyectada |
| :--- | :--- | :--- | :---: | :--- |
| `dia_1` | `clientes.csv` | CSV | 50 | Maestro inicial de clientes (3 correos con espacios y mayúsculas para validar limpieza). |
| `dia_1` | `transacciones.json` | JSON Lines | 200 | 175 operaciones normales (20 `PENDING`, 155 `COMPLETED`), 10 sospechosas de fraude, 12 corruptas y 3 duplicados internos. |
| `dia_2` | `clientes.csv` | CSV | 10 | 5 clientes nuevos (`CUST-0051` a `CUST-0055`) y 5 clientes existentes actualizados de `Standard` a `Premium`. |
| `dia_2` | `transacciones.json` | JSON Lines | 82 | 60 transacciones nuevas (6 de fraude), 10 duplicados exactos del Día 1, 8 cambios de estado (`PENDING` → 5 `COMPLETED`, 3 `REVERSED`) y 4 registros corruptos. |

Los 16 registros corruptos inyectados entre ambos lotes cubren todas las reglas de calidad: importes menores o iguales a 0, divisas no soportadas (`XXX`, `ZZZ`, `BTC`, `NULL`), `customer_id` nulo y claves de cliente inexistentes (`CUST-9999`, `CUST-8888`).

---

## 3. Diagrama de arquitectura

> *Diagrama principal del repositorio (`docs/arquitectura.png`):*  
> ![Diagrama de arquitectura FinGuard](./diagrama.png)

```text
                    [Generación de Lotes: dia_1 / dia_2]
                        clientes.csv + transacciones.json
                                       │
                                       ▼
                Unity Catalog Volume: fintech_dp750.bronze.raw_landing
                                       │
           ┌───────────────────────────┴───────────────────────────┐
           │                 LAKEFLOW JOB (finguard_pipeline_dp750)│
           │                     Parámetro global: lote            │
           │                                                       │
           │  [1] 01_ingesta_bronze (Retries: 1x-3x)               │
           │      └─► bronze.clientes_raw / bronze.transacciones_raw
           │                                                       │
           │  [2] 02_calidad_y_silver                              │
           │      ├─► Reglas de calidad ──► silver.transacciones_cuarentena
           │      ├─► Métricas por lote ──► silver.auditoria_calidad
           │      └─► Deduplicación + MERGE INTO                   │
           │          └─► silver.clientes / silver.transacciones   │
           │                                                       │
           │  [3] 03_datamarts_gold                                │
           │      └─► gold.dm_resumen_diario                       │
           │      └─► gold.dm_alertas_fraude                       │
           │      └─► gold.dm_perfil_clientes                      │
           │      └─► gold.metricas_calidad                        │
           │                                                       │
           │  [4] 04_seguridad_y_gobierno                          │
           │      └─► Column Masking (IBAN/Email), Tags, Comentarios
           │      └─► Vista restringida: gold.v_alertas_analistas  │
           │      └─► GRANT / REVOKE sobre grupo de consumo        │
           │                                                       │
           │  [5] 06_tests (12 validaciones automáticas)           │
           │      └─► Falla el Job si alguna aserción no se cumple │
           └───────────────────────────────────────────────────────┘
                                       │
                                       ▼
           [Análisis puntual] 05_optimizacion (Liquid Clustering + OPTIMIZE)
                              └─► gold.metricas_optimizacion
```

---

## 4. Modelo y estructura de los datos

Toda la solución se organiza bajo el catálogo **`fintech_dp750`** en **Unity Catalog** siguiendo la arquitectura Medallion (`bronze`, `silver`, `gold`) con tablas administradas (*managed*) en formato **Delta Lake**, elegidas para delegar en Databricks la gestión del almacenamiento, el control transaccional ACID y la evolución del ciclo de vida de los ficheros.

| Capa / Esquema | Objeto | Tipo | Clave / Grano | Descripción |
| :--- | :--- | :--- | :--- | :--- |
| `bronze` | `raw_landing` | Volume | Carpeta por lote | Zona de aterrizaje para los ficheros CSV y JSON de `dia_1` y `dia_2`. |
| `bronze` | `clientes_raw` | Tabla Delta | Registro crudo | Ingesta fiel de `clientes.csv` con `lote_origen`, `fecha_ingesta` y `archivo_origen`. |
| `bronze` | `transacciones_raw` | Tabla Delta | Registro crudo | Ingesta fiel de `transacciones.json` con metadatos de trazabilidad. |
| `silver` | `clientes` | Tabla Delta | `customer_id` | Maestro limpio (emails normalizados) y actualizado mediante `MERGE INTO`. |
| `silver` | `transacciones` | Tabla Delta | `tx_id` | Transacciones validadas, deduplicadas, convertidas a EUR (`amount_eur`) y actualizadas incrementalmente. |
| `silver` | `transacciones_cuarentena` | Tabla Delta | Registro rechazado | Filas que incumplen reglas de calidad, enriquecidas con `motivo_rechazo` y `fecha_rechazo`. |
| `silver` | `auditoria_calidad` | Tabla Delta | `lote_origen` | Resumen de volumen leído, duplicados internos, rechazos y tasa de calidad por lote. |
| `gold` | `dm_resumen_diario` | Tabla Delta | `tx_date`, `status`, `currency` | **Data Mart 1:** Volumen de operaciones, importe total y ticket medio en EUR. |
| `gold` | `dm_alertas_fraude` | Tabla Delta | `tx_id` | **Data Mart 2:** Operaciones sospechosas (`CRITICO` / `ALTO`) cruzadas con perfil de cliente. |
| `gold` | `dm_perfil_clientes` | Tabla Delta | `customer_id` | **Data Mart 3:** KPIs agregados por cliente con `iban` y `email` protegidos por *Column Masking*. |
| `gold` | `v_alertas_analistas` | Vista SQL | `tx_id` | Vista gobernada que oculta las alertas `CRITICO` a usuarios ajenos a `finguard_admins`. |
| `gold` | `metricas_calidad` | Tabla Delta | `lote_origen` | Capa de consumo de las métricas de auditoría por lote. |
| `gold` | `metricas_optimizacion` | Tabla Delta | `fase` | Comparativa Antes/Después de ficheros, bytes y latencias (Bloque G). |

---

## 5. Bloques DP-750 implementados

| Bloque | Competencia demostrada | Implementación concreta en FinGuard |
| :--- | :--- | :--- |
| **A. Entorno y Unity Catalog** | Cómputo y organización de objetos | Uso justificado de cómputo **Serverless** (arranque rápido, sin gestión de infraestructura ni costes fijos por VMs), catálogo `fintech_dp750`, 3 esquemas Medallion, Volume `raw_landing`, tablas Delta *managed* y vistas. |
| **B. Seguridad y gobierno** | Control de acceso, PII, metadatos y linaje | Funciones SQL de **Column Masking** (`mask_iban`, `mask_email`), vista restringida `v_alertas_analistas`, comentarios descriptivos, etiquetas (`TAGS`) de clasificación `pii`, sentencias `GRANT`/`REVOKE` y trazabilidad mediante **Lineage** automático. |
| **C. Ingesta y transformación** | Procesamiento con PySpark y SQL | Lectura de CSV y JSON con captura de `_metadata.file_path`, tipado estricto, limpieza de strings/emails, normalización de divisas (`USD`/`GBP` → `EUR`), `JOIN` de enriquecimiento y derivación de reglas de riesgo. |
| **D. Delta Lake e incremental** | Cargas incrementales y modelado | Ingesta idempotente en Bronze, `MERGE INTO` por clave de negocio en `silver.clientes` y `silver.transacciones` (Día 1 → Día 2), trazabilidad de versiones mediante `DESCRIBE HISTORY` y publicación de 3 Data Marts en Gold. |
| **E. Calidad y errores** | Control de calidad y cuarentena | 5 reglas explícitas de validación (claves no nulas, `amount > 0`, divisa permitida, integridad referencial contra `silver.clientes`), desvío de errores a `silver.transacciones_cuarentena` con motivo y cálculo de métricas por lote. |
| **F. Orquestación** | Lakeflow Jobs y gestión de fallos | Job `finguard_pipeline_dp750` con 5 tareas encadenadas, parámetro global `lote`, política de reintentos automáticos en ingesta y verificación de fallo controlado (`lote = dia_99`) deteniendo las tareas dependientes. |
| **G. Optimización** | Medición Antes vs. Después | Evaluación real sobre `silver.transacciones` aplicando **Liquid Clustering** (`tx_date`, `status`), `OPTIMIZE FULL` y poda de columnas, registrando ficheros, bytes y mediana de 3 ejecuciones. |
| **H. Ciclo de vida (parcial)** | Pruebas automáticas y reproducibilidad | Repositorio versionado en GitHub, notebooks parametrizados, suite de **12 pruebas automáticas** (`06_tests.py`) integrada como puerta de calidad final del Job y pasos documentados de reproducción (sin Asset Bundles ni CI/CD). |

---

## 6. Fragmentos de código y configuraciones clave

### 6.1 Configuración de Unity Catalog (`00_setup_y_datos.py`)
```python
CATALOG = "fintech_dp750"
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.bronze COMMENT 'Capa de ingesta cruda sin transformar'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver COMMENT 'Capa limpia, deduplicada y validada'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.gold   COMMENT 'Data Marts analíticos y métricas de calidad'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.raw_landing COMMENT 'Zona de aterrizaje de archivos CSV y JSON por lote'")
```

### 6.2 Reglas de calidad y `MERGE INTO` incremental (`02_calidad_y_silver.py`)
```python
df_evaluado = (
    df_tx_dedup
    .join(df_cli_ids, df_tx_dedup.customer_id == df_cli_ids.valid_cid, "left")
    .withColumn(
        "motivo_rechazo",
        F.when(F.col("tx_id").isNull(), "tx_id nulo")
         .when(F.col("customer_id").isNull(), "customer_id nulo")
         .when(F.col("amount").isNull() | (F.col("amount") <= 0), "importe invalido (<= 0)")
         .when(F.col("currency").isNull() | (~F.col("currency").isin("EUR", "USD", "GBP")), "divisa no soportada")
         .when(F.col("valid_cid").isNull(), "cliente inexistente")
         .otherwise(F.lit(None))
    )
)

spark.sql(f"""
    MERGE INTO {tabla_tx} AS t
    USING vw_tx_stage AS s
    ON t.tx_id = s.tx_id
    WHEN MATCHED AND (s.updated_at > t.updated_at OR s.status <> t.status) THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
```

### 6.3 Enmascaramiento dinámico PII y vista restringida (`04_seguridad_y_gobierno.py`)
```sql
CREATE OR REPLACE FUNCTION fintech_dp750.gold.mask_iban(iban STRING)
RETURNS STRING
RETURN CASE
    WHEN is_account_group_member('finguard_admins') THEN iban
    ELSE CONCAT(LEFT(iban, 4), ' **** **** **** ', RIGHT(iban, 4))
END;

ALTER TABLE fintech_dp750.gold.dm_perfil_clientes
ALTER COLUMN iban SET MASK fintech_dp750.gold.mask_iban;

CREATE OR REPLACE VIEW fintech_dp750.gold.v_alertas_analistas AS
SELECT * FROM fintech_dp750.gold.dm_alertas_fraude
WHERE is_account_group_member('finguard_admins') OR nivel_riesgo <> 'CRITICO';
```

### 6.4 Optimización física en Delta Lake (`05_optimizacion.py`)
```sql
ALTER TABLE fintech_dp750.silver.transacciones CLUSTER BY (tx_date, status);
OPTIMIZE fintech_dp750.silver.transacciones FULL;
```

---

## 7. Calidad, seguridad, automatización y optimización

### 7.1 Calidad de datos (Bloque E)
Antes de consolidar datos en `silver.transacciones`, se deduplica el lote entrante mediante función ventana (`row_number()` ordenado por `updated_at DESC`) y se evalúan 5 reglas de negocio:
1. `tx_id` no nulo.
2. `customer_id` no nulo.
3. `amount` estrictamente mayor que `0`.
4. `currency` dentro del dominio permitido `('EUR', 'USD', 'GBP')`.
5. Integridad referencial: el `customer_id` debe existir en `silver.clientes`.

Los registros que incumplen cualquier regla no detienen el flujo ni contaminan Silver: se desvían a `silver.transacciones_cuarentena` con el motivo exacto y se consolidan en `gold.metricas_calidad`.

| Lote | Leídos | Duplicados internos | Rechazados (cuarentena) | Válidos procesados | Tasa de calidad |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `dia_1` | 200 | 3 | 12 | 185 | 93,91 % |
| `dia_2` | 82 | 0 | 4 | 78 | 95,12 % |

### 7.2 Seguridad y gobierno (Bloque B)
* **Protección PII:** las columnas `iban` y `email` de `gold.dm_perfil_clientes` aplican máscaras dinámicas (`ES** **** **** **** 1234` y `cl****@finguard.es`) a cualquier usuario fuera del grupo `finguard_admins`, además de llevar comentarios descriptivos y etiquetas `pii = 'true'`.
* **Control de filas por vista:** `gold.v_alertas_analistas` filtra automáticamente las alertas con `nivel_riesgo = 'CRITICO'` (16 registros en la tabla base frente a 0 visibles en la vista para usuarios estándar).
* **Principio de mínimo privilegio:** se conceden permisos `USE CATALOG`, `USE SCHEMA` (solo `gold`) y `SELECT` sobre los objetos autorizados, revocando privilegios sobre `bronze`, `silver` y `dm_alertas_fraude`.
* **Reaplicación automática:** al ejecutarse `04_seguridad_y_gobierno` como tarea 4 dentro del Lakeflow Job inmediatamente después de `03_datamarts_gold`, se garantiza que los metadatos, etiquetas y máscaras permanecen activos tras cada actualización de Gold.

### 7.3 Orquestación y pruebas automáticas (Bloques F y H)
El Lakeflow Job **`finguard_pipeline_dp750`** coordina 5 tareas secuenciales sobre cómputo Serverless:
1. `01_ingesta_bronze` *(18 s, con reintentos configurados)*
2. `02_calidad_y_silver` *(26 s)*
3. `03_datamarts_gold` *(17 s)*
4. `04_seguridad_y_gobierno` *(20 s)*
5. `05_tests_validacion` → ejecuta `06_tests` *(17 s, 12 aserciones)*

La ejecución completa del lote incremental `dia_2` finalizó correctamente (**5 de 5 tareas en verde**, duración acumulada de tareas **1 min 38 s**). Posteriormente se provocó un error controlado lanzando el Job con `lote = dia_99`: la tarea `01_ingesta_bronze` falló por ruta inexistente tras agotar los reintentos y Databricks bloqueó automáticamente las 4 tareas posteriores, evitando corrupción en Silver y Gold.

### 7.4 Optimización de carga de trabajo (Bloque G)
Se ejecutó el benchmark en `05_optimizacion.py` sobre `fintech_dp750.silver.transacciones` tras completar las dos cargas (`dia_1` y `dia_2`), midiendo 3 ejecuciones consecutivas en cliente antes y después de activar **Liquid Clustering (`tx_date`, `status`)**, ejecutar `OPTIMIZE FULL` y sustituir `SELECT *` por una consulta agregada con poda de columnas:

| Fase | Estrategia | Ficheros Delta | Tamaño tabla (bytes) | Tiempos en cliente (s) | Mediana (s) |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **ANTES** | `SELECT *` sin clustering ni compactación | 2 | 15.033 | `1,368` · `0,670` · `0,703` | **0,703** |
| **DESPUÉS** | Liquid Clustering (`tx_date`, `status`) + `OPTIMIZE FULL` + poda de columnas | 1 | 10.020 | `0,736` · `0,713` · `0,778` | **0,736** |

**Interpretación técnica:**
* **Mejora física real en almacenamiento:** `OPTIMIZE FULL` + Liquid Clustering compactó los 2 ficheros generados por los lotes `dia_1` y `dia_2` en **1 único fichero Parquet (-50 %)** y redujo el tamaño físico de la tabla en **5.013 bytes (-33,3 %)**.
* **Ausencia de mejora en latencia:** la mediana pasó de `0,703 s` a `0,736 s` (variación no significativa de +33 ms). Con un volumen reducido de 245 filas (~10–15 KB), el tiempo de respuesta está dominado por la sobrecarga de planificación/red del entorno Serverless y la agregación `GROUP BY` de la consulta optimizada, mientras que el primer tiempo de `ANTES` (`1,368 s`) refleja únicamente el calentamiento inicial de caché. En escenarios productivos con millones de registros y múltiples ficheros, el *data skipping* de Liquid Clustering y la compactación sí producen reducciones notables de I/O.

---

## 8. Evidencias de ejecución y resultados

### 8.1 Configuración de Unity Catalog, datos y Bronze (Día 1)
* **Árbol de Unity Catalog (`fintech_dp750`, esquemas y Volume `raw_landing`):**  
  ![Unity Catalog](./images/01_unity_catalog.png)
* **Generación determinista de lotes `dia_1` y `dia_2`:**  
  ![Setup y datos](./images/02_setup_datos.png)
* **Ingesta inicial en Bronze (`clientes_raw`: 50, `transacciones_raw`: 200):**  
  ![Bronze Día 1](./images/03_bronze_dia1.png)

### 8.2 Limpieza, cuarentena y Data Marts Gold (Día 1)
* **Conteos Silver tras `dia_1` (50 clientes, 185 transacciones válidas, 12 en cuarentena):**  
  ![Silver Día 1](./images/04_silver_dia1.png)
* **Detalle de los 12 registros rechazados en `silver.transacciones_cuarentena`:**  
  ![Cuarentena Día 1](./images/05_cuarentena_dia1.png)
* **Data Mart 2 — Alertas de fraude (`gold.dm_alertas_fraude`):**  
  ![Alertas Día 1](./images/06_gold_alertas_dia1.png)
* **Data Mart 1 — Resumen diario (`gold.dm_resumen_diario`) previo a actualizaciones de Día 2:**  
  ![Resumen Día 1](./images/07_gold_resumen_dia1.png)

### 8.3 Seguridad, gobierno y linaje (Bloque B)
* **Column Masking activo sobre `iban` y `email` en `gold.dm_perfil_clientes`:**  
  ![Column Masking](./images/08_seguridad_masking.png)
* **Comparativa tabla completa vs. vista `v_alertas_analistas` y verificación `SHOW GRANTS`:**  
  ![Vista restringida y Grants](./images/09_seguridad_vista_grants.png)
* **Gráfico de linaje automático en Unity Catalog (`bronze` → `silver` → `gold`):**  
  ![Linaje Unity Catalog](./images/10_linaje.png)

### 8.4 Pruebas automáticas y orquestación con Lakeflow Job (Bloques F y H)
* **Suite de 12 pruebas automáticas superadas (`12/12 PASS`):**  
  ![Tests automáticos](./images/11_tests_dia1.png)
* **Diseño del grafo del Lakeflow Job `finguard_pipeline_dp750` (5 tareas + parámetro `lote`):**  
  ![Grafo del Job](./images/12_job_grafo.png)
* **Ejecución completa en verde para la carga incremental `dia_2` (5 de 5 tareas):**  
  ![Job Día 2 OK](./images/13_job_dia2_ok.png)
* **Prueba de fallo controlado con `lote = dia_99` (reintentos y bloqueo de tareas dependientes):**  
  ![Fallo controlado dia_99](./images/14_job_fallo_dia99.png)

### 8.5 Verificación incremental Delta Lake y optimización (Bloques D y G)

| Métrica | Tras `dia_1` | Tras `dia_2` | Comportamiento verificado |
| :--- | :---: | :---: | :--- |
| Filas en `silver.clientes` | 50 | 55 | +5 clientes nuevos y 5 actualizados (`Standard` → `Premium`). |
| Filas en `silver.transacciones` | 185 | 245 | +60 nuevas, 10 duplicados de Día 1 ignorados, 8 estados actualizados (`PENDING` → `COMPLETED`/`REVERSED`). |
| Filas en `silver.transacciones_cuarentena` | 12 | 16 | +4 registros corruptos de `dia_2` aislados con motivo. |
| Filas en `gold.dm_alertas_fraude` | 10 | 16 | +6 nuevas alertas detectadas en `dia_2`. |

* **Comparativa de auditoría, conteos finales y resumen diario actualizado tras `dia_2`:**  
  ![Verificación Día 2](./images/15_verificacion_dia2_merge.png)
* **Historial de versiones Delta (`DESCRIBE HISTORY`) mostrando `MERGE` (60 insertadas, 8 actualizadas) y clientes actualizados:**  
  ![Delta History](./images/16_delta_history.png)
* **Benchmark de optimización Antes vs. Después (`gold.metricas_optimizacion`):**  
  ![Resultados optimización](./images/17_optimizacion_resultados.png)

---

## 9. Problemas encontrados y soluciones

1. **Sobrescritura de parámetros entre nivel de Job y nivel de Tarea en Lakeflow Jobs:**  
   *Problema:* Al intentar lanzar el lote inexistente `dia_99` para probar el fallo controlado, el Job inicialmente siguió procesando el parámetro guardado en el nivel superior, y al declarar manualmente `lote = {{job.parameters.lote}}` en la tarea apareció el aviso de sobreescritura automática.  
   *Solución:* Se verificó que Databricks propaga automáticamente los *Job parameters* hacia los widgets homónimos del notebook, y se utilizó **Run now with different settings** (y la edición del parámetro de Job) para inyectar `lote = dia_99` y validar el fallo y los reintentos.

2. **Ruta de notebook duplicada en la tarea 4 del Job:**  
   *Problema:* Durante la configuración inicial del grafo del Job, la tarea `04_seguridad_y_gobierno` quedó apuntando por error al notebook `03_datamarts_gold`.  
   *Solución:* Se corrigió la referencia al notebook `04_seguridad_y_gobierno` antes de ejecutar el flujo definitivo de `dia_2`, verificando posteriormente mediante la prueba 11 de `06_tests` que el *Column Masking* quedaba correctamente reaplicado tras cada regeneración de Gold.

3. **Limitación de identidad única en Databricks Free Edition:**  
   *Problema:* Al disponer de una única cuenta de usuario sin creación de identidades secundarias en Account Console, no es posible iniciar sesión con un segundo usuario real para probar `GRANT`/`REVOKE`.  
   *Solución:* Se combinó el uso del grupo del sistema (`account users`) para demostrar `GRANT`/`REVOKE` y `SHOW GRANTS` con la condición `is_account_group_member('finguard_admins')` en el *Column Masking* y la vista restringida, permitiendo verificar en vivo el enmascaramiento PII y el filtrado de alertas críticas.

4. **Efecto de caché y tamaño reducido en el benchmark de optimización:**  
   *Problema:* Al trabajar con un dataset sintético ligero (~15 KB), los tiempos de ejecución Antes vs. Después no muestran una caída de latencia apreciable.  
   *Solución:* Se registraron 3 mediciones con mediana y las métricas físicas reales (`DESCRIBE DETAIL`), documentando tanto la reducción verificada de ficheros (-50 %) y bytes (-33,3 %) como la explicación técnica de por qué la latencia queda dominada por el arranque/planificación Serverless.

---

## 10. Conclusiones

La implementación de **FinGuard Lakehouse** demuestra de forma práctica y verificable un ciclo completo de ingeniería de datos en Databricks alineado con la certificación **DP-750**. El pipeline ingiere datos heterogéneos (CSV y JSON), separa registros inválidos en cuarentena, consolida cargas incrementales mediante `MERGE INTO` sin duplicidades ni pérdida de cambios, protege columnas sensibles con *Column Masking* y vistas gobernadas, valida automáticamente 12 aserciones de integridad tras cada ejecución y coordina todo el proceso desde un **Lakeflow Job** resiliente ante fallos.

### Limitaciones conocidas y mejoras futuras
* **Entorno mono-usuario:** validar la matriz de permisos con identidades independientes en un entorno empresarial Azure Databricks con Microsoft Entra ID.
* **Ingesta dinámica:** evolucionar el procesamiento por carpetas fijas (`dia_1`, `dia_2`) hacia **Auto Loader (`cloudFiles`)** o **Lakeflow Spark Declarative Pipelines** con *Expectations* nativas.
* **Despliegue automatizado:** incorporar **Databricks Asset Bundles (DAB)** y un flujo CI/CD con GitHub Actions para promocionar entre entornos `dev` y `prod`.
* **Volumen de prueba en Bloque G:** repetir el benchmark de Liquid Clustering con un dataset de varios millones de registros para cuantificar también la mejora de latencia por *data skipping*.

### Coste y seguridad
No se han almacenado contraseñas, tokens, claves ni datos personales reales en los notebooks ni en el repositorio de GitHub. Todo el proyecto se ha ejecutado bajo cómputo **Serverless** sin clústeres clásicos activos ni programaciones recurrentes (*schedules*) que generen consumo en segundo plano.