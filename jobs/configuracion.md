# Configuración del Lakeflow Job — `finguard_pipeline_dp750`

Documentación de configuración manual y pruebas de ejecución del pipeline automatizado (Bloque F de la certificación DP-750).

## 1. Parámetros generales del Job

* **Nombre del Job:** `finguard_pipeline_dp750`
* **Cómputo:** `Default Automated Compute` (**Serverless**)
* **Programación (*Schedule*):** Ninguna (ejecución manual bajo demanda para evitar consumo innecesario en la cuenta).
* **Job parameters:**
  * `lote` = `dia_2` *(propagado automáticamente a los widgets homónimos de los notebooks).*

## 2. Grafo de tareas y dependencias

| Orden | Task name | Notebook (`dp750-finguard/...`) | Depende de | Política de reintentos |
| :---: | :--- | :--- | :--- | :--- |
| 1 | `01_ingesta_bronze` | `01_ingesta_bronze` | *(inicio)* | `10 sec delay`, hasta `3x` reintentos (4 intentos totales) |
| 2 | `02_calidad_y_silver` | `02_calidad_y_silver` | `01_ingesta_bronze` | Sin reintentos |
| 3 | `03_datamarts_gold` | `03_datamarts_gold` | `02_calidad_y_silver` | Sin reintentos |
| 4 | `04_seguridad_y_gobierno` | `04_seguridad_y_gobierno` | `03_datamarts_gold` | Sin reintentos |
| 5 | `05_tests_validacion` | `06_tests` | `04_seguridad_y_gobierno` | Sin reintentos |

> **Nota de diseño:** Ubicar `04_seguridad_y_gobierno` después de `03_datamarts_gold` asegura que los comentarios, etiquetas (`TAGS`) y máscaras de columnas PII se reapliquen automáticamente cada vez que se sobrescriben los Data Marts de Gold.

## 3. Pruebas de ejecución verificadas

### Ejecución 1 — Carga incremental exitosa (`lote = dia_2`)
* **Resultado:** `Succeeded` (5 de 5 tareas completadas; 12 de 12 pruebas automáticas en `PASS`).
* **Desglose de tiempos:**
  * `01_ingesta_bronze`: `18 s`
  * `02_calidad_y_silver`: `26 s`
  * `03_datamarts_gold`: `17 s`
  * `04_seguridad_y_gobierno`: `20 s`
  * `05_tests_validacion`: `17 s`
* **Evidencia:** `docs/capturas/13_job_dia2_ok.png`

### Ejecución 2 — Fallo controlado (`lote = dia_99`)
* **Método:** Lanzado mediante **Run now with different settings** sobrescribiendo `lote = dia_99`.
* **Comportamiento verificado:** `01_ingesta_bronze` falla al no existir `/Volumes/fintech_dp750/bronze/raw_landing/dia_99`, ejecuta los reintentos configurados y finaliza en estado `Failed`. Las 4 tareas dependientes no se ejecutan (`Upstream failed` / `Skipped`), protegiendo las capas Silver y Gold frente a cargas inconsistentes.
* **Evidencia:** `docs/capturas/14_job_fallo_dia99.png`