# Databricks notebook source
import time
import statistics
from pyspark.sql import Row

CATALOG = "fintech_dp750"  # Cambiar a "workspace" si usaste ese catálogo
TABLA   = f"{CATALOG}.silver.transacciones"

def info_tabla(nombre_tabla):
    det = spark.sql(f"DESCRIBE DETAIL {nombre_tabla}").collect()[0]
    return int(det["numFiles"]), int(det["sizeInBytes"])

def medir_consulta(sql_query, repeticiones=3):
    tiempos = []
    for _ in range(repeticiones):
        t0 = time.perf_counter()
        filas = spark.sql(sql_query).collect()
        t1 = time.perf_counter()
        tiempos.append(round(t1 - t0, 3))
    return tiempos, round(statistics.median(tiempos), 3), len(filas)

# ==============================================================================
# 1. ESTADO INICIAL (ANTES): lectura sin poda de columnas y sin Liquid Clustering
# ==============================================================================
files_antes, bytes_antes = info_tabla(TABLA)

query_antes = f"""
    SELECT *
    FROM {TABLA}
    WHERE tx_date = DATE '2026-11-16'
      AND status = 'COMPLETED'
"""
tiempos_antes, mediana_antes, filas_antes = medir_consulta(query_antes, 3)

# ==============================================================================
# 2. APLICAR OPTIMIZACIÓN: Liquid Clustering + OPTIMIZE
# ==============================================================================
try:
    spark.sql(f"ALTER TABLE {TABLA} CLUSTER BY (tx_date, status)")
    spark.sql(f"OPTIMIZE {TABLA} FULL")
    estrategia = "Liquid Clustering (tx_date, status) + OPTIMIZE FULL + poda de columnas"
except Exception as e:
    spark.sql(f"OPTIMIZE {TABLA}")
    estrategia = f"OPTIMIZE + poda de columnas (nota clustering: {e})"

# ==============================================================================
# 3. ESTADO FINAL (DESPUÉS): poda de columnas + tabla compactada/clusterizada
# ==============================================================================
files_despues, bytes_despues = info_tabla(TABLA)

query_despues = f"""
    SELECT tx_date, status, currency, COUNT(tx_id) AS total_tx, ROUND(SUM(amount_eur), 2) AS total_eur
    FROM {TABLA}
    WHERE tx_date = DATE '2026-11-16'
      AND status = 'COMPLETED'
    GROUP BY tx_date, status, currency
"""
tiempos_despues, mediana_despues, filas_despues = medir_consulta(query_despues, 3)

# ==============================================================================
# 4. REGISTRAR Y MOSTRAR COMPARATIVA
# ==============================================================================
resultados = [
    Row(
        fase="ANTES",
        estrategia="SELECT * sin clustering ni compactacion",
        ficheros_delta=files_antes,
        bytes_tabla=bytes_antes,
        tiempos_s=", ".join(map(str, tiempos_antes)),
        mediana_s=mediana_antes,
        filas_devueltas=filas_antes,
    ),
    Row(
        fase="DESPUES",
        estrategia=estrategia,
        ficheros_delta=files_despues,
        bytes_tabla=bytes_despues,
        tiempos_s=", ".join(map(str, tiempos_despues)),
        mediana_s=mediana_despues,
        filas_devueltas=filas_despues,
    ),
]

df_opt = spark.createDataFrame(resultados)
df_opt.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.gold.metricas_optimizacion")

print("Benchmark de optimización completado:")
display(df_opt)