# Databricks notebook source
CATALOG = "fintech_dp750"  # Cambiar a "workspace" si usaste ese catálogo

# 1. Auditoría comparativa Día 1 vs. Día 2
print("=== 1. MÉTRICAS DE CALIDAD POR LOTE ===")
display(spark.sql(f"""
    SELECT lote_origen, registros_leidos, duplicados_lote, registros_rechazados, registros_validos, tasa_calidad_pct
    FROM {CATALOG}.gold.metricas_calidad
    ORDER BY lote_origen
"""))

# 2. Conteo final de tablas Silver (debe mostrar 55 clientes, 245 tx válidas y 16 en cuarentena)
print("=== 2. CONTEOS FINALES TRAS CARGA INCREMENTAL ===")
display(spark.sql(f"""
    SELECT 'silver.clientes' AS tabla, COUNT(*) AS total_filas FROM {CATALOG}.silver.clientes
    UNION ALL
    SELECT 'silver.transacciones' AS tabla, COUNT(*) AS total_filas FROM {CATALOG}.silver.transacciones
    UNION ALL
    SELECT 'silver.transacciones_cuarentena' AS tabla, COUNT(*) AS total_filas FROM {CATALOG}.silver.transacciones_cuarentena
    UNION ALL
    SELECT 'gold.dm_alertas_fraude' AS tabla, COUNT(*) AS total_filas FROM {CATALOG}.gold.dm_alertas_fraude
"""))

# 3. Resumen diario actualizado (comprobar que el 15/11 bajaron los PENDING y apareció REVERSED)
print("=== 3. RESUMEN DIARIO ACTUALIZADO (CON DÍA 1 CORREGIDO + DÍA 2) ===")
display(spark.sql(f"SELECT * FROM {CATALOG}.gold.dm_resumen_diario ORDER BY tx_date, status, currency"))

# COMMAND ----------

# 4. Historial de versiones Delta Lake (evidencia directa del MERGE INTO)
print("=== 4. DESCRIBE HISTORY (silver.transacciones) ===")
display(spark.sql(f"""
    SELECT
        version,
        timestamp,
        operation,
        operationMetrics['numTargetRowsInserted'] AS filas_insertadas,
        operationMetrics['numTargetRowsUpdated']  AS filas_actualizadas,
        operationMetrics['numOutputRows']         AS filas_salida
    FROM (DESCRIBE HISTORY {CATALOG}.silver.transacciones)
    ORDER BY version DESC
    LIMIT 10
"""))

# 5. Evidencia de actualización en clientes (CUST-0001 a CUST-0005 pasaron a Premium)
print("=== 5. CLIENTES ACTUALIZADOS EN DÍA 2 ===")
display(spark.sql(f"""
    SELECT customer_id, full_name, segment, updated_at, lote_origen
    FROM {CATALOG}.silver.clientes
    WHERE customer_id IN ('CUST-0001', 'CUST-0002', 'CUST-0003', 'CUST-0051', 'CUST-0052')
    ORDER BY customer_id
"""))