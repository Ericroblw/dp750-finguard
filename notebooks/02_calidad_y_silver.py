# Databricks notebook source
from pyspark.sql import functions as F, Window

# Parámetro del notebook (reutilizable en Lakeflow Jobs)
dbutils.widgets.text("lote", "dia_1", "Lote a procesar")
lote = dbutils.widgets.get("lote")

CATALOG = "fintech_dp750"  # Cambiar a "workspace" si usaste ese catálogo

tabla_clientes   = f"{CATALOG}.silver.clientes"
tabla_tx         = f"{CATALOG}.silver.transacciones"
tabla_cuarentena = f"{CATALOG}.silver.transacciones_cuarentena"
tabla_auditoria  = f"{CATALOG}.silver.auditoria_calidad"

# ==============================================================================
# 1. CLIENTES -> Limpieza + Deduplicación + MERGE INTO (Bloques C y D)
# ==============================================================================
w_cli = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())

df_clientes_clean = (
    spark.table(f"{CATALOG}.bronze.clientes_raw")
    .filter(F.col("lote_origen") == lote)
    .select(
        F.trim(F.col("customer_id")).alias("customer_id"),
        F.trim(F.col("full_name")).alias("full_name"),
        F.lower(F.trim(F.col("email"))).alias("email"),
        F.upper(F.trim(F.col("iban"))).alias("iban"),
        F.upper(F.trim(F.col("country"))).alias("country"),
        F.trim(F.col("segment")).alias("segment"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at"),
        F.col("lote_origen")
    )
    .withColumn("rn", F.row_number().over(w_cli))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

if not spark.catalog.tableExists(tabla_clientes):
    df_clientes_clean.write.format("delta").saveAsTable(tabla_clientes)
else:
    df_clientes_clean.createOrReplaceTempView("vw_clientes_stage")
    spark.sql(f"""
        MERGE INTO {tabla_clientes} AS t
        USING vw_clientes_stage AS s
        ON t.customer_id = s.customer_id
        WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

# ==============================================================================
# 2. TRANSACCIONES -> Reglas de Calidad + Cuarentena + MERGE INTO (Bloques C, D, E)
# ==============================================================================
df_tx_raw = (
    spark.table(f"{CATALOG}.bronze.transacciones_raw")
    .filter(F.col("lote_origen") == lote)
    .select(
        F.trim(F.col("tx_id")).alias("tx_id"),
        F.trim(F.col("customer_id")).alias("customer_id"),
        F.to_timestamp(F.col("tx_timestamp")).alias("tx_timestamp"),
        F.col("amount").cast("double").alias("amount"),
        F.upper(F.trim(F.col("currency"))).alias("currency"),
        F.trim(F.col("merchant")).alias("merchant"),
        F.upper(F.trim(F.col("tx_country"))).alias("tx_country"),
        F.upper(F.trim(F.col("status"))).alias("status"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at"),
        F.col("lote_origen")
    )
)

total_leidos = df_tx_raw.count()

# Deduplicación dentro del propio lote
w_tx = Window.partitionBy("tx_id").orderBy(F.col("updated_at").desc())
df_tx_dedup = (
    df_tx_raw
    .withColumn("rn", F.row_number().over(w_tx))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

total_unicos = df_tx_dedup.count()
duplicados_lote = total_leidos - total_unicos

# Validación de integridad referencial contra silver.clientes
df_cli_ids = spark.table(tabla_clientes).select(F.col("customer_id").alias("valid_cid"))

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
    .drop("valid_cid")
)

# 2A. Registros rechazados -> silver.transacciones_cuarentena (Bloque E)
df_cuarentena = (
    df_evaluado
    .filter(F.col("motivo_rechazo").isNotNull())
    .withColumn("fecha_rechazo", F.current_timestamp())
)

if spark.catalog.tableExists(tabla_cuarentena):
    spark.sql(f"DELETE FROM {tabla_cuarentena} WHERE lote_origen = '{lote}'")
df_cuarentena.write.format("delta").mode("append").saveAsTable(tabla_cuarentena)

# 2B. Registros válidos -> Transformación (conversión a EUR) + MERGE INTO (Bloques C y D)
df_validas = (
    df_evaluado
    .filter(F.col("motivo_rechazo").isNull())
    .drop("motivo_rechazo")
    .withColumn(
        "amount_eur",
        F.when(F.col("currency") == "EUR", F.round(F.col("amount"), 2))
         .when(F.col("currency") == "USD", F.round(F.col("amount") * 0.92, 2))
         .when(F.col("currency") == "GBP", F.round(F.col("amount") * 1.17, 2))
    )
    .withColumn("tx_date", F.to_date("tx_timestamp"))
    .withColumn("tx_hour", F.hour("tx_timestamp"))
)

if not spark.catalog.tableExists(tabla_tx):
    df_validas.write.format("delta").saveAsTable(tabla_tx)
else:
    df_validas.createOrReplaceTempView("vw_tx_stage")
    spark.sql(f"""
        MERGE INTO {tabla_tx} AS t
        USING vw_tx_stage AS s
        ON t.tx_id = s.tx_id
        WHEN MATCHED AND (s.updated_at > t.updated_at OR s.status <> t.status) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

# ==============================================================================
# 3. AUDITORÍA DE CALIDAD POR LOTE
# ==============================================================================
total_rechazados = df_cuarentena.count()
total_validas = df_validas.count()
tasa_calidad = round((total_validas / total_unicos) * 100, 2) if total_unicos > 0 else 0.0

df_audit = spark.createDataFrame(
    [(lote, total_leidos, duplicados_lote, total_rechazados, total_validas, tasa_calidad)],
    ["lote_origen", "registros_leidos", "duplicados_lote", "registros_rechazados", "registros_validos", "tasa_calidad_pct"]
).withColumn("fecha_proceso", F.current_timestamp())

if spark.catalog.tableExists(tabla_auditoria):
    spark.sql(f"DELETE FROM {tabla_auditoria} WHERE lote_origen = '{lote}'")
df_audit.write.format("delta").mode("append").saveAsTable(tabla_auditoria)

print(f"Silver completado para {lote} | Leídos: {total_leidos} | Dupes lote: {duplicados_lote} | Cuarentena: {total_rechazados} | Válidas: {total_validas}")

display(spark.sql(f"""
    SELECT 'silver.clientes' AS tabla, COUNT(*) AS filas FROM {tabla_clientes}
    UNION ALL
    SELECT 'silver.transacciones' AS tabla, COUNT(*) AS filas FROM {tabla_tx}
    UNION ALL
    SELECT 'silver.transacciones_cuarentena' AS tabla, COUNT(*) AS filas FROM {tabla_cuarentena}
"""))

# COMMAND ----------

display(spark.sql(f"""
    SELECT tx_id, customer_id, amount, currency, motivo_rechazo, lote_origen
    FROM {CATALOG}.silver.transacciones_cuarentena
    ORDER BY tx_id
"""))