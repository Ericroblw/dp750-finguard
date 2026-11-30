# Databricks notebook source
from pyspark.sql import functions as F

CATALOG = "fintech_dp750"  # Cambiar a "workspace" si usaste ese catálogo

df_cli = spark.table(f"{CATALOG}.silver.clientes")
df_tx  = spark.table(f"{CATALOG}.silver.transacciones")

# ==============================================================================
# DATA MART 1: Resumen diario de transacciones por estado y divisa
# ==============================================================================
df_dm_resumen = (
    df_tx
    .groupBy("tx_date", "status", "currency")
    .agg(
        F.count("tx_id").alias("num_transacciones"),
        F.round(F.sum("amount_eur"), 2).alias("importe_total_eur"),
        F.round(F.avg("amount_eur"), 2).alias("ticket_medio_eur")
    )
    .orderBy("tx_date", "status", "currency")
)
df_dm_resumen.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.gold.dm_resumen_diario")

# ==============================================================================
# DATA MART 2: Alertas de fraude (JOIN transacciones + clientes + reglas negocio)
# ==============================================================================
df_dm_fraude = (
    df_tx.alias("t")
    .join(df_cli.alias("c"), F.col("t.customer_id") == F.col("c.customer_id"), "inner")
    .withColumn("es_importe_alto", F.col("t.amount_eur") >= 3000)
    .withColumn("es_extranjero_madrugada", (F.col("t.tx_country") != F.col("c.country")) & F.col("t.tx_hour").between(0, 5))
    .filter(F.col("es_importe_alto") | F.col("es_extranjero_madrugada"))
    .withColumn(
        "nivel_riesgo",
        F.when(F.col("es_importe_alto") & F.col("es_extranjero_madrugada"), "CRITICO")
         .otherwise("ALTO")
    )
    .withColumn(
        "motivo_alerta",
        F.when(F.col("es_importe_alto") & F.col("es_extranjero_madrugada"), "Importe alto + Extranjero madrugada")
         .when(F.col("es_importe_alto"), "Importe superior a 3.000 EUR")
         .otherwise("Operacion extranjera de madrugada")
    )
    .select(
        F.col("t.tx_id"),
        F.col("t.tx_timestamp"),
        F.col("t.customer_id"),
        F.col("c.full_name"),
        F.col("c.segment"),
        F.col("c.country").alias("pais_cliente"),
        F.col("t.tx_country").alias("pais_operacion"),
        F.col("t.merchant"),
        F.col("t.amount_eur"),
        F.col("nivel_riesgo"),
        F.col("motivo_alerta")
    )
    .orderBy(F.col("amount_eur").desc())
)
df_dm_fraude.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.gold.dm_alertas_fraude")

# ==============================================================================
# DATA MART 3: Perfil de clientes (contiene PII para enmascarar en Bloque B)
# ==============================================================================
df_dm_clientes = (
    df_cli.alias("c")
    .join(df_tx.alias("t"), F.col("c.customer_id") == F.col("t.customer_id"), "left")
    .groupBy("c.customer_id", "c.full_name", "c.email", "c.iban", "c.country", "c.segment")
    .agg(
        F.count("t.tx_id").alias("total_transacciones"),
        F.round(F.coalesce(F.sum("t.amount_eur"), F.lit(0.0)), 2).alias("volumen_total_eur"),
        F.sum(F.when(F.col("t.status") == "PENDING", 1).otherwise(0)).alias("tx_pendientes"),
        F.max("t.tx_timestamp").alias("ultima_transaccion")
    )
    .orderBy(F.col("volumen_total_eur").desc())
)
df_dm_clientes.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.gold.dm_perfil_clientes")

# ==============================================================================
# TABLA DE MÉTRICAS DE CALIDAD (promovida desde auditoría Silver)
# ==============================================================================
df_metricas = spark.table(f"{CATALOG}.silver.auditoria_calidad").orderBy("lote_origen")
df_metricas.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.gold.metricas_calidad")

print("Capa Gold generada correctamente.")
display(spark.sql(f"SELECT * FROM {CATALOG}.gold.dm_alertas_fraude LIMIT 10"))

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {CATALOG}.gold.dm_resumen_diario"))