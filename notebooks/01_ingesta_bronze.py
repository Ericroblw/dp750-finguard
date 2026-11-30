# Databricks notebook source
from pyspark.sql import functions as F

# Parámetro del notebook (se reutiliza luego en Lakeflow Jobs)
dbutils.widgets.text("lote", "dia_1", "Lote a procesar")
lote = dbutils.widgets.get("lote")

# Debe coincidir con el catálogo usado en 00_setup_y_datos
CATALOG = "fintech_dp750"
base_path = f"/Volumes/{CATALOG}/bronze/raw_landing/{lote}"

# 1. Lectura cruda de clientes (CSV) y transacciones (JSON)
df_clientes_raw = (
    spark.read
    .option("header", True)
    .csv(f"{base_path}/clientes.csv")
    .withColumn("lote_origen", F.lit(lote))
    .withColumn("fecha_ingesta", F.current_timestamp())
    .withColumn("archivo_origen", F.col("_metadata.file_path"))
)

df_tx_raw = (
    spark.read
    .json(f"{base_path}/transacciones.json")
    .withColumn("lote_origen", F.lit(lote))
    .withColumn("fecha_ingesta", F.current_timestamp())
    .withColumn("archivo_origen", F.col("_metadata.file_path"))
)

# 2. Escritura idempotente en tablas Delta de Bronze (si reejecutas el mismo lote no duplica)
for tabla, df in [
    (f"{CATALOG}.bronze.clientes_raw", df_clientes_raw),
    (f"{CATALOG}.bronze.transacciones_raw", df_tx_raw),
]:
    if spark.catalog.tableExists(tabla):
        spark.sql(f"DELETE FROM {tabla} WHERE lote_origen = '{lote}'")
    df.write.format("delta").mode("append").saveAsTable(tabla)

print(f"Ingesta Bronze completada para {lote}")
display(spark.sql(f"""
    SELECT 'clientes_raw' AS tabla, lote_origen, COUNT(*) AS filas FROM {CATALOG}.bronze.clientes_raw GROUP BY lote_origen
    UNION ALL
    SELECT 'transacciones_raw' AS tabla, lote_origen, COUNT(*) AS filas FROM {CATALOG}.bronze.transacciones_raw GROUP BY lote_origen
"""))