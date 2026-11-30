# Databricks notebook source
from pyspark.sql import Row

# Parámetros (reutilizables en Lakeflow Jobs)
dbutils.widgets.text("catalogo", "fintech_dp750", "Catálogo")
dbutils.widgets.text("lote", "dia_1", "Lote validado")

CATALOG = dbutils.widgets.get("catalogo")
LOTE    = dbutils.widgets.get("lote")

resultados = []

def ejecutar_test(nombre, condicion, detalle):
    estado = "PASS" if condicion else "FAIL"
    resultados.append(Row(test=nombre, estado=estado, detalle=str(detalle)))

# 1. Integridad de clientes: sin nulos ni duplicados
cli_total = spark.sql(f"SELECT COUNT(*) FROM {CATALOG}.silver.clientes").collect()[0][0]
cli_unicos = spark.sql(f"SELECT COUNT(DISTINCT customer_id) FROM {CATALOG}.silver.clientes").collect()[0][0]
ejecutar_test("01_clientes_sin_duplicados", cli_total > 0 and cli_total == cli_unicos, f"total={cli_total}, unicos={cli_unicos}")

# 2. Normalización de emails (minúsculas y sin espacios)
emails_sucios = spark.sql(f"SELECT COUNT(*) FROM {CATALOG}.silver.clientes WHERE email <> LOWER(TRIM(email))").collect()[0][0]
ejecutar_test("02_emails_normalizados", emails_sucios == 0, f"emails_sucios={emails_sucios}")

# 3. Transacciones Silver sin duplicados por clave de negocio (tx_id)
tx_total = spark.sql(f"SELECT COUNT(*) FROM {CATALOG}.silver.transacciones").collect()[0][0]
tx_unicos = spark.sql(f"SELECT COUNT(DISTINCT tx_id) FROM {CATALOG}.silver.transacciones").collect()[0][0]
ejecutar_test("03_tx_sin_duplicados", tx_total > 0 and tx_total == tx_unicos, f"total={tx_total}, unicos={tx_unicos}")

# 4. Regla de calidad: cero importes nulos o <= 0 en Silver
tx_imp_mal = spark.sql(f"SELECT COUNT(*) FROM {CATALOG}.silver.transacciones WHERE amount IS NULL OR amount <= 0 OR amount_eur <= 0").collect()[0][0]
ejecutar_test("04_importes_positivos", tx_imp_mal == 0, f"invalidos={tx_imp_mal}")

# 5. Regla de calidad: solo divisas soportadas en Silver
tx_div_mal = spark.sql(f"SELECT COUNT(*) FROM {CATALOG}.silver.transacciones WHERE currency NOT IN ('EUR', 'USD', 'GBP')").collect()[0][0]
ejecutar_test("05_divisas_validas", tx_div_mal == 0, f"invalidas={tx_div_mal}")

# 6. Integridad referencial: toda transacción válida pertenece a un cliente existente
huerfanas = spark.sql(f"""
    SELECT COUNT(*)
    FROM {CATALOG}.silver.transacciones t
    LEFT ANTI JOIN {CATALOG}.silver.clientes c
      ON t.customer_id = c.customer_id
""").collect()[0][0]
ejecutar_test("06_integridad_referencial", huerfanas == 0, f"huerfanas={huerfanas}")

# 7. Cuarentena: existen registros rechazados y todos tienen motivo documentado
cuar_total = spark.sql(f"SELECT COUNT(*) FROM {CATALOG}.silver.transacciones_cuarentena").collect()[0][0]
cuar_sin_motivo = spark.sql(f"SELECT COUNT(*) FROM {CATALOG}.silver.transacciones_cuarentena WHERE motivo_rechazo IS NULL").collect()[0][0]
ejecutar_test("07_cuarentena_documentada", cuar_total > 0 and cuar_sin_motivo == 0, f"rechazados={cuar_total}, sin_motivo={cuar_sin_motivo}")

# 8. Auditoría del lote actual registrada en Gold
lote_audit = spark.sql(f"SELECT COUNT(*) FROM {CATALOG}.gold.metricas_calidad WHERE lote_origen = '{LOTE}'").collect()[0][0]
ejecutar_test("08_auditoria_lote_presente", lote_audit == 1, f"lote={LOTE}, registros={lote_audit}")

# 9. Los 3 Data Marts de Gold están poblados
dm1 = spark.sql(f"SELECT COUNT(*) FROM {CATALOG}.gold.dm_resumen_diario").collect()[0][0]
dm2 = spark.sql(f"SELECT COUNT(*) FROM {CATALOG}.gold.dm_alertas_fraude").collect()[0][0]
dm3 = spark.sql(f"SELECT COUNT(*) FROM {CATALOG}.gold.dm_perfil_clientes").collect()[0][0]
ejecutar_test("09_tres_datamarts_poblados", dm1 > 0 and dm2 > 0 and dm3 > 0, f"resumen={dm1}, alertas={dm2}, clientes={dm3}")

# 10. Reconciliación financiera Silver vs. Gold (importe total en EUR cuadra)
sum_silver = float(spark.sql(f"SELECT ROUND(SUM(amount_eur), 2) FROM {CATALOG}.silver.transacciones").collect()[0][0])
sum_gold   = float(spark.sql(f"SELECT ROUND(SUM(importe_total_eur), 2) FROM {CATALOG}.gold.dm_resumen_diario").collect()[0][0])
diff = round(abs(sum_silver - sum_gold), 2)
ejecutar_test("10_reconciliacion_eur_silver_gold", diff <= 0.10, f"silver={sum_silver}, gold={sum_gold}, diff={diff}")

# 11. Seguridad: Column Masking activo en dm_perfil_clientes
sin_mask = spark.sql(f"""
    SELECT COUNT(*)
    FROM {CATALOG}.gold.dm_perfil_clientes
    WHERE iban NOT LIKE '%****%' OR email NOT LIKE '%****%'
""").collect()[0][0]
ejecutar_test("11_column_masking_activo", sin_mask == 0, f"filas_sin_mascara={sin_mask}")

# 12. Seguridad: Vista restringida v_alertas_analistas oculta alertas CRITICO
criticos_vista = spark.sql(f"SELECT COUNT(*) FROM {CATALOG}.gold.v_alertas_analistas WHERE nivel_riesgo = 'CRITICO'").collect()[0][0]
ejecutar_test("12_vista_analistas_sin_criticos", criticos_vista == 0, f"criticos_visibles={criticos_vista}")

# Mostrar informe y fallar el Job si algún test no pasa
df_res = spark.createDataFrame(resultados)
display(df_res)

fallados = [r.test for r in resultados if r.estado == "FAIL"]
assert len(fallados) == 0, f"Fallaron {len(fallados)} pruebas: {fallados}"
print(f"Todas las pruebas superadas ({len(resultados)}/{len(resultados)}) para lote={LOTE}")