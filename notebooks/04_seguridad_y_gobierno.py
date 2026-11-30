# Databricks notebook source
# Parámetros
dbutils.widgets.text("catalogo", "fintech_dp750", "Catálogo")
dbutils.widgets.text("grupo", "account users", "Grupo analistas")

CATALOG = dbutils.widgets.get("catalogo")
GRUPO   = dbutils.widgets.get("grupo")

# ==============================================================================
# 1. METADATOS DESCRIPTIVOS (Comentarios en tablas y columnas)
# ==============================================================================
spark.sql(f"COMMENT ON TABLE {CATALOG}.gold.dm_resumen_diario IS 'Data Mart 1: Resumen diario de transacciones en EUR por estado y divisa'")
spark.sql(f"COMMENT ON TABLE {CATALOG}.gold.dm_alertas_fraude IS 'Data Mart 2: Operaciones sospechosas de fraude enriquecidas con datos de cliente'")
spark.sql(f"COMMENT ON TABLE {CATALOG}.gold.dm_perfil_clientes IS 'Data Mart 3: KPIs agregados por cliente con columnas PII enmascaradas'")
spark.sql(f"COMMENT ON TABLE {CATALOG}.gold.metricas_calidad IS 'Auditoría de calidad de datos y tasa de rechazos por lote'")

spark.sql(f"ALTER TABLE {CATALOG}.gold.dm_perfil_clientes ALTER COLUMN iban COMMENT 'IBAN bancario (PII - enmascarado salvo finguard_admins)'")
spark.sql(f"ALTER TABLE {CATALOG}.gold.dm_perfil_clientes ALTER COLUMN email COMMENT 'Correo del cliente (PII - enmascarado salvo finguard_admins)'")

# ==============================================================================
# 2. ETIQUETAS DE GOBIERNO (Unity Catalog Tags)
# ==============================================================================
try:
    spark.sql(f"ALTER TABLE {CATALOG}.gold.dm_perfil_clientes SET TAGS ('clasificacion' = 'confidencial', 'dominio' = 'fintech')")
    spark.sql(f"ALTER TABLE {CATALOG}.gold.dm_perfil_clientes ALTER COLUMN iban SET TAGS ('pii' = 'true', 'tipo_dato' = 'financiero')")
    spark.sql(f"ALTER TABLE {CATALOG}.gold.dm_perfil_clientes ALTER COLUMN email SET TAGS ('pii' = 'true', 'tipo_dato' = 'contacto')")
    spark.sql(f"ALTER TABLE {CATALOG}.gold.dm_alertas_fraude SET TAGS ('clasificacion' = 'restringido', 'dominio' = 'fraude')")
    print("Etiquetas aplicadas correctamente.")
except Exception as e:
    print(f"Aviso en TAGS (puede variar según edición): {e}")

# ==============================================================================
# 3. COLUMN MASKING (Enmascaramiento dinámico de IBAN y Email)
# ==============================================================================
spark.sql(f"""
    CREATE OR REPLACE FUNCTION {CATALOG}.gold.mask_iban(iban STRING)
    RETURNS STRING
    RETURN CASE
        WHEN is_account_group_member('finguard_admins') THEN iban
        ELSE CONCAT(LEFT(iban, 4), ' **** **** **** ', RIGHT(iban, 4))
    END
""")

spark.sql(f"""
    CREATE OR REPLACE FUNCTION {CATALOG}.gold.mask_email(email STRING)
    RETURNS STRING
    RETURN CASE
        WHEN is_account_group_member('finguard_admins') THEN email
        ELSE CONCAT(LEFT(email, 2), '****@', SPLIT(email, '@')[1])
    END
""")

spark.sql(f"ALTER TABLE {CATALOG}.gold.dm_perfil_clientes ALTER COLUMN iban SET MASK {CATALOG}.gold.mask_iban")
spark.sql(f"ALTER TABLE {CATALOG}.gold.dm_perfil_clientes ALTER COLUMN email SET MASK {CATALOG}.gold.mask_email")

# ==============================================================================
# 4. VISTA RESTRINGIDA PARA ANALISTAS (Control de acceso por filas)
# ==============================================================================
spark.sql(f"""
    CREATE OR REPLACE VIEW {CATALOG}.gold.v_alertas_analistas
    COMMENT 'Vista restringida: oculta alertas CRITICO a usuarios fuera de finguard_admins'
    AS
    SELECT
        tx_id, tx_timestamp, customer_id, full_name, segment,
        pais_cliente, pais_operacion, merchant, amount_eur,
        nivel_riesgo, motivo_alerta
    FROM {CATALOG}.gold.dm_alertas_fraude
    WHERE is_account_group_member('finguard_admins')
       OR nivel_riesgo <> 'CRITICO'
""")

# ==============================================================================
# 5. GESTIÓN DE PRIVILEGIOS (GRANT / REVOKE)
# ==============================================================================
try:
    spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{GRUPO}`")
    spark.sql(f"GRANT USE SCHEMA ON SCHEMA {CATALOG}.gold TO `{GRUPO}`")
    spark.sql(f"GRANT SELECT ON TABLE {CATALOG}.gold.dm_resumen_diario TO `{GRUPO}`")
    spark.sql(f"GRANT SELECT ON TABLE {CATALOG}.gold.dm_perfil_clientes TO `{GRUPO}`")
    spark.sql(f"GRANT SELECT ON VIEW {CATALOG}.gold.v_alertas_analistas TO `{GRUPO}`")
    # Principio de mínimo privilegio: revocamos acceso directo a capas internas y alertas completas
    spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.bronze FROM `{GRUPO}`")
    spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.silver FROM `{GRUPO}`")
    spark.sql(f"REVOKE SELECT ON TABLE {CATALOG}.gold.dm_alertas_fraude FROM `{GRUPO}`")
    print(f"Privilegios GRANT/REVOKE aplicados al grupo `{GRUPO}`.")
except Exception as e:
    print(f"Aviso en GRANT/REVOKE (depende de permisos de grupo del workspace): {e}")

# COMMAND ----------

# Comprobación 1: IBAN y email enmascarados en dm_perfil_clientes
display(spark.sql(f"""
    SELECT customer_id, full_name, email, iban, segment, volumen_total_eur
    FROM {CATALOG}.gold.dm_perfil_clientes
    LIMIT 8
"""))

# COMMAND ----------

# Comprobación 2: Comparativa tabla completa vs. vista restringida
display(spark.sql(f"""
    SELECT 'dm_alertas_fraude (tabla)' AS origen, nivel_riesgo, COUNT(*) AS filas
    FROM {CATALOG}.gold.dm_alertas_fraude
    GROUP BY nivel_riesgo
    UNION ALL
    SELECT 'v_alertas_analistas (vista)' AS origen, nivel_riesgo, COUNT(*) AS filas
    FROM {CATALOG}.gold.v_alertas_analistas
    GROUP BY nivel_riesgo
"""))

# Comprobación 3: SHOW GRANTS sobre la vista
display(spark.sql(f"SHOW GRANTS ON VIEW {CATALOG}.gold.v_alertas_analistas"))