# Databricks notebook source
import os
import csv
import json
import random
from datetime import datetime, timedelta

# Configuración del catálogo
# NOTA: Si Free Edition te da error de permisos al crear un catálogo nuevo,
# cambia la siguiente línea por: CATALOG = "workspace"
CATALOG = "fintech_dp750"

# 1. Crear Catálogo, Esquemas Medallion y Volume en Unity Catalog (Bloque A)
if CATALOG != "workspace":
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.bronze COMMENT 'Capa de ingesta cruda sin transformar'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver COMMENT 'Capa limpia, deduplicada y validada'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.gold   COMMENT 'Data Marts analíticos y métricas de calidad'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.raw_landing COMMENT 'Zona de aterrizaje de archivos CSV y JSON por lote'")

base_path = f"/Volumes/{CATALOG}/bronze/raw_landing"
for lote in ["dia_1", "dia_2"]:
    os.makedirs(f"{base_path}/{lote}", exist_ok=True)

# 2. Generador determinista de datos sintéticos (Día 1 y Día 2)
random.seed(42)

nombres = ["Carlos", "Lucía", "Mateo", "Sofía", "Diego", "Elena", "Javier", "Paula", "Andrés", "Marta"]
apellidos = ["García", "Martínez", "López", "Sánchez", "Pérez", "Gómez", "Ruiz", "Díaz", "Moreno", "Navarro"]
paises_cliente = ["ES", "ES", "ES", "PT", "FR", "DE"]
comercios = ["Amazon EU", "Mercadona", "Zara Online", "Iberia", "Uber Eats", "Apple Store", "Booking.com", "Repsol", "CryptoX Exchange", "Luxury Watches Ltd"]

# --- CLIENTES DÍA 1 (50 clientes) ---
clientes_d1 = []
for i in range(1, 51):
    cid = f"CUST-{i:04d}"
    nombre = f"{random.choice(nombres)} {random.choice(apellidos)}"
    email = f"cliente{i}@finguard.es"
    if i in (3, 12, 27):  # Suciedad intencionada para limpiar en Silver
        email = f"  CLIENTE{i}@FINGUARD.ES  "
    iban = f"ES{random.randint(10,99)}{random.randint(1000,9999)}{random.randint(1000,9999)}{random.randint(1000,9999)}{random.randint(1000,9999)}"
    clientes_d1.append({
        "customer_id": cid,
        "full_name": nombre,
        "email": email,
        "iban": iban,
        "country": random.choice(paises_cliente),
        "segment": "Standard" if i <= 35 else "Premium",
        "updated_at": "2026-11-15T08:00:00"
    })

with open(f"{base_path}/dia_1/clientes.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=clientes_d1[0].keys())
    writer.writeheader()
    writer.writerows(clientes_d1)

# --- CLIENTES DÍA 2 (5 nuevos + 5 actualizados de Standard a Premium) ---
clientes_d2 = []
for c in clientes_d1[:5]:  # Cambios de segmento (para probar MERGE)
    c_upd = dict(c)
    c_upd["segment"] = "Premium"
    c_upd["updated_at"] = "2026-11-16T08:30:00"
    clientes_d2.append(c_upd)

for i in range(51, 56):  # Clientes nuevos
    clientes_d2.append({
        "customer_id": f"CUST-{i:04d}",
        "full_name": f"{random.choice(nombres)} {random.choice(apellidos)}",
        "email": f"cliente{i}@finguard.es",
        "iban": f"ES{random.randint(10,99)}{random.randint(1000,9999)}{random.randint(1000,9999)}{random.randint(1000,9999)}{random.randint(1000,9999)}",
        "country": random.choice(paises_cliente),
        "segment": "Standard",
        "updated_at": "2026-11-16T08:30:00"
    })

with open(f"{base_path}/dia_2/clientes.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=clientes_d2[0].keys())
    writer.writeheader()
    writer.writerows(clientes_d2)

# --- TRANSACCIONES DÍA 1 (200 registros: válidos, fraude, errores de calidad y duplicados) ---
tx_d1 = []
base_dt_d1 = datetime(2026, 11, 15, 9, 0, 0)
pending_pool = []
completed_pool = []

# 175 normales
for i in range(1, 176):
    c = random.choice(clientes_d1)
    status = "PENDING" if i <= 20 else "COMPLETED"
    ts = (base_dt_d1 + timedelta(minutes=random.randint(0, 720))).isoformat()
    tx = {
        "tx_id": f"TX-{i:05d}",
        "customer_id": c["customer_id"],
        "tx_timestamp": ts,
        "amount": round(random.uniform(5.0, 650.0), 2),
        "currency": random.choice(["EUR", "EUR", "EUR", "USD", "GBP"]),
        "merchant": random.choice(comercios[:8]),
        "tx_country": c["country"],
        "status": status,
        "updated_at": ts
    }
    tx_d1.append(tx)
    if status == "PENDING":
        pending_pool.append(tx)
    else:
        completed_pool.append(tx)

# 10 sospechosas de fraude (importe muy alto o país extranjero de madrugada)
for i in range(176, 186):
    c = random.choice(clientes_d1)
    ts = datetime(2026, 11, 15, random.randint(1, 4), random.randint(0, 59), 0).isoformat()
    tx_d1.append({
        "tx_id": f"TX-{i:05d}",
        "customer_id": c["customer_id"],
        "tx_timestamp": ts,
        "amount": round(random.uniform(3500.0, 9500.0), 2),
        "currency": random.choice(["EUR", "USD"]),
        "merchant": random.choice(comercios[8:]),
        "tx_country": random.choice(["US", "NG", "RU"]),
        "status": "COMPLETED",
        "updated_at": ts
    })

# 12 corruptas para Bloque E (5 importe <= 0, 4 divisa inválida, 3 cliente nulo/inexistente)
corruptas_d1 = [
    ("TX-00186", "CUST-0005", -120.50, "EUR"),
    ("TX-00187", "CUST-0008", 0.0, "EUR"),
    ("TX-00188", "CUST-0010", -45.0, "USD"),
    ("TX-00189", "CUST-0015", -800.0, "GBP"),
    ("TX-00190", "CUST-0020", 0.0, "EUR"),
    ("TX-00191", "CUST-0011", 150.0, "XXX"),
    ("TX-00192", "CUST-0014", 210.0, "ZZZ"),
    ("TX-00193", "CUST-0019", 99.0, None),
    ("TX-00194", "CUST-0022", 340.0, "BTC"),
    ("TX-00195", None, 75.0, "EUR"),
    ("TX-00196", "CUST-9999", 180.0, "EUR"),
    ("TX-00197", "CUST-8888", 60.0, "USD"),
]
for tx_id, cid, amt, cur in corruptas_d1:
    tx_d1.append({
        "tx_id": tx_id,
        "customer_id": cid,
        "tx_timestamp": "2026-11-15T14:00:00",
        "amount": amt,
        "currency": cur,
        "merchant": "Unknown Merchant",
        "tx_country": "ES",
        "status": "COMPLETED",
        "updated_at": "2026-11-15T14:00:00"
    })

# 3 duplicados exactos dentro del Día 1
tx_d1.extend(tx_d1[:3])

with open(f"{base_path}/dia_1/transacciones.json", "w", encoding="utf-8") as f:
    for row in tx_d1:
        f.write(json.dumps(row) + "\n")

# --- TRANSACCIONES DÍA 2 (82 registros: 60 nuevas + 10 duplicados + 8 cambios estado + 4 corruptas) ---
tx_d2 = []
base_dt_d2 = datetime(2026, 11, 16, 9, 0, 0)
todos_clientes = clientes_d1 + clientes_d2[5:]

# 60 nuevas (6 de ellas sospechosas de fraude)
for i in range(201, 261):
    c = random.choice(todos_clientes)
    es_fraude = i >= 255
    ts = (datetime(2026, 11, 16, 2, random.randint(0, 59), 0) if es_fraude else base_dt_d2 + timedelta(minutes=random.randint(0, 600))).isoformat()
    tx_d2.append({
        "tx_id": f"TX-{i:05d}",
        "customer_id": c["customer_id"],
        "tx_timestamp": ts,
        "amount": round(random.uniform(4000.0, 8900.0), 2) if es_fraude else round(random.uniform(10.0, 500.0), 2),
        "currency": random.choice(["EUR", "USD", "GBP"]),
        "merchant": random.choice(comercios[8:] if es_fraude else comercios[:8]),
        "tx_country": "NG" if es_fraude else c["country"],
        "status": "COMPLETED",
        "updated_at": ts
    })

# 10 duplicados exactos de Día 1 (MERGE debe ignorarlos sin duplicar)
tx_d2.extend(completed_pool[:10])

# 8 cambios de estado de Día 1: PENDING -> COMPLETED o REVERSED (MERGE debe actualizarlos)
for idx, tx_orig in enumerate(pending_pool[:8]):
    tx_upd = dict(tx_orig)
    tx_upd["status"] = "COMPLETED" if idx < 5 else "REVERSED"
    tx_upd["updated_at"] = "2026-11-16T11:00:00"
    tx_d2.append(tx_upd)

# 4 corruptas nuevas en Día 2
for tx_id, cid, amt, cur in [
    ("TX-00261", "CUST-0002", -50.0, "EUR"),
    ("TX-00262", "CUST-0051", 0.0, "EUR"),
    ("TX-00263", "CUST-0010", 120.0, "XXX"),
    ("TX-00264", None, 250.0, "EUR"),
]:
    tx_d2.append({
        "tx_id": tx_id,
        "customer_id": cid,
        "tx_timestamp": "2026-11-16T15:00:00",
        "amount": amt,
        "currency": cur,
        "merchant": "Error Test Merchant",
        "tx_country": "ES",
        "status": "COMPLETED",
        "updated_at": "2026-11-16T15:00:00"
    })

with open(f"{base_path}/dia_2/transacciones.json", "w", encoding="utf-8") as f:
    for row in tx_d2:
        f.write(json.dumps(row) + "\n")

print(f"Setup completado en catálogo '{CATALOG}'")
print(f"Día 1 -> clientes: {len(clientes_d1)}, transacciones: {len(tx_d1)}")
print(f"Día 2 -> clientes: {len(clientes_d2)}, transacciones: {len(tx_d2)}")