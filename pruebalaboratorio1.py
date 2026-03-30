"""
=============================================================
LABORATORIO — ETL vs ELT
Curso: Gestión de Datos | 3er Semestre — Ingeniería de Datos
=============================================================

OBJETIVO:
  Implementar un pipeline ETL y un pipeline ELT sobre el mismo
  dataset, comparar su comportamiento y analizar cuándo usar cada uno.

DATASET:
  Ventas simuladas de una tienda colombiana (generado aquí mismo,
  no necesitas descargar nada).

HERRAMIENTAS:
  - Python 3.x
  - pandas
  - sqlite3 (incluido en Python)

INSTRUCCIONES:
  Ejecuta este archivo completo o sección por sección en Jupyter.
  Cada sección tiene preguntas de reflexión al final — respóndelas
  en comentarios o en tu cuaderno.
=============================================================
"""

import pandas as pd
import sqlite3
import os
from datetime import datetime

# ─────────────────────────────────────────────────────────
# SETUP: Generación del dataset de ejemplo
# ─────────────────────────────────────────────────────────

def generar_datos_crudos():
    """Simula datos de ventas con problemas comunes de calidad."""
    data = {
        "id_venta": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        "fecha": [
            "2024-01-15", "2024-01-16", "2024-01-17", "2024-01-18",
            "2024-01-19", "15/01/2024", "2024-01-21", None,  # <-- formatos mixtos y nulo
            "2024-01-23", "2024-01-24"
        ],
        "producto": [
            "Café Premium", "Chocolate", "Café Premium", "Té Verde",
            "Chocolate", "Café Premium", "Té Verde", "Chocolate",
            None, "Café Premium"  # <-- nulo
        ],
        "cantidad": [3, 1, 2, 5, None, 1, 3, 2, 1, 4],  # <-- nulo
        "precio_unitario": [
            15000, 8000, 15000, 5000, 8000,
            15000, 5000, 8000, 15000, 15000
        ],
        "ciudad": [
            "Medellín", "Bogotá", "medellín",  # <-- inconsistencia de capitalización
            "Cali", "Bogotá", "MEDELLÍN",       # <-- inconsistencia
            "Cali", "Medellín", "Bogotá", "Cali"
        ],
        "vendedor_id": [101, 102, 101, 103, 102, 101, 103, 102, 101, 104]
    }
    return pd.DataFrame(data)


print("=" * 60)
print("LABORATORIO: ETL vs ELT")
print("=" * 60)

df_crudo = generar_datos_crudos()
print("\n[DATOS CRUDOS]")
print(df_crudo.to_string())
print(f"\nFilas: {len(df_crudo)} | Columnas: {len(df_crudo.columns)}")


# ─────────────────────────────────────────────────────────
# PARTE 1 — PIPELINE ETL
# Transformar ANTES de cargar a la base de datos
# ─────────────────────────────────────────────────────────

print("\n" + "=" * 60)
print("PARTE 1: PIPELINE ETL")
print("Orden: Extraer → Transformar → Cargar")
print("=" * 60)

# ── PASO 1: EXTRACT ──────────────────────────────────────
def extract_etl(df_fuente):
    """
    Extrae los datos de la fuente.
    En este caso simulamos la fuente con el DataFrame generado.
    En producción: sería una API, archivo CSV, base de datos, etc.
    """
    print("\n[ETL - EXTRACT]")
    print(f"  → {len(df_fuente)} registros extraídos de la fuente")
    return df_fuente.copy()


# ── PASO 2: TRANSFORM ────────────────────────────────────
def transform_etl(df):
    """
    Aplica todas las transformaciones ANTES de cargar al destino.
    Este es el núcleo del ETL.
    """
    print("\n[ETL - TRANSFORM]")
    df_transformado = df.copy()

    # 2a. Estandarizar ciudades (capitalización inconsistente)
    df_transformado["ciudad"] = df_transformado["ciudad"].str.strip().str.title()
    print("  ✓ Ciudades estandarizadas (capitalización)")

    # 2b. Estandarizar fechas (formatos mixtos)
    def parsear_fecha(fecha_str):
        if pd.isna(fecha_str):
            return None
        for fmt in ("%Y-%m-%d", "%d/%m/%Y"):
            try:
                return datetime.strptime(str(fecha_str), fmt).strftime("%Y-%m-%d")
            except ValueError:
                continue
        return None

    df_transformado["fecha"] = df_transformado["fecha"].apply(parsear_fecha)
    print("  ✓ Fechas estandarizadas (formato YYYY-MM-DD)")

    # 2c. Eliminar filas con nulos en columnas críticas
    filas_antes = len(df_transformado)
    df_transformado = df_transformado.dropna(
        subset=["fecha", "producto", "cantidad"]
    )
    filas_eliminadas = filas_antes - len(df_transformado)
    print(f"  ✓ {filas_eliminadas} filas con nulos críticos eliminadas")

    # 2d. Convertir tipos
    df_transformado["cantidad"] = df_transformado["cantidad"].astype(int)
    df_transformado["fecha"] = pd.to_datetime(df_transformado["fecha"])
    print("  ✓ Tipos de datos corregidos")

    # 2e. Calcular columna derivada: total_venta
    df_transformado["total_venta"] = (
        df_transformado["cantidad"] * df_transformado["precio_unitario"]
    )
    print("  ✓ Columna 'total_venta' calculada")

    print(f"\n  → Registros tras transformación: {len(df_transformado)}")
    return df_transformado


# ── PASO 3: LOAD ─────────────────────────────────────────
def load_etl(df_transformado, db_path="etl_database.db"):
    """
    Carga los datos YA TRANSFORMADOS en la base de datos destino.
    Solo entra dato limpio y estructurado.
    """
    print("\n[ETL - LOAD]")
    conn = sqlite3.connect(db_path)
    df_transformado.to_sql("ventas_limpias", conn, if_exists="replace", index=False)
    conn.commit()
    conn.close()
    print(f"  ✓ {len(df_transformado)} registros cargados en '{db_path}' → tabla 'ventas_limpias'")
    print("  ✓ Solo datos limpios y transformados llegaron al destino")


# ── EJECUTAR PIPELINE ETL ─────────────────────────────────
raw = extract_etl(df_crudo)
transformed = transform_etl(raw)
load_etl(transformed)

print("\n[ETL - VERIFICACIÓN]")
conn = sqlite3.connect("etl_database.db")
resultado_etl = pd.read_sql("SELECT * FROM ventas_limpias", conn)
conn.close()
print(resultado_etl.to_string())


# ─────────────────────────────────────────────────────────
# PARTE 2 — PIPELINE ELT
# Cargar datos crudos y transformar DENTRO de la base de datos
# ─────────────────────────────────────────────────────────

print("\n" + "=" * 60)
print("PARTE 2: PIPELINE ELT")
print("Orden: Extraer → Cargar (crudo) → Transformar (en DB)")
print("=" * 60)


# ── PASO 1: EXTRACT ──────────────────────────────────────
def extract_elt(df_fuente):
    print("\n[ELT - EXTRACT]")
    print(f"  → {len(df_fuente)} registros extraídos (sin transformar)")
    return df_fuente.copy()


# ── PASO 2: LOAD (datos crudos) ──────────────────────────
def load_raw_elt(df_crudo, db_path="elt_database.db"):
    """
    Carga los datos CRUDOS directamente en el destino.
    El dato entra tal como viene de la fuente.
    """
    print("\n[ELT - LOAD RAW]")
    conn = sqlite3.connect(db_path)
    df_crudo.to_sql("ventas_crudas", conn, if_exists="replace", index=False)
    conn.commit()
    conn.close()
    print(f"  ✓ {len(df_crudo)} registros crudos cargados en '{db_path}' → tabla 'ventas_crudas'")
    print("  ✓ Dato crudo preservado (incluye nulos, formatos mixtos, inconsistencias)")


# ── PASO 3: TRANSFORM (dentro de la base de datos) ───────
def transform_in_db_elt(db_path="elt_database.db"):
    """
    Las transformaciones ocurren DENTRO de la base de datos,
    usando SQL directamente sobre los datos crudos ya cargados.
    Este es el núcleo del ELT.
    """
    print("\n[ELT - TRANSFORM IN-DATABASE]")
    conn = sqlite3.connect(db_path)

    # Crear vista transformada usando SQL (la transformación ocurre en el motor de DB)
    conn.execute("DROP VIEW IF EXISTS ventas_transformadas")
    conn.execute("""
        CREATE VIEW ventas_transformadas AS
        SELECT
            id_venta,
            -- Estandarizar fecha (solo toma YYYY-MM-DD válidos)
            CASE
                WHEN fecha LIKE '____-__-__' THEN fecha
                ELSE NULL
            END AS fecha,
            producto,
            CAST(cantidad AS INTEGER) AS cantidad,
            precio_unitario,
            -- Calcular total directamente en SQL
            CAST(cantidad AS INTEGER) * precio_unitario AS total_venta,
            -- Estandarizar ciudades (UPPER para normalizar)
            UPPER(TRIM(ciudad)) AS ciudad,
            vendedor_id
        FROM ventas_crudas
        WHERE
            producto IS NOT NULL
            AND cantidad IS NOT NULL
            AND fecha IS NOT NULL
            AND fecha LIKE '____-__-__'
    """)
    conn.commit()

    print("  ✓ Vista 'ventas_transformadas' creada usando SQL (transformación en-DB)")
    print("  ✓ Datos crudos originales preservados en 'ventas_crudas'")

    resultado = pd.read_sql("SELECT * FROM ventas_transformadas", conn)
    conn.close()
    return resultado


# ── EJECUTAR PIPELINE ELT ─────────────────────────────────
raw_elt = extract_elt(df_crudo)
load_raw_elt(raw_elt)
resultado_elt = transform_in_db_elt()

print("\n[ELT - VERIFICACIÓN]")
print(resultado_elt.to_string())
        

# ─────────────────────────────────────────────────────────
# PARTE 3 — ANÁLISIS COMPARATIVO
# ─────────────────────────────────────────────────────────

print("\n" + "=" * 60)
print("PARTE 3: COMPARACIÓN ETL vs ELT")
print("=" * 60)

print("""
┌─────────────────────┬────────────────────────┬────────────────────────┐
│                     │          ETL           │          ELT           │
├─────────────────────┼────────────────────────┼────────────────────────┤
│ Dónde transforma    │ Antes de cargar (Python│ Dentro de la DB (SQL)  │
│ Dato crudo guardado │ No (solo dato limpio)  │ Sí (ventas_crudas)     │
│ Flexibilidad        │ Menor (esquema fijo)   │ Mayor (raw disponible) │
│ Trazabilidad        │ Se pierde el crudo     │ Se preserva el crudo   │
│ Herramienta trans.  │ Python/pandas          │ SQL en la base de datos│
│ Aplica bien a       │ Warehouses, regulados  │ Data lakes, lakehouses │
└─────────────────────┴────────────────────────┴────────────────────────┘
""")

print("Registros en ETL (ventas_limpias):", len(resultado_etl))
print("Registros en ELT (ventas_transformadas):", len(resultado_elt))

# Limpieza de archivos de BD
for f in ["etl_database.db", "elt_database.db"]:
    if os.path.exists(f):
        os.remove(f)


# ─────────────────────────────────────────────────────────
# PREGUNTAS DE REFLEXIÓN (responde en tu cuaderno)
# ─────────────────────────────────────────────────────────

print("""
═══════════════════════════════════════════════════════════
PREGUNTAS DE REFLEXIÓN
═══════════════════════════════════════════════════════════

1. En el pipeline ETL, los datos crudos no se guardan en el destino.
   ¿Qué problemas puede generar esto si necesitas re-procesar
   los datos con reglas diferentes en el futuro?

2. En el pipeline ELT, la transformación se hace con SQL.
   ¿Qué ventajas y desventajas tiene usar SQL vs Python
   para transformar datos?

3. Si los datos de ventas contuvieran información sensible
   (ej. nombre completo del comprador y número de cédula),
   ¿qué patrón usarías — ETL o ELT — y por qué?

4. El resultado final de ambos pipelines tiene diferente número
   de filas. Explica exactamente por qué.

5. ¿En qué situación usarías un patrón híbrido (ETL ligero
   para PII + ELT para el resto)?
═══════════════════════════════════════════════════════════
""")
