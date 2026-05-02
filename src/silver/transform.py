"""
Silver layer - PySpark transformation job
Fraud Detection Pipeline · Cloudpy España

Input:  s3://fraud-pipeline/bronze/raw/*.parquet
Output: s3://fraud-pipeline/silver/processed/
"""

import argparse
import logging
from datetime import datetime

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Schema esperado de la capa Bronze
# ---------------------------------------------------------------------------
BRONZE_SCHEMA = StructType([
    StructField("TransactionID",   IntegerType(),   False),
    StructField("TransactionDT",   IntegerType(),   True),   # segundos desde ref.
    StructField("TransactionAmt",  DoubleType(),    True),
    StructField("ProductCD",       StringType(),    True),
    StructField("card1",           IntegerType(),   True),   # ID tarjeta (anonimizado)
    StructField("card4",           StringType(),    True),   # Visa / Mastercard / …
    StructField("card6",           StringType(),    True),   # debit / credit
    StructField("addr1",           DoubleType(),    True),   # código postal comprador
    StructField("addr2",           DoubleType(),    True),   # código postal destino
    StructField("P_emaildomain",   StringType(),    True),
    StructField("isFraud",         IntegerType(),   True),   # label (solo en train)
])

# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------
def build_spark(app_name: str = "FraudPipeline-Silver") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )

# ---------------------------------------------------------------------------
# 1. INGESTA
# ---------------------------------------------------------------------------
def read_bronze(spark: SparkSession, input_path: str):
    logger.info(f"Leyendo Bronze desde: {input_path}")
    df = (
        spark.read
        .schema(BRONZE_SCHEMA)
        .option("mergeSchema", "true")
        .parquet(input_path)
    )
    logger.info(f"Filas leídas: {df.count():,}")
    return df

# ---------------------------------------------------------------------------
# 2. LIMPIEZA
# ---------------------------------------------------------------------------
def clean(df):
    logger.info("Aplicando limpieza...")

    # Eliminar duplicados por TransactionID
    df = df.dropDuplicates(["TransactionID"])

    # Importes inválidos
    df = df.filter(F.col("TransactionAmt") > 0)

    # Normalizar strings
    for col in ("ProductCD", "card4", "card6", "P_emaildomain"):
        df = df.withColumn(col, F.lower(F.trim(F.col(col))))

    # Convertir TransactionDT (segundos desde 2017-12-01) a timestamp real
    REF_DATE = datetime(2017, 12, 1).timestamp()
    df = df.withColumn(
        "transaction_ts",
        F.to_timestamp(F.col("TransactionDT") + F.lit(REF_DATE))
    )

    # Extraer componentes temporales
    df = (
        df
        .withColumn("tx_hour",    F.hour("transaction_ts"))
        .withColumn("tx_dayofweek", F.dayofweek("transaction_ts"))
        .withColumn("tx_date",    F.to_date("transaction_ts"))
    )

    # Imputación: mediana por ProductCD para TransactionAmt nulo
    median_by_product = (
        df.groupBy("ProductCD")
        .agg(F.percentile_approx("TransactionAmt", 0.5).alias("median_amt"))
    )
    df = (
        df.join(median_by_product, on="ProductCD", how="left")
        .withColumn(
            "TransactionAmt",
            F.coalesce(F.col("TransactionAmt"), F.col("median_amt"))
        )
        .drop("median_amt")
    )

    logger.info(f"Filas tras limpieza: {df.count():,}")
    return df

# ---------------------------------------------------------------------------
# 3. FEATURE ENGINEERING
# ---------------------------------------------------------------------------
def build_features(df):
    logger.info("Calculando features de fraude...")

    # Ventanas temporales por tarjeta
    w_card_1h = (
        Window.partitionBy("card1")
        .orderBy(F.col("TransactionDT"))
        .rangeBetween(-3600, 0)          # últimos 3.600 segundos = 1 hora
    )
    w_card_24h = (
        Window.partitionBy("card1")
        .orderBy(F.col("TransactionDT"))
        .rangeBetween(-86400, 0)         # últimas 24 horas
    )
    w_card_all = Window.partitionBy("card1")

    # Velocidad de transacciones
    df = (
        df
        .withColumn("tx_velocity_1h",  F.count("TransactionID").over(w_card_1h))
        .withColumn("tx_velocity_24h", F.count("TransactionID").over(w_card_24h))
    )

    # Estadísticas históricas del importe por tarjeta
    df = (
        df
        .withColumn("card_avg_amt",    F.avg("TransactionAmt").over(w_card_all))
        .withColumn("card_stddev_amt", F.stddev("TransactionAmt").over(w_card_all))
    )

    # Ratio importe vs media y Z-score
    df = (
        df
        .withColumn(
            "amount_vs_avg",
            F.col("TransactionAmt") / F.when(
                F.col("card_avg_amt") > 0, F.col("card_avg_amt")
            ).otherwise(F.lit(1.0))
        )
        .withColumn(
            "amount_zscore",
            F.when(
                F.col("card_stddev_amt") > 0,
                (F.col("TransactionAmt") - F.col("card_avg_amt")) / F.col("card_stddev_amt")
            ).otherwise(F.lit(0.0))
        )
    )

    # Transacción nocturna (00:00 – 06:00)
    df = df.withColumn(
        "night_transaction",
        F.when(F.col("tx_hour").between(0, 5), 1).otherwise(0)
    )

    # Flag de cambio de país/zona (addr1 != addr2)
    df = df.withColumn(
        "cross_country_flag",
        F.when(
            F.col("addr1").isNotNull() & F.col("addr2").isNotNull() &
            (F.col("addr1") != F.col("addr2")),
            1
        ).otherwise(0)
    )

    # Dominio de email de alto riesgo
    HIGH_RISK_DOMAINS = ["anonymous.com", "protonmail.com", "guerrillamail.com"]
    df = df.withColumn(
        "high_risk_email",
        F.when(F.col("P_emaildomain").isin(HIGH_RISK_DOMAINS), 1).otherwise(0)
    )

    # Fin de semana
    df = df.withColumn(
        "is_weekend",
        F.when(F.col("tx_dayofweek").isin(1, 7), 1).otherwise(0)
    )

    return df

# ---------------------------------------------------------------------------
# 4. SCORING DE FRAUDE
# ---------------------------------------------------------------------------
RULES = [
    ("tx_velocity_1h > 5",     "high_velocity",     30),
    ("amount_zscore > 3",      "unusual_amount",     25),
    ("cross_country_flag == 1","cross_country",      35),
    ("night_transaction == 1", "night_tx",           10),
    ("high_risk_email == 1",   "risky_email",        20),
    ("amount_vs_avg > 10",     "spike_amount",       25),
]

def apply_fraud_rules(df):
    logger.info("Aplicando reglas de scoring...")

    for condition, flag_name, _ in RULES:
        df = df.withColumn(flag_name, F.when(F.expr(condition), 1).otherwise(0))

    # Score agregado (0–100) como suma ponderada normalizada
    weights = [w for _, _, w in RULES]
    flags   = [f for _, f, _ in RULES]
    max_score = sum(weights)

    score_expr = sum(
        F.col(flag) * F.lit(weight)
        for flag, (_, _, weight) in zip(flags, RULES)
    )
    df = df.withColumn(
        "fraud_score",
        F.round((score_expr / F.lit(max_score)) * 100, 2)
    )

    # Clasificación por umbral
    df = df.withColumn(
        "risk_level",
        F.when(F.col("fraud_score") >= 60, "HIGH")
        .when(F.col("fraud_score") >= 30, "MEDIUM")
        .otherwise("LOW")
    )

    return df

# ---------------------------------------------------------------------------
# 5. MÉTRICAS DE CALIDAD
# ---------------------------------------------------------------------------
def log_quality_metrics(df):
    total = df.count()
    fraud_high   = df.filter(F.col("risk_level") == "HIGH").count()
    fraud_medium = df.filter(F.col("risk_level") == "MEDIUM").count()
    null_score   = df.filter(F.col("fraud_score").isNull()).count()

    logger.info("=== Métricas de calidad ===")
    logger.info(f"  Total transacciones : {total:,}")
    logger.info(f"  Riesgo ALTO         : {fraud_high:,}  ({fraud_high/total*100:.2f}%)")
    logger.info(f"  Riesgo MEDIO        : {fraud_medium:,} ({fraud_medium/total*100:.2f}%)")
    logger.info(f"  Scores nulos        : {null_score}")

# ---------------------------------------------------------------------------
# 6. ESCRITURA EN SILVER
# ---------------------------------------------------------------------------
def write_silver(df, output_path: str):
    logger.info(f"Escribiendo Silver en: {output_path}")

    # Columnas finales seleccionadas para la capa Silver
    OUTPUT_COLS = [
        "TransactionID", "transaction_ts", "tx_date", "tx_hour", "tx_dayofweek",
        "TransactionAmt", "ProductCD", "card1", "card4", "card6",
        "addr1", "addr2", "P_emaildomain",
        "tx_velocity_1h", "tx_velocity_24h",
        "amount_vs_avg", "amount_zscore",
        "night_transaction", "cross_country_flag",
        "high_risk_email", "is_weekend",
        "high_velocity", "unusual_amount", "cross_country",
        "night_tx", "risky_email", "spike_amount",
        "fraud_score", "risk_level",
        "isFraud",          # label original (si existe)
    ]

    existing = [c for c in OUTPUT_COLS if c in df.columns]

    (
        df.select(existing)
        .repartition(8, "tx_date")
        .write
        .mode("overwrite")
        .partitionBy("tx_date")
        .parquet(output_path)
    )
    logger.info("Escritura completada.")

# ---------------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Fraud Pipeline – Silver transform")
    parser.add_argument("--input",  required=True, help="Ruta Bronze (parquet)")
    parser.add_argument("--output", required=True, help="Ruta Silver (parquet)")
    args = parser.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = read_bronze(spark, args.input)
        df = clean(df)
        df = build_features(df)
        df = apply_fraud_rules(df)
        log_quality_metrics(df)
        write_silver(df, args.output)
        logger.info("Pipeline Silver completado con éxito.")
    except Exception as e:
        logger.error(f"Error en el pipeline: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
