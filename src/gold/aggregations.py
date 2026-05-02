"""
Gold layer - Agregaciones para dashboard de negocio
Fraud Detection Pipeline · Cloudpy España

Input:  s3://fraud-pipeline/silver/processed/
Output: s3://fraud-pipeline/gold/aggregated/
"""

import argparse
import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------
def build_spark(app_name: str = "FraudPipeline-Gold") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# Lectura de la capa Silver
# ---------------------------------------------------------------------------
def read_silver(spark: SparkSession, input_path: str):
    logger.info(f"Leyendo Silver desde: {input_path}")
    df = spark.read.parquet(input_path)
    logger.info(f"Filas leídas: {df.count():,}")
    return df


# ---------------------------------------------------------------------------
# 1. KPIs DIARIOS — tasa de fraude y volumen por día
# ---------------------------------------------------------------------------
def kpis_diarios(df):
    logger.info("Calculando KPIs diarios...")
    return (
        df.groupBy("tx_date")
        .agg(
            F.count("TransactionID").alias("total_transacciones"),
            F.sum(F.when(F.col("risk_level") == "HIGH",  1).otherwise(0)).alias("fraude_alto"),
            F.sum(F.when(F.col("risk_level") == "MEDIUM",1).otherwise(0)).alias("fraude_medio"),
            F.sum(F.when(F.col("risk_level") == "LOW",   1).otherwise(0)).alias("fraude_bajo"),
            F.sum("TransactionAmt").alias("volumen_total_eur"),
            F.avg("TransactionAmt").alias("importe_medio_eur"),
            F.avg("fraud_score").alias("score_medio"),
            # Si existe label real
            F.sum(F.when(F.col("isFraud") == 1, 1).otherwise(0)).alias("fraude_real"),
        )
        .withColumn(
            "tasa_fraude_alto_pct",
            F.round(F.col("fraude_alto") / F.col("total_transacciones") * 100, 2)
        )
        .orderBy("tx_date")
    )


# ---------------------------------------------------------------------------
# 2. FRAUDE POR PRODUCTO — para detectar categorías de mayor riesgo
# ---------------------------------------------------------------------------
def fraude_por_producto(df):
    logger.info("Calculando fraude por producto...")
    return (
        df.groupBy("ProductCD")
        .agg(
            F.count("TransactionID").alias("total"),
            F.sum(F.when(F.col("risk_level") == "HIGH", 1).otherwise(0)).alias("alto_riesgo"),
            F.avg("fraud_score").alias("score_medio"),
            F.avg("TransactionAmt").alias("importe_medio_eur"),
            F.sum("TransactionAmt").alias("volumen_total_eur"),
        )
        .withColumn(
            "tasa_riesgo_alto_pct",
            F.round(F.col("alto_riesgo") / F.col("total") * 100, 2)
        )
        .orderBy(F.desc("tasa_riesgo_alto_pct"))
    )


# ---------------------------------------------------------------------------
# 3. FRAUDE POR HORA — para identificar ventanas temporales de riesgo
# ---------------------------------------------------------------------------
def fraude_por_hora(df):
    logger.info("Calculando fraude por hora del día...")
    return (
        df.groupBy("tx_hour")
        .agg(
            F.count("TransactionID").alias("total"),
            F.sum(F.when(F.col("risk_level") == "HIGH", 1).otherwise(0)).alias("alto_riesgo"),
            F.avg("fraud_score").alias("score_medio"),
        )
        .withColumn(
            "tasa_riesgo_alto_pct",
            F.round(F.col("alto_riesgo") / F.col("total") * 100, 2)
        )
        .withColumn(
            "franja",
            F.when(F.col("tx_hour").between(0,  5), "Madrugada")
            .when(F.col("tx_hour").between(6, 11), "Mañana")
            .when(F.col("tx_hour").between(12,17), "Tarde")
            .otherwise("Noche")
        )
        .orderBy("tx_hour")
    )


# ---------------------------------------------------------------------------
# 4. TOP TARJETAS DE RIESGO — para equipos de revisión manual
# ---------------------------------------------------------------------------
def top_tarjetas_riesgo(df, top_n: int = 100):
    logger.info(f"Calculando top {top_n} tarjetas de riesgo...")
    return (
        df.groupBy("card1")
        .agg(
            F.count("TransactionID").alias("num_transacciones"),
            F.max("fraud_score").alias("score_maximo"),
            F.avg("fraud_score").alias("score_medio"),
            F.sum("TransactionAmt").alias("volumen_total_eur"),
            F.sum(F.when(F.col("risk_level") == "HIGH", 1).otherwise(0)).alias("alertas_alto"),
            F.max("cross_country_flag").alias("tiene_cross_country"),
            F.max("high_risk_email").alias("tiene_email_riesgo"),
        )
        .filter(F.col("alertas_alto") > 0)
        .orderBy(F.desc("score_maximo"), F.desc("alertas_alto"))
        .limit(top_n)
    )


# ---------------------------------------------------------------------------
# 5. DISTRIBUCIÓN DE SCORES — para calibrar umbrales
# ---------------------------------------------------------------------------
def distribucion_scores(df):
    logger.info("Calculando distribución de fraud scores...")

    buckets = [0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100]
    labels  = [f"{buckets[i]}-{buckets[i+1]}" for i in range(len(buckets)-1)]

    conditions = [
        (F.col("fraud_score").between(buckets[i], buckets[i+1] - 0.01), labels[i])
        for i in range(len(labels))
    ]

    expr = conditions[0][1]
    col  = F.when(conditions[0][0], conditions[0][1])
    for condition, label in conditions[1:]:
        col = col.when(condition, label)
    col = col.otherwise("100")

    return (
        df.withColumn("score_bucket", col)
        .groupBy("score_bucket")
        .agg(
            F.count("TransactionID").alias("num_transacciones"),
            F.avg("TransactionAmt").alias("importe_medio_eur"),
            F.sum(F.when(F.col("isFraud") == 1, 1).otherwise(0)).alias("fraude_real"),
        )
        .orderBy("score_bucket")
    )


# ---------------------------------------------------------------------------
# 6. MÉTRICAS DE REGLAS — efectividad de cada regla por separado
# ---------------------------------------------------------------------------
def efectividad_reglas(df):
    logger.info("Calculando efectividad de reglas...")

    rule_flags = [
        ("high_velocity",  "Velocidad alta (>5 tx/h)"),
        ("unusual_amount", "Importe anómalo (z>3)"),
        ("cross_country",  "Cambio de país"),
        ("night_tx",       "Transacción nocturna"),
        ("risky_email",    "Email de riesgo"),
        ("spike_amount",   "Spike de importe (>10x)"),
    ]

    rows = []
    total = df.count()
    for flag, desc in rule_flags:
        if flag in df.columns:
            triggered = df.filter(F.col(flag) == 1)
            count     = triggered.count()
            fraud_real = triggered.filter(F.col("isFraud") == 1).count() \
                         if "isFraud" in df.columns else None
            rows.append((flag, desc, count, round(count / total * 100, 2), fraud_real))

    schema = ["flag", "descripcion", "activaciones", "pct_activacion", "fraudes_reales"]
    return df.sparkSession.createDataFrame(rows, schema=schema)


# ---------------------------------------------------------------------------
# Escritura en Gold
# ---------------------------------------------------------------------------
def write_gold(df, output_path: str, table_name: str):
    path = f"{output_path}{table_name}/"
    logger.info(f"Escribiendo Gold: {path}")
    (
        df.coalesce(1)          # una partición por tabla agregada
        .write
        .mode("overwrite")
        .parquet(path)
    )
    logger.info(f"  {table_name} → {df.count():,} filas")


# ---------------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Fraud Pipeline – Gold aggregations")
    parser.add_argument("--input",  required=True, help="Ruta Silver (parquet)")
    parser.add_argument("--output", required=True, help="Ruta Gold (parquet)")
    args = parser.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = read_silver(spark, args.input)
        df.cache()   # reutilizamos el mismo DF en todas las agregaciones

        write_gold(kpis_diarios(df),          args.output, "kpis_diarios")
        write_gold(fraude_por_producto(df),   args.output, "fraude_por_producto")
        write_gold(fraude_por_hora(df),       args.output, "fraude_por_hora")
        write_gold(top_tarjetas_riesgo(df),   args.output, "top_tarjetas_riesgo")
        write_gold(distribucion_scores(df),   args.output, "distribucion_scores")
        write_gold(efectividad_reglas(df),    args.output, "efectividad_reglas")

        logger.info("Pipeline Gold completado con éxito.")

    except Exception as e:
        logger.error(f"Error en el pipeline Gold: {e}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
