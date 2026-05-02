"""
Tests unitarios para las reglas de detección de fraude
Fraud Detection Pipeline · Cloudpy España

Ejecutar: pytest tests/test_fraud_rules.py -v
"""

import pytest
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType
)

# ---------------------------------------------------------------------------
# Fixture: SparkSession compartida para todos los tests
# ---------------------------------------------------------------------------
@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("FraudPipelineTests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


# ---------------------------------------------------------------------------
# Fixture: schema base de transacciones
# ---------------------------------------------------------------------------
@pytest.fixture(scope="session")
def base_schema():
    return StructType([
        StructField("TransactionID",   IntegerType(),   False),
        StructField("TransactionDT",   IntegerType(),   True),
        StructField("TransactionAmt",  DoubleType(),    True),
        StructField("ProductCD",       StringType(),    True),
        StructField("card1",           IntegerType(),   True),
        StructField("card4",           StringType(),    True),
        StructField("card6",           StringType(),    True),
        StructField("addr1",           DoubleType(),    True),
        StructField("addr2",           DoubleType(),    True),
        StructField("P_emaildomain",   StringType(),    True),
        StructField("tx_hour",         IntegerType(),   True),
        StructField("tx_dayofweek",    IntegerType(),   True),
        StructField("isFraud",         IntegerType(),   True),
    ])


# ---------------------------------------------------------------------------
# Helper: construye un DataFrame mínimo a partir de una lista de dicts
# ---------------------------------------------------------------------------
def make_df(spark, schema, rows):
    return spark.createDataFrame(rows, schema=schema)


# ===========================================================================
# 1. TESTS DE LIMPIEZA
# ===========================================================================
class TestCleaning:

    def test_removes_negative_amounts(self, spark, base_schema):
        """Transacciones con importe <= 0 deben eliminarse."""
        from src.silver.transform import clean

        rows = [
            (1, 1000, 150.0,  "W", 1001, "visa", "debit", 10.0, 10.0, "gmail.com", 14, 3, 0),
            (2, 2000, -50.0,  "W", 1001, "visa", "debit", 10.0, 10.0, "gmail.com", 14, 3, 0),
            (3, 3000, 0.0,    "W", 1001, "visa", "debit", 10.0, 10.0, "gmail.com", 14, 3, 0),
        ]
        df = make_df(spark, base_schema, rows)
        result = clean(df)
        assert result.count() == 1
        assert result.first()["TransactionID"] == 1

    def test_removes_duplicate_transactions(self, spark, base_schema):
        """Duplicados por TransactionID deben quedar en una sola fila."""
        from src.silver.transform import clean

        rows = [
            (1, 1000, 100.0, "W", 1001, "visa", "debit", 10.0, 10.0, "gmail.com", 14, 3, 0),
            (1, 1000, 100.0, "W", 1001, "visa", "debit", 10.0, 10.0, "gmail.com", 14, 3, 0),
            (2, 2000, 200.0, "W", 1002, "visa", "debit", 10.0, 10.0, "gmail.com", 14, 3, 0),
        ]
        df = make_df(spark, base_schema, rows)
        result = clean(df)
        assert result.count() == 2

    def test_normalizes_product_cd_to_lowercase(self, spark, base_schema):
        """ProductCD debe quedar en minúsculas y sin espacios."""
        from src.silver.transform import clean

        rows = [
            (1, 1000, 100.0, "  W  ", 1001, "VISA", "DEBIT", 10.0, 10.0, "Gmail.COM", 14, 3, 0),
        ]
        df = make_df(spark, base_schema, rows)
        result = clean(df)
        row = result.first()
        assert row["ProductCD"] == "w"
        assert row["card4"] == "visa"
        assert row["P_emaildomain"] == "gmail.com"

    def test_generates_timestamp_from_transaction_dt(self, spark, base_schema):
        """TransactionDT debe convertirse en un campo transaction_ts válido."""
        from src.silver.transform import clean

        rows = [
            (1, 86400, 100.0, "w", 1001, "visa", "debit", 10.0, 10.0, "gmail.com", 14, 3, 0),
        ]
        df = make_df(spark, base_schema, rows)
        result = clean(df)
        assert "transaction_ts" in result.columns
        assert result.first()["transaction_ts"] is not None


# ===========================================================================
# 2. TESTS DE FEATURE ENGINEERING
# ===========================================================================
class TestFeatureEngineering:

    def _base_clean_row(self, tx_id, tx_dt, amount, card1,
                         addr1=10.0, addr2=10.0, email="gmail.com", tx_hour=14):
        return (tx_id, tx_dt, amount, "w", card1, "visa", "debit",
                addr1, addr2, email, tx_hour, 3, 0)

    def test_night_transaction_flag_between_midnight_and_6am(self, spark, base_schema):
        """Horas 0–5 deben marcar night_transaction = 1."""
        from src.silver.transform import build_features

        rows = [
            self._base_clean_row(1, 1000, 100.0, 1001, tx_hour=3),
            self._base_clean_row(2, 2000, 100.0, 1002, tx_hour=14),
        ]
        df = make_df(spark, base_schema, rows)
        # Añadimos transaction_ts mínimo para que build_features no falle
        df = df.withColumn("TransactionDT", F.col("TransactionDT"))
        result = build_features(df)
        night_rows = {r["TransactionID"]: r["night_transaction"]
                      for r in result.collect()}
        assert night_rows[1] == 1
        assert night_rows[2] == 0

    def test_cross_country_flag_when_addresses_differ(self, spark, base_schema):
        """addr1 != addr2 debe activar cross_country_flag."""
        from src.silver.transform import build_features

        rows = [
            self._base_clean_row(1, 1000, 100.0, 1001, addr1=10.0, addr2=99.0),
            self._base_clean_row(2, 2000, 100.0, 1002, addr1=10.0, addr2=10.0),
        ]
        df = make_df(spark, base_schema, rows)
        result = build_features(df)
        flags = {r["TransactionID"]: r["cross_country_flag"] for r in result.collect()}
        assert flags[1] == 1
        assert flags[2] == 0

    def test_high_risk_email_detection(self, spark, base_schema):
        """Dominios de alto riesgo deben marcar high_risk_email = 1."""
        from src.silver.transform import build_features

        rows = [
            self._base_clean_row(1, 1000, 100.0, 1001, email="anonymous.com"),
            self._base_clean_row(2, 2000, 100.0, 1002, email="protonmail.com"),
            self._base_clean_row(3, 3000, 100.0, 1003, email="gmail.com"),
        ]
        df = make_df(spark, base_schema, rows)
        result = build_features(df)
        flags = {r["TransactionID"]: r["high_risk_email"] for r in result.collect()}
        assert flags[1] == 1
        assert flags[2] == 1
        assert flags[3] == 0

    def test_amount_zscore_is_zero_when_single_transaction(self, spark, base_schema):
        """Con una sola transacción por tarjeta la desviación es nula → zscore = 0."""
        from src.silver.transform import build_features

        rows = [self._base_clean_row(1, 1000, 500.0, 9999)]
        df = make_df(spark, base_schema, rows)
        result = build_features(df)
        assert result.first()["amount_zscore"] == 0.0

    def test_is_weekend_flag(self, spark, base_schema):
        """Domingo (1) y sábado (7) deben marcar is_weekend = 1."""
        from src.silver.transform import build_features

        rows = [
            self._base_clean_row(1, 1000, 100.0, 1001),   # dayofweek=3 (martes)
            self._base_clean_row(2, 2000, 100.0, 1002),
        ]
        df = make_df(spark, base_schema, rows)
        df = df.withColumn("tx_dayofweek",
                           F.when(F.col("TransactionID") == 1, 3)
                            .otherwise(F.lit(1)))   # domingo
        result = build_features(df)
        flags = {r["TransactionID"]: r["is_weekend"] for r in result.collect()}
        assert flags[1] == 0
        assert flags[2] == 1


# ===========================================================================
# 3. TESTS DE SCORING DE FRAUDE
# ===========================================================================
class TestFraudScoring:

    def _scored_row(self, spark, tx_id, velocity=0, zscore=0.0,
                    cross=0, night=0, risky_email=0, amt_vs_avg=1.0):
        schema = StructType([
            StructField("TransactionID",     IntegerType(), False),
            StructField("tx_velocity_1h",    IntegerType(), True),
            StructField("amount_zscore",     DoubleType(),  True),
            StructField("cross_country_flag",IntegerType(), True),
            StructField("night_transaction", IntegerType(), True),
            StructField("high_risk_email",   IntegerType(), True),
            StructField("amount_vs_avg",     DoubleType(),  True),
        ])
        rows = [(tx_id, velocity, zscore, cross, night, risky_email, amt_vs_avg)]
        return spark.createDataFrame(rows, schema=schema)

    def test_clean_transaction_scores_low(self, spark):
        """Una transacción sin ninguna señal de fraude debe ser LOW."""
        from src.silver.transform import apply_fraud_rules

        df = self._scored_row(spark, tx_id=1)
        result = apply_fraud_rules(df)
        row = result.first()
        assert row["risk_level"] == "LOW"
        assert row["fraud_score"] == 0.0

    def test_all_rules_triggered_scores_high(self, spark):
        """Con todas las reglas activas el score debe ser HIGH (>= 60)."""
        from src.silver.transform import apply_fraud_rules

        df = self._scored_row(
            spark, tx_id=2,
            velocity=10, zscore=5.0, cross=1,
            night=1, risky_email=1, amt_vs_avg=15.0
        )
        result = apply_fraud_rules(df)
        row = result.first()
        assert row["risk_level"] == "HIGH"
        assert row["fraud_score"] >= 60

    def test_partial_rules_medium_risk(self, spark):
        """Pocas reglas activas deben producir MEDIUM (30–59)."""
        from src.silver.transform import apply_fraud_rules

        df = self._scored_row(spark, tx_id=3, cross=1, night=1)
        result = apply_fraud_rules(df)
        row = result.first()
        assert row["risk_level"] == "MEDIUM"
        assert 30 <= row["fraud_score"] < 60

    def test_fraud_score_bounded_0_to_100(self, spark):
        """El fraud_score siempre debe estar entre 0 y 100."""
        from src.silver.transform import apply_fraud_rules

        df = self._scored_row(
            spark, tx_id=4,
            velocity=100, zscore=50.0, cross=1,
            night=1, risky_email=1, amt_vs_avg=999.0
        )
        result = apply_fraud_rules(df)
        score = result.first()["fraud_score"]
        assert 0.0 <= score <= 100.0

    def test_high_velocity_flag_triggered(self, spark):
        """velocity_1h > 5 debe activar el flag high_velocity."""
        from src.silver.transform import apply_fraud_rules

        df = self._scored_row(spark, tx_id=5, velocity=6)
        result = apply_fraud_rules(df)
        assert result.first()["high_velocity"] == 1

    def test_high_velocity_flag_not_triggered(self, spark):
        """velocity_1h <= 5 no debe activar high_velocity."""
        from src.silver.transform import apply_fraud_rules

        df = self._scored_row(spark, tx_id=6, velocity=5)
        result = apply_fraud_rules(df)
        assert result.first()["high_velocity"] == 0


# ===========================================================================
# 4. TESTS DE INTEGRIDAD DE DATOS
# ===========================================================================
class TestDataIntegrity:

    def test_output_has_no_null_fraud_scores(self, spark):
        """Ninguna fila debe tener fraud_score nulo tras el pipeline completo."""
        from src.silver.transform import apply_fraud_rules

        schema = StructType([
            StructField("TransactionID",     IntegerType(), False),
            StructField("tx_velocity_1h",    IntegerType(), True),
            StructField("amount_zscore",     DoubleType(),  True),
            StructField("cross_country_flag",IntegerType(), True),
            StructField("night_transaction", IntegerType(), True),
            StructField("high_risk_email",   IntegerType(), True),
            StructField("amount_vs_avg",     DoubleType(),  True),
        ])
        rows = [
            (1, 0,  0.0, 0, 0, 0, 1.0),
            (2, 10, 5.0, 1, 1, 1, 20.0),
            (3, 3,  1.5, 0, 1, 0, 2.0),
        ]
        df = spark.createDataFrame(rows, schema=schema)
        result = apply_fraud_rules(df)
        null_count = result.filter(F.col("fraud_score").isNull()).count()
        assert null_count == 0

    def test_risk_level_only_valid_values(self, spark):
        """risk_level solo puede contener LOW, MEDIUM o HIGH."""
        from src.silver.transform import apply_fraud_rules

        schema = StructType([
            StructField("TransactionID",     IntegerType(), False),
            StructField("tx_velocity_1h",    IntegerType(), True),
            StructField("amount_zscore",     DoubleType(),  True),
            StructField("cross_country_flag",IntegerType(), True),
            StructField("night_transaction", IntegerType(), True),
            StructField("high_risk_email",   IntegerType(), True),
            StructField("amount_vs_avg",     DoubleType(),  True),
        ])
        rows = [(i, i, float(i), i % 2, i % 2, i % 2, float(i+1)) for i in range(10)]
        df = spark.createDataFrame(rows, schema=schema)
        result = apply_fraud_rules(df)

        valid_levels = {"LOW", "MEDIUM", "HIGH"}
        levels_found = {r["risk_level"] for r in result.select("risk_level").collect()}
        assert levels_found.issubset(valid_levels)
