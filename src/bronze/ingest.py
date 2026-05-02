"""
Bronze layer - AWS Lambda de ingesta
Fraud Detection Pipeline · Cloudpy España

Trigger : S3 Event (s3:ObjectCreated:*) en bronze/raw/
Función  : Valida schema, convierte CSV → Parquet y registra métricas
"""

import json
import logging
import os
from io import BytesIO, StringIO
from urllib.parse import unquote_plus

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ---------------------------------------------------------------------------
# Configuración desde variables de entorno (Lambda Environment Variables)
# ---------------------------------------------------------------------------
DEST_BUCKET   = os.environ.get("DEST_BUCKET", "fraud-pipeline")
DEST_PREFIX   = os.environ.get("DEST_PREFIX", "bronze/validated/")
MAX_FILE_MB   = int(os.environ.get("MAX_FILE_MB", "500"))
METRICS_NS    = os.environ.get("METRICS_NS", "FraudPipeline/Bronze")

# ---------------------------------------------------------------------------
# Schema esperado — tipos estrictos para validación
# ---------------------------------------------------------------------------
EXPECTED_COLUMNS = {
    "TransactionID":  "int64",
    "TransactionDT":  "int64",
    "TransactionAmt": "float64",
    "ProductCD":      "object",
    "card1":          "float64",
    "card4":          "object",
    "card6":          "object",
    "addr1":          "float64",
    "addr2":          "float64",
    "P_emaildomain":  "object",
    "isFraud":        "float64",   # opcional, solo en train
}

REQUIRED_COLUMNS = [
    "TransactionID", "TransactionDT", "TransactionAmt", "ProductCD"
]

# ---------------------------------------------------------------------------
# Clientes AWS (reutilizados entre invocaciones en el mismo contenedor)
# ---------------------------------------------------------------------------
s3  = boto3.client("s3")
cw  = boto3.client("cloudwatch")


# ---------------------------------------------------------------------------
# 1. LECTURA DEL CSV DESDE S3
# ---------------------------------------------------------------------------
def read_csv_from_s3(bucket: str, key: str) -> pd.DataFrame:
    logger.info(f"Leyendo s3://{bucket}/{key}")

    # Comprobación de tamaño antes de descargar
    head = s3.head_object(Bucket=bucket, Key=key)
    size_mb = head["ContentLength"] / (1024 ** 2)
    if size_mb > MAX_FILE_MB:
        raise ValueError(
            f"Archivo demasiado grande: {size_mb:.1f} MB (máximo {MAX_FILE_MB} MB)"
        )

    response = s3.get_object(Bucket=bucket, Key=key)
    content  = response["Body"].read().decode("utf-8")
    df = pd.read_csv(StringIO(content), low_memory=False)

    logger.info(f"CSV leído: {len(df):,} filas · {len(df.columns)} columnas · {size_mb:.1f} MB")
    return df


# ---------------------------------------------------------------------------
# 2. VALIDACIÓN DE SCHEMA
# ---------------------------------------------------------------------------
def validate_schema(df: pd.DataFrame) -> dict:
    errors   = []
    warnings = []

    # Columnas obligatorias
    missing_required = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing_required:
        errors.append(f"Columnas obligatorias ausentes: {missing_required}")

    # Columnas esperadas opcionales
    missing_optional = [
        c for c in EXPECTED_COLUMNS if c not in REQUIRED_COLUMNS and c not in df.columns
    ]
    if missing_optional:
        warnings.append(f"Columnas opcionales ausentes: {missing_optional}")

    # Columnas extra inesperadas
    extra_cols = [c for c in df.columns if c not in EXPECTED_COLUMNS]
    if extra_cols:
        warnings.append(f"Columnas extra (se ignorarán): {extra_cols}")

    # TransactionID único
    if "TransactionID" in df.columns:
        duplicates = df["TransactionID"].duplicated().sum()
        if duplicates > 0:
            errors.append(f"TransactionID duplicado: {duplicates:,} filas")

    # TransactionAmt positivo
    if "TransactionAmt" in df.columns:
        invalid_amt = (df["TransactionAmt"] <= 0).sum()
        if invalid_amt > 0:
            warnings.append(f"Importes inválidos (<= 0): {invalid_amt:,} filas")

    # Porcentaje de nulos por columna obligatoria
    for col in REQUIRED_COLUMNS:
        if col in df.columns:
            null_pct = df[col].isna().mean() * 100
            if null_pct > 20:
                errors.append(f"Columna '{col}' tiene {null_pct:.1f}% de nulos")
            elif null_pct > 5:
                warnings.append(f"Columna '{col}' tiene {null_pct:.1f}% de nulos")

    result = {
        "valid":    len(errors) == 0,
        "errors":   errors,
        "warnings": warnings,
        "rows":     len(df),
        "columns":  list(df.columns),
    }

    if errors:
        logger.error(f"Validación fallida: {errors}")
    if warnings:
        logger.warning(f"Advertencias: {warnings}")

    return result


# ---------------------------------------------------------------------------
# 3. CONVERSIÓN A PARQUET
# ---------------------------------------------------------------------------
def to_parquet_bytes(df: pd.DataFrame) -> bytes:
    # Conservar solo columnas conocidas
    known_cols = [c for c in EXPECTED_COLUMNS if c in df.columns]
    df = df[known_cols].copy()

    # Castear tipos
    for col, dtype in EXPECTED_COLUMNS.items():
        if col in df.columns:
            try:
                df[col] = df[col].astype(dtype)
            except (ValueError, TypeError) as e:
                logger.warning(f"No se pudo castear '{col}' a {dtype}: {e}")

    # Serializar a Parquet en memoria
    table  = pa.Table.from_pandas(df, preserve_index=False)
    buffer = BytesIO()
    pq.write_table(
        table, buffer,
        compression="snappy",
        write_statistics=True,
    )
    buffer.seek(0)
    return buffer.read()


# ---------------------------------------------------------------------------
# 4. ESCRITURA EN S3
# ---------------------------------------------------------------------------
def write_parquet_to_s3(data: bytes, source_key: str) -> str:
    # Construir clave destino manteniendo la fecha si existe en el path
    filename    = source_key.split("/")[-1].replace(".csv", ".parquet")
    dest_key    = f"{DEST_PREFIX}{filename}"

    s3.put_object(
        Bucket      = DEST_BUCKET,
        Key         = dest_key,
        Body        = data,
        ContentType = "application/octet-stream",
        Metadata    = {"source-key": source_key, "pipeline": "fraud-detection"},
    )
    logger.info(f"Parquet escrito: s3://{DEST_BUCKET}/{dest_key} ({len(data)/1024:.1f} KB)")
    return dest_key


# ---------------------------------------------------------------------------
# 5. MÉTRICAS CLOUDWATCH
# ---------------------------------------------------------------------------
def publish_metrics(rows: int, valid: bool, error_count: int):
    try:
        cw.put_metric_data(
            Namespace  = METRICS_NS,
            MetricData = [
                {
                    "MetricName": "RowsIngested",
                    "Value":      rows,
                    "Unit":       "Count",
                },
                {
                    "MetricName": "ValidationSuccess",
                    "Value":      1 if valid else 0,
                    "Unit":       "Count",
                },
                {
                    "MetricName": "ValidationErrors",
                    "Value":      error_count,
                    "Unit":       "Count",
                },
            ],
        )
    except Exception as e:
        logger.warning(f"No se pudieron publicar métricas en CloudWatch: {e}")


# ---------------------------------------------------------------------------
# HANDLER PRINCIPAL
# ---------------------------------------------------------------------------
def handler(event, context):
    """
    Entrada: evento S3 con uno o más registros (ObjectCreated)
    Salida:  dict con resultado de cada archivo procesado
    """
    results = []

    for record in event.get("Records", []):
        bucket = record["s3"]["bucket"]["name"]
        key    = unquote_plus(record["s3"]["object"]["key"])

        # Solo procesar CSV
        if not key.lower().endswith(".csv"):
            logger.info(f"Ignorando archivo no CSV: {key}")
            continue

        result = {"source": f"s3://{bucket}/{key}", "status": "error"}

        try:
            # 1. Leer
            df = read_csv_from_s3(bucket, key)

            # 2. Validar
            validation = validate_schema(df)
            result["validation"] = validation

            if not validation["valid"]:
                publish_metrics(len(df), valid=False, error_count=len(validation["errors"]))
                result["status"] = "validation_failed"
                results.append(result)
                continue

            # 3. Convertir
            parquet_bytes = to_parquet_bytes(df)

            # 4. Escribir
            dest_key = write_parquet_to_s3(parquet_bytes, key)

            # 5. Métricas
            publish_metrics(len(df), valid=True, error_count=len(validation["errors"]))

            result.update({
                "status":      "ok",
                "rows":        len(df),
                "destination": f"s3://{DEST_BUCKET}/{dest_key}",
                "size_kb":     round(len(parquet_bytes) / 1024, 1),
                "warnings":    validation["warnings"],
            })

        except ValueError as e:
            logger.error(f"Error de validación en {key}: {e}")
            result["error"] = str(e)
            publish_metrics(0, valid=False, error_count=1)

        except Exception as e:
            logger.error(f"Error inesperado procesando {key}: {e}", exc_info=True)
            result["error"] = str(e)
            publish_metrics(0, valid=False, error_count=1)

        results.append(result)

    logger.info(f"Resumen: {json.dumps(results, indent=2, default=str)}")
    return {"statusCode": 200, "body": results}
