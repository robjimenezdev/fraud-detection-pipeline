#!/usr/bin/env bash
# =============================================================================
# infrastructure/setup.sh
# Provisiona la infraestructura AWS para el Fraud Detection Pipeline
#
# Uso:
#   chmod +x infrastructure/setup.sh
#   ./infrastructure/setup.sh
#
# Requisitos:
#   - AWS CLI configurado (aws configure)
#   - Permisos: S3, Lambda, IAM, EMR, Athena, Glue
# =============================================================================

set -euo pipefail

# ---------------------------------------------------------------------------
# Variables — ajusta según tu entorno
# ---------------------------------------------------------------------------
AWS_REGION="eu-west-1"
AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
BUCKET_NAME="fraud-pipeline-${AWS_ACCOUNT_ID}"
LAMBDA_ROLE_NAME="fraud-pipeline-lambda-role"
EMR_ROLE_NAME="fraud-pipeline-emr-role"
ATHENA_DATABASE="fraud_detection"
ATHENA_WORKGROUP="fraud-pipeline"

echo "============================================"
echo " Fraud Detection Pipeline — Setup AWS"
echo " Account : ${AWS_ACCOUNT_ID}"
echo " Region  : ${AWS_REGION}"
echo " Bucket  : ${BUCKET_NAME}"
echo "============================================"

# ---------------------------------------------------------------------------
# 1. BUCKET S3 — capas Bronze / Silver / Gold
# ---------------------------------------------------------------------------
echo ""
echo "[1/6] Creando bucket S3..."

aws s3api create-bucket \
  --bucket "${BUCKET_NAME}" \
  --region "${AWS_REGION}" \
  --create-bucket-configuration LocationConstraint="${AWS_REGION}"

# Estructura de carpetas
for PREFIX in bronze/raw silver/processed gold/aggregated scripts logs; do
  aws s3api put-object \
    --bucket "${BUCKET_NAME}" \
    --key "${PREFIX}/"
done

# Bloquear acceso público
aws s3api put-public-access-block \
  --bucket "${BUCKET_NAME}" \
  --public-access-block-configuration \
    "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

# Cifrado por defecto (SSE-S3)
aws s3api put-bucket-encryption \
  --bucket "${BUCKET_NAME}" \
  --server-side-encryption-configuration '{
    "Rules": [{
      "ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}
    }]
  }'

echo "  Bucket creado: s3://${BUCKET_NAME}"

# ---------------------------------------------------------------------------
# 2. ROL IAM — Lambda
# ---------------------------------------------------------------------------
echo ""
echo "[2/6] Creando rol IAM para Lambda..."

aws iam create-role \
  --role-name "${LAMBDA_ROLE_NAME}" \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"Service": "lambda.amazonaws.com"},
      "Action": "sts:AssumeRole"
    }]
  }' || echo "  Rol ya existe, continuando..."

# Política inline: S3 + CloudWatch Logs
aws iam put-role-policy \
  --role-name "${LAMBDA_ROLE_NAME}" \
  --policy-name "fraud-lambda-policy" \
  --policy-document "{
    \"Version\": \"2012-10-17\",
    \"Statement\": [
      {
        \"Effect\": \"Allow\",
        \"Action\": [\"s3:GetObject\", \"s3:PutObject\", \"s3:ListBucket\"],
        \"Resource\": [
          \"arn:aws:s3:::${BUCKET_NAME}\",
          \"arn:aws:s3:::${BUCKET_NAME}/*\"
        ]
      },
      {
        \"Effect\": \"Allow\",
        \"Action\": [
          \"logs:CreateLogGroup\",
          \"logs:CreateLogStream\",
          \"logs:PutLogEvents\"
        ],
        \"Resource\": \"arn:aws:logs:*:*:*\"
      }
    ]
  }"

echo "  Rol Lambda creado: ${LAMBDA_ROLE_NAME}"

# ---------------------------------------------------------------------------
# 3. ROL IAM — EMR Serverless
# ---------------------------------------------------------------------------
echo ""
echo "[3/6] Creando rol IAM para EMR Serverless..."

aws iam create-role \
  --role-name "${EMR_ROLE_NAME}" \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"Service": "emr-serverless.amazonaws.com"},
      "Action": "sts:AssumeRole"
    }]
  }' || echo "  Rol ya existe, continuando..."

aws iam put-role-policy \
  --role-name "${EMR_ROLE_NAME}" \
  --policy-name "fraud-emr-policy" \
  --policy-document "{
    \"Version\": \"2012-10-17\",
    \"Statement\": [
      {
        \"Effect\": \"Allow\",
        \"Action\": [
          \"s3:GetObject\", \"s3:PutObject\",
          \"s3:DeleteObject\", \"s3:ListBucket\"
        ],
        \"Resource\": [
          \"arn:aws:s3:::${BUCKET_NAME}\",
          \"arn:aws:s3:::${BUCKET_NAME}/*\"
        ]
      },
      {
        \"Effect\": \"Allow\",
        \"Action\": [
          \"logs:CreateLogGroup\",
          \"logs:CreateLogStream\",
          \"logs:PutLogEvents\",
          \"logs:DescribeLogGroups\",
          \"logs:DescribeLogStreams\"
        ],
        \"Resource\": \"arn:aws:logs:*:*:*\"
      }
    ]
  }"

echo "  Rol EMR creado: ${EMR_ROLE_NAME}"

# ---------------------------------------------------------------------------
# 4. EMR SERVERLESS — Aplicación PySpark
# ---------------------------------------------------------------------------
echo ""
echo "[4/6] Creando aplicación EMR Serverless..."

EMR_APP_ID=$(aws emr-serverless create-application \
  --name "fraud-detection-pipeline" \
  --type "SPARK" \
  --release-label "emr-7.1.0" \
  --initial-capacity '{
    "DRIVER": {
      "workerCount": 1,
      "workerConfiguration": {
        "cpu": "2vCPU",
        "memory": "4GB"
      }
    },
    "EXECUTOR": {
      "workerCount": 2,
      "workerConfiguration": {
        "cpu": "2vCPU",
        "memory": "4GB"
      }
    }
  }' \
  --auto-stop-configuration '{"enabled": true, "idleTimeoutMinutes": 15}' \
  --query "applicationId" \
  --output text)

echo "  EMR App creada: ${EMR_APP_ID}"
echo "  Guardando en .env..."
echo "EMR_APP_ID=${EMR_APP_ID}" >> .env

# ---------------------------------------------------------------------------
# 5. ATHENA — Base de datos y workgroup
# ---------------------------------------------------------------------------
echo ""
echo "[5/6] Configurando Athena..."

aws athena create-work-group \
  --name "${ATHENA_WORKGROUP}" \
  --configuration "{
    \"ResultConfiguration\": {
      \"OutputLocation\": \"s3://${BUCKET_NAME}/athena-results/\",
      \"EncryptionConfiguration\": {\"EncryptionOption\": \"SSE_S3\"}
    },
    \"EnforceWorkGroupConfiguration\": true,
    \"PublishCloudWatchMetricsEnabled\": true
  }" || echo "  Workgroup ya existe, continuando..."

aws athena start-query-execution \
  --query-string "CREATE DATABASE IF NOT EXISTS ${ATHENA_DATABASE}" \
  --work-group "${ATHENA_WORKGROUP}" \
  --query-execution-context "Catalog=AwsDataCatalog" > /dev/null

echo "  Athena database: ${ATHENA_DATABASE}"

# Crear tabla externa sobre la capa Gold
aws athena start-query-execution \
  --query-string "
    CREATE EXTERNAL TABLE IF NOT EXISTS ${ATHENA_DATABASE}.transactions_gold (
      TransactionID     INT,
      transaction_ts    TIMESTAMP,
      tx_hour           INT,
      tx_dayofweek      INT,
      TransactionAmt    DOUBLE,
      ProductCD         STRING,
      card4             STRING,
      card6             STRING,
      tx_velocity_1h    INT,
      tx_velocity_24h   INT,
      amount_vs_avg     DOUBLE,
      amount_zscore     DOUBLE,
      night_transaction INT,
      cross_country_flag INT,
      fraud_score       DOUBLE,
      risk_level        STRING,
      isFraud           INT
    )
    PARTITIONED BY (tx_date DATE)
    STORED AS PARQUET
    LOCATION 's3://${BUCKET_NAME}/gold/aggregated/'
    TBLPROPERTIES ('parquet.compression'='SNAPPY')
  " \
  --work-group "${ATHENA_WORKGROUP}" \
  --query-execution-context "Database=${ATHENA_DATABASE},Catalog=AwsDataCatalog" > /dev/null

echo "  Tabla Gold registrada en Athena"

# ---------------------------------------------------------------------------
# 6. SUBIR SCRIPT PYSPARK A S3
# ---------------------------------------------------------------------------
echo ""
echo "[6/6] Subiendo scripts PySpark a S3..."

aws s3 cp src/silver/transform.py \
  "s3://${BUCKET_NAME}/scripts/transform.py"

aws s3 cp src/gold/aggregations.py \
  "s3://${BUCKET_NAME}/scripts/aggregations.py"

echo "  Scripts subidos a s3://${BUCKET_NAME}/scripts/"

# ---------------------------------------------------------------------------
# Resumen final
# ---------------------------------------------------------------------------
echo ""
echo "============================================"
echo " Setup completado"
echo "============================================"
echo " Bucket S3    : s3://${BUCKET_NAME}"
echo " EMR App ID   : ${EMR_APP_ID}"
echo " Athena DB    : ${ATHENA_DATABASE}"
echo " Workgroup    : ${ATHENA_WORKGROUP}"
echo ""
echo " Próximo paso — ejecutar el pipeline:"
echo ""
echo "   aws emr-serverless start-job-run \\"
echo "     --application-id ${EMR_APP_ID} \\"
echo "     --execution-role-arn arn:aws:iam::${AWS_ACCOUNT_ID}:role/${EMR_ROLE_NAME} \\"
echo "     --job-driver '{"
echo "       \"sparkSubmit\": {"
echo "         \"entryPoint\": \"s3://${BUCKET_NAME}/scripts/transform.py\","
echo "         \"arguments\": ["
echo "           \"--input\",  \"s3://${BUCKET_NAME}/bronze/raw/\","
echo "           \"--output\", \"s3://${BUCKET_NAME}/silver/processed/\""
echo "         ]"
echo "       }"
echo "     }'"
echo "============================================"
