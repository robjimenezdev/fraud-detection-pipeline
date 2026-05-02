# Fraud Detection Pipeline

Pipeline de detección de fraude en transacciones financieras construido con PySpark y AWS, siguiendo una arquitectura **medallion (Bronze → Silver → Gold)**.

## Arquitectura

```
Raw Data (CSV)
     │
     ▼
┌─────────────────────────────────────────────────────────┐
│  BRONZE  ·  s3://fraud-pipeline/bronze/                 │
│  AWS Lambda · Ingesta · Validación schema · Parquet     │
└─────────────────────────────────────────────────────────┘
     │
     ▼
┌─────────────────────────────────────────────────────────┐
│  SILVER  ·  s3://fraud-pipeline/silver/                 │
│  PySpark (EMR Serverless)                               │
│  · Limpieza y normalización                             │
│  · Feature engineering (velocidad, importe, geoloc.)   │
│  · Reglas de scoring de fraude                          │
└─────────────────────────────────────────────────────────┘
     │
     ▼
┌─────────────────────────────────────────────────────────┐
│  GOLD  ·  s3://fraud-pipeline/gold/                     │
│  Athena · Consultas SQL sobre Parquet                   │
│  QuickSight / Streamlit · Dashboard de negocio          │
└─────────────────────────────────────────────────────────┘
     │
     ▼
  CloudWatch · Logs y alertas del pipeline
```
## Dashboard

![Overview](docs/screenshots/dashboard_overview.png)
![Charts](docs/screenshots/dashboard_charts.png)


## Stack tecnológico

| Capa | Tecnología |
|------|-----------|
| Ingesta | AWS Lambda, S3 |
| Procesamiento | PySpark, EMR Serverless |
| Almacenamiento | S3 (Parquet) |
| Consulta | AWS Athena |
| Visualización | AWS QuickSight / Streamlit |
| Monitoreo | AWS CloudWatch |
| Tests | pytest |

## Dataset

[IEEE-CIS Fraud Detection](https://www.kaggle.com/c/ieee-fraud-detection) — 590.000 transacciones financieras reales anonimizadas proporcionadas por Vesta Corporation.

```bash
# Descarga con Kaggle CLI
kaggle competitions download -c ieee-fraud-detection
```

## Estructura del proyecto

```
fraud-detection-pipeline/
├── data/
│   └── sample_data.csv          # Muestra de 1.000 filas para desarrollo local
├── src/
│   ├── bronze/
│   │   └── ingest.py            # Lambda: ingesta y validación de schema
│   ├── silver/
│   │   ├── transform.py         # PySpark: limpieza + feature engineering
│   │   └── fraud_rules.py       # Reglas de scoring y detección
│   └── gold/
│       └── aggregations.py      # Métricas agregadas para dashboard
├── notebooks/
│   └── fraud_eda.ipynb          # Análisis exploratorio con PySpark
├── dashboard/
│   └── fraud_dashboard.py       # Dashboard interactivo con Streamlit
├── infrastructure/
│   └── setup.sh                 # Comandos AWS CLI para provisionar el entorno
├── tests/
│   └── test_fraud_rules.py      # Unit tests de las reglas de fraude
└── requirements.txt
```

## Inicio rápido (local)

### Requisitos

- Python 3.10+
- Java 11+ (requerido por PySpark)
- AWS CLI configurado

```bash
# 1. Clonar el repositorio
git clone https://github.com/TU_USUARIO/fraud-detection-pipeline.git
cd fraud-detection-pipeline

# 2. Crear entorno virtual e instalar dependencias
python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate
pip install -r requirements.txt

# 3. Ejecutar el pipeline en local con la muestra
python src/silver/transform.py --input data/sample_data.csv --output data/output/

# 4. Lanzar el dashboard
streamlit run dashboard/fraud_dashboard.py
```

## Features de fraude implementadas

| Feature | Descripción |
|---------|-------------|
| `tx_velocity_1h` | Número de transacciones de la misma tarjeta en la última hora |
| `tx_velocity_24h` | Número de transacciones de la misma tarjeta en las últimas 24h |
| `amount_vs_avg` | Ratio entre el importe y la media histórica de la tarjeta |
| `amount_zscore` | Z-score del importe respecto al historial de la tarjeta |
| `cross_country_flag` | Transacciones en distintos países en menos de 2 horas |
| `night_transaction` | Transacción fuera del horario habitual (00:00 – 06:00) |
| `fraud_score` | Score agregado 0–100 combinando todas las reglas |

## Reglas de detección

```python
# Ejemplos de reglas implementadas en src/silver/fraud_rules.py
RULES = [
    {"name": "high_velocity",     "condition": "tx_velocity_1h > 5",      "weight": 30},
    {"name": "unusual_amount",    "condition": "amount_zscore > 3",        "weight": 25},
    {"name": "cross_country",     "condition": "cross_country_flag == 1",  "weight": 35},
    {"name": "night_transaction", "condition": "night_transaction == 1",   "weight": 10},
]
```

## Despliegue en AWS

```bash
# Provisionar infraestructura base
bash infrastructure/setup.sh

# Subir datos a Bronze
aws s3 cp data/sample_data.csv s3://fraud-pipeline/bronze/raw/

# Ejecutar job en EMR Serverless
aws emr-serverless start-job-run \
  --application-id <APP_ID> \
  --execution-role-arn <ROLE_ARN> \
  --job-driver '{
    "sparkSubmit": {
      "entryPoint": "s3://fraud-pipeline/scripts/transform.py"
    }
  }'
```

## Tests

```bash
pytest tests/ -v
```

## Métricas del pipeline (ejemplo)

| Métrica | Valor |
|---------|-------|
| Transacciones procesadas | 590.540 |
| Tasa de fraude detectada | 3,5% |
| Precisión de reglas | 87% |
| Tiempo de procesamiento | ~4 min (EMR Serverless) |

## Autor

Roberto Jiménez Parra · [Cloudpy España](https://www.cloudpy.es) · Ávila
