"""
Dashboard de detección de fraude
Fraud Detection Pipeline · Cloudpy España

Ejecutar local:
    streamlit run dashboard/fraud_dashboard.py

Con datos AWS:
    GOLD_PATH=s3://fraud-pipeline/gold/aggregated/ streamlit run dashboard/fraud_dashboard.py
"""

import os
import logging
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuración de página
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="Fraud Detection Dashboard",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="expanded",
)

GOLD_PATH = os.environ.get("GOLD_PATH", "data/gold/")

# ---------------------------------------------------------------------------
# Paleta de colores consistente
# ---------------------------------------------------------------------------
COLOR_HIGH   = "#E63946"
COLOR_MEDIUM = "#F4A261"
COLOR_LOW    = "#2A9D8F"
COLOR_MAIN   = "#264653"
COLOR_ACCENT = "#457B9D"

# ---------------------------------------------------------------------------
# Carga de datos — S3 (awswrangler) o local (parquet/csv)
# ---------------------------------------------------------------------------
@st.cache_data(ttl=300)
def load_table(table_name: str) -> pd.DataFrame:
    """Carga una tabla Gold desde S3 o desde disco local."""

    if GOLD_PATH.startswith("s3://"):
        try:
            import awswrangler as wr
            path = f"{GOLD_PATH.rstrip('/')}/{table_name}/"
            return wr.s3.read_parquet(path)
        except Exception as e:
            st.warning(f"No se pudo leer desde S3: {e}. Usando datos de muestra.")

    # Fallback: datos de muestra generados sintéticamente
    return _sample_data(table_name)


def _sample_data(table_name: str) -> pd.DataFrame:
    """Genera datos sintéticos para demo sin AWS."""
    import numpy as np
    rng = np.random.default_rng(42)

    if table_name == "kpis_diarios":
        dates = pd.date_range("2024-01-01", periods=90, freq="D")
        total = rng.integers(4000, 8000, size=90)
        alto  = (total * rng.uniform(0.02, 0.06, size=90)).astype(int)
        medio = (total * rng.uniform(0.05, 0.12, size=90)).astype(int)
        return pd.DataFrame({
            "tx_date":               dates,
            "total_transacciones":   total,
            "fraude_alto":           alto,
            "fraude_medio":          medio,
            "fraude_bajo":           total - alto - medio,
            "volumen_total_eur":     total * rng.uniform(80, 200, size=90),
            "importe_medio_eur":     rng.uniform(60, 220, size=90),
            "score_medio":           rng.uniform(10, 40, size=90),
            "tasa_fraude_alto_pct":  (alto / total * 100).round(2),
        })

    if table_name == "fraude_por_producto":
        products = ["W", "C", "R", "H", "S"]
        total    = rng.integers(5000, 50000, size=5)
        alto     = (total * rng.uniform(0.01, 0.08, size=5)).astype(int)
        return pd.DataFrame({
            "ProductCD":             products,
            "total":                 total,
            "alto_riesgo":           alto,
            "score_medio":           rng.uniform(10, 50, size=5),
            "importe_medio_eur":     rng.uniform(50, 300, size=5),
            "volumen_total_eur":     total * rng.uniform(80, 200, size=5),
            "tasa_riesgo_alto_pct":  (alto / total * 100).round(2),
        })

    if table_name == "fraude_por_hora":
        hours = list(range(24))
        total = rng.integers(500, 3000, size=24)
        alto  = (total * rng.uniform(0.01, 0.09, size=24)).astype(int)
        franjas = [
            "Madrugada" if h < 6 else
            "Mañana"    if h < 12 else
            "Tarde"     if h < 18 else
            "Noche"
            for h in hours
        ]
        return pd.DataFrame({
            "tx_hour":               hours,
            "total":                 total,
            "alto_riesgo":           alto,
            "score_medio":           rng.uniform(8, 45, size=24),
            "tasa_riesgo_alto_pct":  (alto / total * 100).round(2),
            "franja":                franjas,
        })

    if table_name == "distribucion_scores":
        buckets = ["0-10","10-20","20-30","30-40","40-50",
                   "50-60","60-70","70-80","80-90","90-100"]
        counts  = rng.integers(1000, 20000, size=10)
        counts  = sorted(counts, reverse=True)
        return pd.DataFrame({
            "score_bucket":      buckets,
            "num_transacciones": counts,
            "importe_medio_eur": rng.uniform(50, 400, size=10),
            "fraude_real":       (rng.uniform(0, 0.5, size=10) * counts).astype(int),
        })

    if table_name == "efectividad_reglas":
        flags = ["high_velocity","unusual_amount","cross_country",
                 "night_tx","risky_email","spike_amount"]
        descs = ["Velocidad alta","Importe anómalo","Cambio de país",
                 "Transacción nocturna","Email de riesgo","Spike de importe"]
        act   = rng.integers(500, 15000, size=6)
        return pd.DataFrame({
            "flag":           flags,
            "descripcion":    descs,
            "activaciones":   act,
            "pct_activacion": (act / 100000 * 100).round(2),
            "fraudes_reales": (act * rng.uniform(0.05, 0.4, size=6)).astype(int),
        })

    return pd.DataFrame()


# ---------------------------------------------------------------------------
# Sidebar — filtros
# ---------------------------------------------------------------------------
def render_sidebar(kpis: pd.DataFrame):
    st.sidebar.markdown("## Filtros")

    fechas = pd.to_datetime(kpis["tx_date"])
    fecha_min = fechas.min().date()
    fecha_max = fechas.max().date()

    rango = st.sidebar.date_input(
        "Rango de fechas",
        value=(fecha_min, fecha_max),
        min_value=fecha_min,
        max_value=fecha_max,
    )

    umbral_score = st.sidebar.slider(
        "Umbral score HIGH", min_value=40, max_value=90, value=60, step=5
    )

    st.sidebar.markdown("---")
    st.sidebar.markdown(
        "**Fraud Detection Pipeline**  \n"
        "PySpark · AWS · Streamlit  \n"
        "[GitHub](https://github.com) · Cloudpy España"
    )

    return rango, umbral_score


# ---------------------------------------------------------------------------
# KPI Cards — fila superior
# ---------------------------------------------------------------------------
def render_kpi_cards(kpis: pd.DataFrame):
    total_tx   = kpis["total_transacciones"].sum()
    total_alto = kpis["fraude_alto"].sum()
    volumen    = kpis["volumen_total_eur"].sum()
    tasa_media = kpis["tasa_fraude_alto_pct"].mean()
    score_med  = kpis["score_medio"].mean()

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Transacciones",      f"{total_tx:,.0f}")
    c2.metric("Alertas HIGH",       f"{total_alto:,.0f}",
              delta=f"{tasa_media:.2f}% tasa", delta_color="inverse")
    c3.metric("Volumen total",      f"€{volumen:,.0f}")
    c4.metric("Tasa fraude media",  f"{tasa_media:.2f}%")
    c5.metric("Score medio",        f"{score_med:.1f} / 100")


# ---------------------------------------------------------------------------
# Gráfico: evolución diaria
# ---------------------------------------------------------------------------
def chart_evolucion_diaria(kpis: pd.DataFrame):
    fig = make_subplots(
        rows=2, cols=1, shared_xaxes=True,
        row_heights=[0.65, 0.35],
        subplot_titles=("Transacciones por nivel de riesgo", "Tasa de fraude alto (%)"),
        vertical_spacing=0.08,
    )

    for nivel, color in [("fraude_alto", COLOR_HIGH),
                          ("fraude_medio", COLOR_MEDIUM),
                          ("fraude_bajo", COLOR_LOW)]:
        label = nivel.replace("fraude_", "").capitalize()
        fig.add_trace(
            go.Bar(x=kpis["tx_date"], y=kpis[nivel],
                   name=label, marker_color=color, opacity=0.85),
            row=1, col=1,
        )

    fig.add_trace(
        go.Scatter(x=kpis["tx_date"], y=kpis["tasa_fraude_alto_pct"],
                   mode="lines+markers", name="Tasa %",
                   line=dict(color=COLOR_HIGH, width=2),
                   marker=dict(size=4)),
        row=2, col=1,
    )

    fig.update_layout(
        barmode="stack", height=420,
        legend=dict(orientation="h", y=1.05),
        margin=dict(l=0, r=0, t=40, b=0),
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
    )
    fig.update_yaxes(gridcolor="rgba(128,128,128,0.15)")
    return fig


# ---------------------------------------------------------------------------
# Gráfico: fraude por producto
# ---------------------------------------------------------------------------
def chart_fraude_producto(df: pd.DataFrame):
    df = df.sort_values("tasa_riesgo_alto_pct", ascending=True)
    fig = px.bar(
        df, x="tasa_riesgo_alto_pct", y="ProductCD",
        orientation="h",
        color="tasa_riesgo_alto_pct",
        color_continuous_scale=["#2A9D8F", "#F4A261", "#E63946"],
        labels={"tasa_riesgo_alto_pct": "Tasa riesgo alto (%)", "ProductCD": "Producto"},
        text="tasa_riesgo_alto_pct",
    )
    fig.update_traces(texttemplate="%{text:.1f}%", textposition="outside")
    fig.update_layout(
        height=280, coloraxis_showscale=False,
        margin=dict(l=0, r=30, t=10, b=0),
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
    )
    return fig


# ---------------------------------------------------------------------------
# Gráfico: heatmap por hora
# ---------------------------------------------------------------------------
def chart_horas(df: pd.DataFrame):
    fig = px.bar(
        df, x="tx_hour", y="tasa_riesgo_alto_pct",
        color="franja",
        color_discrete_map={
            "Madrugada": "#4A4E69",
            "Mañana":    "#F4A261",
            "Tarde":     "#2A9D8F",
            "Noche":     "#264653",
        },
        labels={"tx_hour": "Hora del día", "tasa_riesgo_alto_pct": "Tasa riesgo alto (%)"},
    )
    fig.update_layout(
        height=280,
        margin=dict(l=0, r=0, t=10, b=0),
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        legend_title="Franja",
    )
    return fig


# ---------------------------------------------------------------------------
# Gráfico: distribución de scores
# ---------------------------------------------------------------------------
def chart_distribucion_scores(df: pd.DataFrame):
    fig = px.bar(
        df, x="score_bucket", y="num_transacciones",
        color="score_bucket",
        color_discrete_sequence=px.colors.sequential.RdBu_r,
        labels={"score_bucket": "Rango de score", "num_transacciones": "Transacciones"},
    )
    fig.update_layout(
        height=280, showlegend=False,
        margin=dict(l=0, r=0, t=10, b=0),
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
    )
    return fig


# ---------------------------------------------------------------------------
# Gráfico: efectividad de reglas
# ---------------------------------------------------------------------------
def chart_efectividad_reglas(df: pd.DataFrame):
    df = df.sort_values("activaciones", ascending=True)
    fig = go.Figure()
    fig.add_trace(go.Bar(
        y=df["descripcion"], x=df["activaciones"],
        orientation="h", name="Activaciones",
        marker_color=COLOR_ACCENT, opacity=0.8,
    ))
    if "fraudes_reales" in df.columns:
        fig.add_trace(go.Bar(
            y=df["descripcion"], x=df["fraudes_reales"],
            orientation="h", name="Fraudes reales",
            marker_color=COLOR_HIGH, opacity=0.9,
        ))
    fig.update_layout(
        barmode="overlay", height=300,
        margin=dict(l=0, r=0, t=10, b=0),
        legend=dict(orientation="h", y=1.1),
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
    )
    return fig


# ---------------------------------------------------------------------------
# MAIN — layout del dashboard
# ---------------------------------------------------------------------------
def main():
    # Carga de datos
    with st.spinner("Cargando datos Gold..."):
        kpis      = load_table("kpis_diarios")
        productos = load_table("fraude_por_producto")
        horas     = load_table("fraude_por_hora")
        scores    = load_table("distribucion_scores")
        reglas    = load_table("efectividad_reglas")

    # Sidebar y filtros
    rango, umbral_score = render_sidebar(kpis)

    if isinstance(rango, tuple) and len(rango) == 2:
        kpis = kpis[
            (pd.to_datetime(kpis["tx_date"]).dt.date >= rango[0]) &
            (pd.to_datetime(kpis["tx_date"]).dt.date <= rango[1])
        ]

    # Título
    st.markdown("# 🛡️ Fraud Detection Dashboard")
    st.markdown("Pipeline PySpark · AWS S3 · EMR Serverless · Athena")
    st.divider()

    # KPI cards
    render_kpi_cards(kpis)
    st.divider()

    # Fila 1: Evolución diaria (ancho completo)
    st.subheader("Evolución diaria")
    st.plotly_chart(chart_evolucion_diaria(kpis), use_container_width=True)

    # Fila 2: Producto + Horas
    col1, col2 = st.columns(2)
    with col1:
        st.subheader("Riesgo por tipo de producto")
        st.plotly_chart(chart_fraude_producto(productos), use_container_width=True)
    with col2:
        st.subheader("Riesgo por hora del día")
        st.plotly_chart(chart_horas(horas), use_container_width=True)

    # Fila 3: Scores + Reglas
    col3, col4 = st.columns(2)
    with col3:
        st.subheader("Distribución de fraud scores")
        st.plotly_chart(chart_distribucion_scores(scores), use_container_width=True)
    with col4:
        st.subheader("Efectividad de reglas")
        st.plotly_chart(chart_efectividad_reglas(reglas), use_container_width=True)

    # Tabla de datos raw — colapsable
    with st.expander("Ver datos diarios completos"):
        st.dataframe(
            kpis.sort_values("tx_date", ascending=False).reset_index(drop=True),
            use_container_width=True,
        )

    st.caption("Fraud Detection Pipeline · Cloudpy España · Datos actualizados cada 5 min")


if __name__ == "__main__":
    main()
