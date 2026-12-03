"""Tableau de bord métier MaintiPredict."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import streamlit as st


DATA_ROOT = Path(os.environ.get("DATA_ROOT", "/data"))
REPORT_PATH = DATA_ROOT / "reports" / "latest_run.json"

st.set_page_config(
    page_title="MaintiPredict | Pilotage maintenance",
    page_icon="⚙️",
    layout="wide",
    initial_sidebar_state="expanded",
)


@st.fragment(run_every="10s")
def render_dashboard() -> None:
    st.title("MaintiPredict")
    st.caption("Pilotage de la maintenance prédictive · Données synthétiques")
    if not REPORT_PATH.exists():
        st.info(
            "Aucun lot analytique n'est encore disponible. Démarrez l'ingestion, "
            "puis lancez maintenance_pipeline dans Airflow."
        )
        st.link_button("Ouvrir Airflow", "http://localhost:8080")
        return

    report = json.loads(REPORT_PATH.read_text(encoding="utf-8"))
    model = report["model"]
    quality = report["quality"]
    with st.container(horizontal=True):
        st.metric(
            "Événements validés",
            f'{report["event_count"]:,}'.replace(",", " "),
            border=True,
        )
        st.metric("Machines suivies", str(report["machine_count"]), border=True)
        st.metric(
            "Taux de défaillance observé",
            f'{report["failure_rate"]:.1%}',
            border=True,
        )

    st.subheader("État opérationnel")
    with st.container(horizontal=True):
        st.metric("Température moyenne", f'{report["avg_temperature_c"]:.1f} °C', border=True)
        st.metric("Vibration moyenne", f'{report["avg_vibration_mm_s"]:.2f} mm/s', border=True)
        st.metric("Pression moyenne", f'{report["avg_pressure_bar"]:.2f} bar', border=True)

    st.subheader("Qualité des données")
    quality_rate = quality["rows_valid"] / max(1, quality["rows_received"])
    st.progress(quality_rate, text=f"Taux de conformité : {quality_rate:.1%}")
    st.caption(
        f'{quality["rows_valid"]:,} lignes conformes · '
        f'{quality["rows_rejected"]:,} lignes rejetées · '
        f'{quality["expectations_passed"]}/{quality["expectations_evaluated"]} '
        "attentes Great Expectations validées"
    )

    st.subheader("Évaluation du modèle Spark MLlib")
    with st.container(horizontal=True):
        st.metric("ROC-AUC", f'{model["roc_auc"]:.3f}', border=True)
        st.metric("Précision", f'{model["precision"]:.3f}', border=True)
        st.metric("Rappel", f'{model["recall"]:.3f}', border=True)
        st.metric("F1-score", f'{model["f1"]:.3f}', border=True)

    matrix = model.get("confusion_matrix", {})
    if matrix:
        matrix_frame = pd.DataFrame(
            [
                {
                    "Classe réelle": int(key.split("_")[1]),
                    "Classe prédite": int(key.split("_")[3]),
                    "Événements": value,
                }
                for key, value in matrix.items()
            ]
        )
        st.dataframe(
            matrix_frame,
            hide_index=True,
            width="stretch",
            alt="Matrice de confusion du modèle Spark MLlib",
        )

    st.caption(
        f'Dernière mise à jour : {report["generated_at"]} · '
        f'MLflow run : {model["run_id"]}'
    )
    with st.container(horizontal=True):
        st.link_button("Expérience MLflow", "http://localhost:5000")
        st.link_button("Monitoring Grafana", "http://localhost:3000")


render_dashboard()
