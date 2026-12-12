"""Etapes du pipeline sante. Aucune dependance Airflow ici => facile a tester."""
import os
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

DATA_DIR = Path(os.getenv("DATA_DIR", "/opt/airflow/data"))
RAW_FILE = DATA_DIR / "medicaments_sample.csv"
TMP_DIR = DATA_DIR / "tmp"

OUTLIER_PRICE = 1000  # prix > 1000 EUR = suspect


def get_conn():
    return psycopg2.connect(
        host=os.getenv("HEALTH_DB_HOST", "postgres"),
        port=os.getenv("HEALTH_DB_PORT", "5432"),
        dbname=os.getenv("HEALTH_DB_NAME", "health"),
        user=os.getenv("HEALTH_DB_USER", "airflow"),
        password=os.getenv("HEALTH_DB_PASSWORD", "airflow"),
    )


def extract(inject_bad_data: bool = False) -> int:
    """Lit le fichier brut. Si inject_bad_data, duplique 5 lignes (simule une source cassee)."""
    TMP_DIR.mkdir(parents=True, exist_ok=True)
    df = pd.read_csv(RAW_FILE, dtype=str)
    if inject_bad_data:
        df = pd.concat([df, df.sample(5, random_state=1)], ignore_index=True)
    df.to_csv(TMP_DIR / "extracted.csv", index=False)
    return len(df)


def transform() -> int:
    """Nettoyage: espaces, types, dates invalides => NULL. (Ne dedoublonne PAS volontairement.)"""
    df = pd.read_csv(TMP_DIR / "extracted.csv", dtype=str)
    for col in ["cis", "denomination", "forme", "voie"]:
        df[col] = df[col].str.strip()
    df = df.dropna(subset=["cis"])
    df["date_amm"] = pd.to_datetime(df["date_amm"], format="%Y-%m-%d", errors="coerce").dt.strftime("%Y-%m-%d")
    df["prix_eur"] = pd.to_numeric(df["prix_eur"], errors="coerce")
    df.to_csv(TMP_DIR / "transformed.csv", index=False)
    return len(df)


def load() -> int:
    """Charge dans PostgreSQL. cis est PRIMARY KEY => echoue si doublons."""
    df = pd.read_csv(TMP_DIR / "transformed.csv", dtype=str)
    df = df.astype(object).where(df.notna(), None)
    rows = list(df[["cis", "denomination", "forme", "voie", "date_amm", "prix_eur"]].itertuples(index=False, name=None))

    conn = get_conn()
    try:
        with conn, conn.cursor() as cur:  # transaction: rollback automatique si erreur
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS medicaments (
                    cis          TEXT PRIMARY KEY,
                    denomination TEXT,
                    forme        TEXT,
                    voie         TEXT,
                    date_amm     DATE,
                    prix_eur     NUMERIC(10, 2)
                )
                """
            )
            cur.execute("TRUNCATE medicaments")
            execute_values(
                cur,
                "INSERT INTO medicaments (cis, denomination, forme, voie, date_amm, prix_eur) VALUES %s",
                rows,
            )
    finally:
        conn.close()
    return len(rows)


def quality_checks() -> dict:
    """Controles qualite apres chargement. Retourne un rapport (utilise par le Doctor plus tard)."""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM medicaments")
            total = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM medicaments WHERE prix_eur IS NULL")
            null_prices = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM medicaments WHERE date_amm IS NULL")
            null_dates = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM medicaments WHERE prix_eur > %s", (OUTLIER_PRICE,))
            outliers = cur.fetchone()[0]
    finally:
        conn.close()

    report = {
        "total_rows": total,
        "null_prices": null_prices,
        "null_dates": null_dates,
        "price_outliers": outliers,
        "warnings": [],
    }
    if outliers:
        report["warnings"].append(f"{outliers} prix > {OUTLIER_PRICE} EUR (valeurs suspectes)")
    if total and null_prices / total > 0.05:
        report["warnings"].append("Plus de 5% de prix manquants")
    return report
