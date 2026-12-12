"""Callback Airflow: previent le Doctor quand une tache echoue. Ne doit JAMAIS casser le pipeline."""
import os

import requests

DOCTOR_URL = os.getenv("DOCTOR_URL", "http://doctor:8000")


def notify_doctor(context):
    ti = context["task_instance"]
    payload = {
        "dag_id": ti.dag_id,
        "task_id": ti.task_id,
        "run_id": context["run_id"],
        "try_number": ti.try_number,
        "error": str(context.get("exception"))[:2000],
    }
    try:
        requests.post(f"{DOCTOR_URL}/incidents", json=payload, timeout=5)
        print(f"[doctor] incident envoye pour {ti.dag_id}.{ti.task_id}")
    except Exception as e:
        print(f"[doctor] impossible de contacter le Doctor: {e}")
