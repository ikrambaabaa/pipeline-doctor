from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator

import pipeline_steps as steps
from doctor_callback import notify_doctor

default_args = {
    "owner": "ikram",
    "retries": 0,  # pas de retry: on veut voir l'echec tout de suite
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": notify_doctor,  # previent le Doctor en cas d'echec
}


def _extract():
    bad = Variable.get("INJECT_BAD_DATA", default_var="false").lower() == "true"
    n = steps.extract(inject_bad_data=bad)
    print(f"extract: {n} lignes (inject_bad_data={bad})")


def _transform():
    print(f"transform: {steps.transform()} lignes")


def _load():
    print(f"load: {steps.load()} lignes chargees")


def _quality():
    report = steps.quality_checks()
    print("quality report:", report)
    for w in report["warnings"]:
        print("WARNING:", w)


with DAG(
    dag_id="health_pipeline",
    description="Pipeline medicaments: extract -> transform -> load -> quality",
    start_date=datetime(2025, 1, 1),
    schedule=None,  # lancement manuel
    catchup=False,
    default_args=default_args,
    tags=["health", "demo"],
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=_extract)
    transform = PythonOperator(task_id="transform", python_callable=_transform)
    load = PythonOperator(task_id="load_to_postgres", python_callable=_load)
    quality = PythonOperator(task_id="quality_checks", python_callable=_quality)

    extract >> transform >> load >> quality
