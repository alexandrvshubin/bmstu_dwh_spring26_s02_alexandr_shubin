import subprocess
import sys
from datetime import date
from pathlib import Path

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context


def clickhouse(query, params=None):
    response = requests.post(
        "http://ch:8123/",
        auth=("student", "cinema"),
        params={"wait_end_of_query": "1", **(params or {})},
        data=query.encode(),
        timeout=180,
    )
    if not response.ok:
        raise RuntimeError(response.text)
    return response.text.strip()


@dag(
    dag_id="cinema",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
)
def cinema():
    @task
    def period():
        context = get_current_context()
        conf = context["dag_run"].conf or {}
        run = context["run_id"].replace(":", "-").replace("+", "_")

        if "day" in conf:
            day = date.fromisoformat(conf["day"])
        else:
            boundary = clickhouse("""
                SELECT coalesce(maxOrNull(period_end), toDate('2026-01-01'))
                FROM marts WHERE kind = 'closed'
            """)
            day = min(date.fromisoformat(boundary), context["data_interval_start"].date())

        return {
            "day": day.isoformat(),
            "snapshot": conf.get("snapshot", run),
            "run": run,
        }

    @task
    def run_stage(stage, settings):
        subprocess.run(
            [
                sys.executable, "/work/batch.py",
                settings["day"], settings["snapshot"], settings["run"], stage,
            ],
            check=True,
            cwd="/work",
        )

    @task
    def publish(settings):
        day = settings["day"]
        run = settings["run"]
        params = {
            "param_day": day,
            "param_run": run,
            "param_base": f"http://s3:9000/cinema/runs/{day}/{run}",
        }
        sql = Path("/work/publish.sql").read_text()
        for statement in sql.split(";"):
            if statement.strip():
                clickhouse(statement, params)

    settings = period()
    previous = settings
    for stage in ["freeze", "prepare", "scd2", "join", "marts", "validate"]:
        current = run_stage.override(task_id=stage)(stage, settings)
        previous >> current
        previous = current
    previous >> publish(settings)


cinema()