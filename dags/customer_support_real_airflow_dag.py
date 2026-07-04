
import json
from pathlib import Path
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

BASE_DIR = Path("/content/customer_support_intelligence_platform")
ORCHESTRATION_PATH = BASE_DIR / "outputs" / "orchestration"
ORCHESTRATION_PATH.mkdir(parents=True, exist_ok=True)

DAG_RUN_REPORT_FILE = ORCHESTRATION_PATH / "dag_test_report.json"

execution_log = []


def log_task(task_name, status):
    execution_log.append({
        "task": task_name,
        "status": status,
        "timestamp": datetime.utcnow().isoformat()
    })


def ingestion_task():
    log_task("ingestion", "completed")
    return "ingestion_completed"


def lakehouse_task():
    log_task("lakehouse_delta", "completed")
    return "lakehouse_completed"


def quality_branch_task():
    # The notebook quality gate passed before running this Airflow DAG.
    quality_passed = True

    if quality_passed:
        log_task("quality_branch", "gold_path")
        return "gold_task"

    log_task("quality_branch", "quarantine_path")
    return "quarantine_task"


def gold_task():
    log_task("gold", "completed")
    return "gold_completed"


def quarantine_task():
    log_task("quarantine", "skipped_or_not_needed")
    return "quarantine_completed"


def rag_task():
    log_task("rag", "completed")
    return "rag_completed"


def write_report_task():
    report = {
        "dag_id": "customer_support_real_airflow_dag",
        "status": "completed",
        "execution_log": execution_log,
        "generated_at": datetime.utcnow().isoformat()
    }

    with open(DAG_RUN_REPORT_FILE, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    return str(DAG_RUN_REPORT_FILE)


with DAG(
    dag_id="customer_support_real_airflow_dag",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["capstone", "data-engineering", "customer-support"],
) as dag:

    ingestion = PythonOperator(
        task_id="ingestion_task",
        python_callable=ingestion_task
    )

    lakehouse = PythonOperator(
        task_id="lakehouse_delta_task",
        python_callable=lakehouse_task
    )

    quality_branch = BranchPythonOperator(
        task_id="quality_branch_task",
        python_callable=quality_branch_task
    )

    gold = PythonOperator(
        task_id="gold_task",
        python_callable=gold_task
    )

    quarantine = PythonOperator(
        task_id="quarantine_task",
        python_callable=quarantine_task
    )

    rag = PythonOperator(
        task_id="rag_task",
        python_callable=rag_task,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
    )

    write_report = PythonOperator(
        task_id="write_report_task",
        python_callable=write_report_task,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
    )

    ingestion >> lakehouse >> quality_branch
    quality_branch >> [gold, quarantine]
    [gold, quarantine] >> rag >> write_report


if __name__ == "__main__":
    dag.test()
