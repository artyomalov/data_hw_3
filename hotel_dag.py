from logging import getLogger
from datetime import datetime, timezone

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from hotel_pipeline import OUTPUT, run, validate

logger = getLogger(__name__)


def execute_report(number, ts_nodash, **context):
    return run(number, OUTPUT / ts_nodash)


def check_reports(ti, **context):
    validate({i: ti.xcom_pull(task_ids=f"query_{i}") for i in range(1, 7)})


def finish(dag_run, **context):
    problems = [
        f"{task.task_id} ({task.state})"
        for task in dag_run.get_task_instances()
        if task.task_id != "finish" and task.state != "success"
    ]

    if problems:
        raise AirflowException("DAG завершился неуспешно: " + ", ".join(problems))

    logger.info("DAG успешно выполнен")


with DAG(
    dag_id="hotel_daily",
    start_date=datetime(2022, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
) as dag:
    prepare = PythonOperator(
        task_id="prepare", python_callable=execute_report, op_kwargs={"number": 0}
    )

    queries = [
        PythonOperator(
            task_id=f"query_{i}",
            python_callable=execute_report,
            op_kwargs={"number": i},
            show_return_value_in_logs=False,
        )
        for i in range(1, 7)
    ]

    check = PythonOperator(
        task_id="check_reports",
        python_callable=check_reports,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    status = PythonOperator(
        task_id="finish", python_callable=finish, trigger_rule=TriggerRule.ALL_DONE
    )

    prepare >> queries >> check >> status


if __name__ == "__main__":
    if dag.test().state != "success":
        raise SystemExit(1)
