"""每週日晚上把全部持股一次檢查完：未來兩週行事曆、反面證據、營收、財報、同業估值與法人。

內容與判讀界線見 ``portfolio_weekly_review``。同一個 ISO 週只會發一次，重試不會重複發送。
"""
from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.timetables.trigger import CronTriggerTimetable

from lib.notify import airflow_failure_callbacks
from portfolio_weekly_review import send_weekly_review

with DAG(
    dag_id="portfolio_weekly_review_notify",
    description="每週日 20:00 推播一則持股週檢（行事曆、反面證據、同業估值），不含買賣建議。",
    schedule=CronTriggerTimetable("0 20 * * 0", timezone="Asia/Taipei"),
    # 首次執行是 2026-12-27。之後才啟用的話，Airflow 會立刻補跑最近一個週日的檢查（catchup=False 也一樣）。
    start_date=pendulum.datetime(2026, 12, 23, tz="Asia/Taipei"),
    catchup=False,
    # 新增固定推播，先暫停，由使用者決定啟用。
    is_paused_upon_creation=True,
    max_active_runs=1,
    default_args={
        "owner": "jaesm14774",
        **airflow_failure_callbacks(),
        "retries": 2,
        # 中途被中斷的發送紀錄一小時後才會釋放；兩次重試要跨過這個時間才補得回來。
        "retry_delay": pendulum.duration(minutes=35),
        "execution_timeout": pendulum.duration(minutes=10),
    },
    tags=["stock", "portfolio", "notification"],
) as dag:
    PythonOperator(
        task_id="send_weekly_review",
        python_callable=send_weekly_review,
        op_kwargs={"scheduled_on": "{{ logical_date.in_timezone('Asia/Taipei').date() }}"},
    )
