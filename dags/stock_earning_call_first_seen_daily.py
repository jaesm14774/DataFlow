"""每日記錄法說會預告的「首次得知日」（point-in-time 快照，不推播）。

`法說會` 表每週才重抓一次且 `create_time` 會被改寫，無法回答某場法說會最早何時公告；
會前效應的前瞻追蹤需要這個時點，而且錯過的日子事後補不回來。詳見
``stock.earning_call_first_seen``。
"""
from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.timetables.trigger import CronTriggerTimetable

from lib.notify import airflow_failure_callbacks
from stock.earning_call_first_seen import earning_call_first_seen_snapshot

with DAG(
    dag_id="stock_earning_call_first_seen_daily",
    description="每日快照 MOPS 本月與下月法說會預告，記錄每場的首次得知日（不推播）。",
    schedule=CronTriggerTimetable("0 18 * * *", timezone="Asia/Taipei"),
    start_date=pendulum.datetime(2026, 12, 17, tz="Asia/Taipei"),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "jaesm14774",
        **airflow_failure_callbacks(),
        "retries": 2,
        "retry_delay": pendulum.duration(minutes=20),
        "execution_timeout": pendulum.duration(minutes=20),
    },
    tags=["stock", "earning-call", "point-in-time"],
) as dag:
    PythonOperator(task_id="earning_call_first_seen_snapshot", python_callable=earning_call_first_seen_snapshot)
