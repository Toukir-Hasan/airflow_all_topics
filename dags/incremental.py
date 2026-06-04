from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.interval import CronDataIntervalTimetable


@dag(
    schedule=CronDataIntervalTimetable("@daily",timezone="America/New_York"),
    start_date=datetime(year=2026, month=6, day=1, tz="America/New_York"),
    end_date=datetime(year=2026, month=6, day=6, tz="America/New_York"),
    catchup=True
)
def incremental_load_dag():

    @task.python
    def incremental_data_fetch(**kwargs):
        date_interval_start = kwargs['data_interval_start']
        date_interval_end = kwargs['data_interval_end']
        print(f"Fetching data from {date_interval_start} to {date_interval_end}")

    
    
    fetch_task = incremental_data_fetch()

    fetch_task

# Instantiating the DAG
incremental_load_dag()