from airflow.sdk import dag, task


@dag()
def version_dag():
    @task
    def first_task():
        print("This is the first task")
    @task
    def second_task():
        print("This is the second task")
    @task
    def third_task():
        print("This is the third task")
    
    @task
    def fourth_task():
        print("This is the fourth task")
    
    @task
    def fifth_task():
        print("This is the fifth task")


    first = first_task()
    second = second_task()
    third = third_task()
    fourth = fourth_task()
    fifth = fifth_task()

    first >> second >> third >> fourth >> fifth


#initiating the DAG

version_dag()
