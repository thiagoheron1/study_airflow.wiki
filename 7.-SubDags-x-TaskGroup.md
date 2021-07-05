# 7. SubDags, TasksGroup

### 1. SubDags (DON'T USE SUBDAGS)

---

- Allow you to create a DAG inside another DAG in order to group your task together.
- Precisa term o mesmo `start_date`  e `schedule_interval`
- **Não use SubDags!!!!!!**
    - SubDags can end up with deadlocks.
    - Complexity (new folder, new function, shared same arguments, etc)
    - **SubDags** use **Sequencial Executor** by Default, even on airflow.cfg is LocalExecutor.

![7%20SubDags,%20TasksGroup%2042fb031b57a74763b19abc681fb25302/Screenshot_from_2021-07-05_19-00-00.png](7%20SubDags,%20TasksGroup%2042fb031b57a74763b19abc681fb25302/Screenshot_from_2021-07-05_19-00-00.png)

![7%20SubDags,%20TasksGroup%2042fb031b57a74763b19abc681fb25302/Screenshot_from_2021-07-05_19-00-24.png](7%20SubDags,%20TasksGroup%2042fb031b57a74763b19abc681fb25302/Screenshot_from_2021-07-05_19-00-24.png)

```python
from datetime import datetime
from airflow.models import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.subdag import SubDagOperator

from subdags.subdag_parallel_dag import subdag_parallel_dag

default_args = {
   'start_date': datetime(2020, 1, 1),
}

with DAG(
   "parallel_dag_with_subdag.py",
   schedule_interval="@daily",
   default_args=default_args,
   catchup=False
) as dag:

    task_1 = BashOperator(
        task_id="task_1",
        bash_command='sleep 3'
    )

    processing = SubDagOperator(
        task_id="processign_tasks",
        subdag=subdag_parallel_dag(
            "parallel_dag_with_subdag.py",
            "processign_tasks",
            default_args
        )
    )

    task_4 = BashOperator(
        task_id="task_4",
        bash_command='sleep 3'
    )
    
    task_1 >> processing >> task_4
```

```python
from airflow import DAG
from airflow.operators.bash import BashOperator

def subdag_parallel_dag(parent_dag_id, child_dag_id, default_args):
    with DAG(dag_id=f"{parent_dag_id}.{child_dag_id}", default_args=default_args) as dag:

        task_2 = BashOperator(
            task_id="task_2",
            bash_command='sleep 3'
        )

        task_3 = BashOperator(
            task_id="task_3",
            bash_command='sleep 3'
        )

        return dag
```

### 2. TasksGroups

---

- Use always TaskGroups instead of SubDags!

```python
from datetime import datetime
from airflow.models import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup

default_args = {
   'start_date': datetime(2020, 1, 1),
}

with DAG(
   "parallel_dag_with_tasks_group",
   schedule_interval="@daily",
   default_args=default_args,
   catchup=False
) as dag:

    task_1 = BashOperator(
        task_id="task_1",
        bash_command='sleep 3'
    )

    with TaskGroup('processing_tasks_1') as processing_tasks_1:

        task_2 = BashOperator(
            task_id="task_2",
            bash_command='sleep 3'
        )

        with TaskGroup('spark_tasks') as spark_tasks:
            # Task ID `task_3` is prefix of spark_tasks
            task_3 = BashOperator(
                task_id="task_3",
                bash_command='sleep 3'
            )

        with TaskGroup('flink_tasks') as flink_tasks:
            # Task ID `task_3` is prefix of flink_tasks
            task_3 = BashOperator(
                task_id="task_3",
                bash_command='sleep 3'
            )

    task_4 = BashOperator(
        task_id="task_4",
        bash_command='sleep 3'
    )
    
    task_1 >> processing_tasks_1 >> task_4
```