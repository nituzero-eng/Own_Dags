from airflow import DAG
from airflow.operaters.python import PythonOperator, BranchPythonOperator
from airflow.operaters.bash import BashOperator
from random import randint
from datetime import datetime

def _training_model():
    return randint(1,10)        # returning random int as Accuracy

def _choose_best_model(ti):       # this should return the next task that is to be executed                         # task instance (ti) object
    accuracies = ti.xcom_pull(
      'training_model_A',
      'training_model_B',
      'training_model_C',
      )
    
    best_accuracy = max(accuracies)
    
    if (best_accuracy>8):
        return 'accurate'       # this is the task id that is the task that to be executed
    return 'inaccurate'

with DAG("my_dag", start_date = datetime(2025,8,8), schedule_inetrval = "@daily", catchup=False) as dag:            # this catchup means if today is 15 as date and your dag file says that it will start at 1 of this month but the date is gone so for catching it uo it will create one dag run every day from 1 to 15 which is you dont want it 
    
    trainer_model_A = PythonOperator(
        task_id = "training_model_A",
        python_callable = _training_model()
    )

    trainer_model_B = PythonOperator(
        task_id = "training_model_B",
        python_callable = _training_model()
    )

    trainer_model_B = PythonOperator(
        task_id = "training_model_B",
        python_callable = _training_model()
    )

    choose_best_model = BranchPythonOperator(                           # (branchPythonOperator)for only those models who are having good accuracy 
        task_id = "choose_best_model",
        python_callable = _choose_best_model()                          # the next task that is to be executed that id is given to this pythoncallable
    )

    accurate = BashOperator(
        task_id = "accurate",
        bash_command = "echo 'Accurate' "
    )

    inaccurate = BashOperator(
        task_id = "inaccurate",
        bash_command = "echo 'inAccurate' "
    )