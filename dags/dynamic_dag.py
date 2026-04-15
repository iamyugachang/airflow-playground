from datetime import datetime
import yaml
import glob
import os
from airflow.decorators import dag, task
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.trigger_rule import TriggerRule
        

CONFIG_DIR = "/opt/airflow/dags/configs"

def build_dag(workspace_config):
    workspace = workspace_config.get("workspace", "default_workspace")
    apps = workspace_config.get("apps", [])
    tolerate_failures = workspace_config.get("tolerate_failures", False)

    dag_id = f"dynamic_dag_{workspace}"

    @dag(
        dag_id=dag_id,
        schedule_interval=None,
        start_date=datetime(2023, 1, 1),
        catchup=False,
        tags=['dynamic', workspace]
    )
    def generated_dag():

        @task
        def print_a():
            print(f"Executing print_a for workspace: {workspace}")

        @task(map_index_template="{{ custom_map_index }}")
        def print_b(app_config):
            from airflow.operators.python import get_current_context
            appname = app_config.get("appname")
            table = app_config.get("table")
            get_current_context()["custom_map_index"] = f"{appname}_{table}"
            print(f"Executing print_b -> App: {appname}, Table: {table}")
            return f"Processed {appname}"

        a_task = print_a()
        
        # dynamic task mapping using the static list available at DAG parse time
        b_tasks = print_b.expand(app_config=apps)
        
        # Reshaping at parse time is the standard best practice when data is already static!
        static_spark_args = [[app.get("appname"), app.get("table")] for app in apps]
        
        spark_tasks = SparkSubmitOperator.partial(
            task_id="spark_submit",
            application="/opt/airflow/dags/dummy_spark.py",
            conn_id="spark_default",
            spark_binary="/opt/airflow/dags/mock_spark_submit.sh",
            map_index_template="{{ task.application_args[0] }}_{{ task.application_args[1] }}"
        ).expand(application_args=static_spark_args)
        
        @task
        def print_c():
            print("Executing print_c")
        
        @task(trigger_rule=TriggerRule.ALL_DONE)
        def evaluate_failures(tolerate: bool, **context):
            dag_run = context['dag_run']
            eval_ti = context['ti']
            tis = dag_run.get_task_instances()
            spark_tis = [t for t in tis if t.task_id == 'spark_submit']
            total = len(spark_tis)
            if not total:
                return

            failed = 0
            for spark_ti in spark_tis:
                status = eval_ti.xcom_pull(
                    task_ids='spark_submit', 
                    map_indexes=spark_ti.map_index, 
                    key='spark_status'
                )
                if status == "FAILED" or spark_ti.state in ('failed', 'upstream_failed'):
                    failed += 1

            fail_rate = failed / total
            print(f"Total tasks: {total}. Failed count: {failed}.")

            if tolerate:
                if fail_rate >= 0.5:
                    raise Exception(f"Spark tasks fail rate {fail_rate:.0%} is >= 50%. Failing the DAG.")
                else:
                    print(f"Spark tasks fail rate {fail_rate:.0%} is less than 50%. Tolerating partial failures!")
            else:
                if failed > 0:
                    raise Exception(f"Strict mode enabled: {failed} out of {total} Spark tasks failed. Failing the DAG.")

        eval_task = evaluate_failures(tolerate_failures)
        c_task = print_c()

        a_task >> b_tasks >> spark_tasks >> eval_task >> c_task

    return generated_dag()

# Parse configs at DAG parsing time
config_files = glob.glob(os.path.join(CONFIG_DIR, "*.yaml"))
for filepath in config_files:
    try:
        with open(filepath, 'r') as f:
            config = yaml.safe_load(f)
            if config and "workspace" in config:
                globals()[f"dynamic_dag_{config['workspace']}"] = build_dag(config)
    except Exception as e:
        print(f"Error parsing config {filepath}: {e}")
