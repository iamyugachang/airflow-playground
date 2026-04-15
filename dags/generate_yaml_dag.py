from datetime import datetime
import yaml
import os
from airflow.decorators import dag, task

MOCK_DATA = [
    # Workspace A - Tolerate Failures: True. Fail rate is 2/5 (40%) -> SHOULD SUCCEED
    {"workspace": "workspace_A", "appname": "app_A1", "table": "table_A1"},
    {"workspace": "workspace_A", "appname": "app_A2", "table": "table_A2"},
    {"workspace": "workspace_A", "appname": "app_A3", "table": "table_A3"},
    {"workspace": "workspace_A", "appname": "app_A4", "table": "fail_table_4"},
    {"workspace": "workspace_A", "appname": "app_A5", "table": "fail_table_5"},

    # Workspace B - Tolerate Failures: True. Fail rate is 3/5 (60%) -> SHOULD FAIL
    {"workspace": "workspace_B", "appname": "app_B1", "table": "table_B1"},
    {"workspace": "workspace_B", "appname": "app_B2", "table": "table_B2"},
    {"workspace": "workspace_B", "appname": "app_B3", "table": "fail_table_3"},
    {"workspace": "workspace_B", "appname": "app_B4", "table": "fail_table_4"},
    {"workspace": "workspace_B", "appname": "app_B5", "table": "fail_table_5"},

    # Workspace C - Tolerate Failures: False (Strict). Fail rate is 1/3 (33%) -> SHOULD FAIL
    {"workspace": "workspace_C", "appname": "app_C1", "table": "table_C1"},
    {"workspace": "workspace_C", "appname": "app_C2", "table": "table_C2"},
    {"workspace": "workspace_C", "appname": "app_C3", "table": "fail_table_3"},
]

CONFIG_DIR = "/opt/airflow/dags/configs"

@dag(
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['setup']
)
def generate_yaml_dag():

    @task
    def mock_query_trino():
        # returns array
        return MOCK_DATA

    @task
    def generate_yamls(data):
        # group by workspace
        grouped = {}
        for row in data:
            ws = row["workspace"]
            if ws not in grouped:
                grouped[ws] = []
            grouped[ws].append({"appname": row["appname"], "table": row["table"]})
        
        # create config dir if not exists
        os.makedirs(CONFIG_DIR, exist_ok=True)
        
        # write yamls
        for ws, apps in grouped.items():
            tolerate = False if ws == "workspace_C" else True
            filepath = os.path.join(CONFIG_DIR, f"{ws}.yaml")
            with open(filepath, 'w') as f:
                yaml.dump({"workspace": ws, "tolerate_failures": tolerate, "apps": apps}, f)
            print(f"Generated {filepath}")

    data = mock_query_trino()
    generate_yamls(data)

# instantiate dag
_ = generate_yaml_dag()
