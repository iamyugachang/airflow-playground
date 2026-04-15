# Airflow Dynamic DAG Playground

This project is an experimental playground demonstrating how to build fully dynamic Apache Airflow clusters. It showcases native dynamic task mapping (`.expand()`), configuration-driven deployment, and dynamic failure tolerance strategies.

---

## Quickstart

To spin up the local Airflow cluster:
```bash
docker compose up -d
```
Once the cluster boots, Airflow's Web UI will be exposed on `http://localhost:8085` with default credentials (`airflow` / `airflow`).

---

## Simulated Architecture

Below is a visual representation of how the cluster generates configuration arrays and dynamically allocates mapping execution:

```mermaid
graph TD
    %% DAG 1: Config Generator
    subgraph Config_Generator ["DAG 1: generate_yaml_dag"]
        mock[mock_query_trino] --> |Workspace Arrays| yamls[generate_yamls]
        yamls --> |YAML Files| config_dir[("/opt/airflow/dags/configs/")]
    end

    %% DAG 2: Dynamic DAG
    subgraph Dynamic_DAG ["DAG 2: dynamic_dag (Auto-Instantiated per YAML)"]
        printA[print_a] --> printB[print_b]
        
        %% Mapped Tasks
        printB --> |".expand(static_spark_args)"| sparkSubmit[["spark_submit (Mapped Tasks)"]]
        
        %% Threshold Evaluation
        sparkSubmit --> |TriggerRule.ALL_DONE| evalFailures{"evaluate_failures\n(Fail Rate < 50%?)"}
        
        %% Branches
        evalFailures -- "Yes (Success)" --> printC[print_c]
        evalFailures -- "No (Strict / >=50%)" --> fail((Raises Exception))
    end

    config_dir -.-> |Parsed at Scheduler Boot| Dynamic_DAG
```

This repository uses two interlocking Python DAG methodologies to demonstrate dynamic architecture:

### 1. `generate_yaml_dag` (The Configuration Generator)
This DAG acts as the bootstrap mock setup. It simulates querying a metadata warehouse (like Trino) to pull a list of active workspaces, applications, and database tables.
It takes the results, groups the data by workspace, and dynamically renders YAML configuration files into the Airflow scheduler's file system (`/opt/airflow/dags/configs`).

### 2. `dynamic_dag` (The Pipeline Runner)
This script recursively parses any generated YAML files at parse-time. For every YAML found, it instantiates a brand new Airflow DAG targeting that specific workspace!

It utilizes **Dynamic Task Mapping**:
- Automatically spawns `N` independent Spark jobs dynamically scaled to the number of applications/tables listed in the workspace configuration via `SparkSubmitOperator.partial().expand()`.
- Implements custom `map_index_template` parameters to replace default unreadable index numbers with elegant map arrays like `app_A1_table_A1`.

---

## Sample Data Overview & Failure Tolerance Tests

To test integration limits and verify failure evaluations, the mock data deliberately includes tables with the word `"fail"` embedded in their name (e.g., `fail_table_4`). 

Our `mock_spark_submit.sh` interceptor purposefully searches for the word "fail" in the arguments and executes an immediate `exit 1` mimicking a broken Spark job. A downstream evaluator task (`evaluate_failures`) is linked via `TriggerRule.ALL_DONE` to mathematically decide the fate of the entire system based on strict config limits.

### Sample Data Configuration Matrices:

#### Workspace A: Partial Failures Tolerated (< 50%)
- **Config**: `tolerate_failures: True`
- **Total Tables**: 5
- **Simulated Failures**: 2 (`fail_table_4`, `fail_table_5`) 
- **What will happen**: Airflow cleanly executes 5 independent Spark jobs. 2 will explicitly crash, flagging their specific indices as red "failed" in the UI. Because the mathematical 40% failure rate is underneath the 50% limit threshold, the secondary `evaluate_failures` task **Success**, keeping the overall DAG and downstream dependencies Green!

#### Workspace B: Partial Failures Exceeded (>= 50%)
- **Config**: `tolerate_failures: True`
- **Total Tables**: 5
- **Simulated Failures**: 3 (`fail_table_3`, `fail_table_4`, `fail_table_5`)
- **What will happen**: 3 jobs crash marking red. Because the 60% failure rate exceeds the permitted threshold limit, the `evaluate_failures` math assertion intentionally throws an Exception, officially flagging the rest of the pipeline as **Red/Failed**.

#### Workspace C: Strict Rules Enforced
- **Config**: `tolerate_failures: False`
- **Total Tables**: 3
- **Simulated Failures**: 1 (`fail_table_3`)
- **What will happen**: Because `tolerate_failures` is strictly `False`, the mathematical threshold rule is completely bypassed. ANY single mapped task crash forcefully throws an Exception causing an immediate DAG **Failure**.
