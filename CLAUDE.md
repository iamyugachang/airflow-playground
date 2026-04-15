# Airflow Playground Architecture & Contribution Guide

This repository contains a local Apache Airflow environment designed for demonstrating dynamically-generated DAGs and Task Mapping.

## Setup Instructions
1. Run `docker compose up -d` to start the cluster. Airflow Web UI is exported to port `8085`.
2. The environment is locked to `apache-airflow==2.9.0` with `apache-airflow-providers-apache-spark` injected at startup mapping (see `.env`).
3. To reset the DB and completely flush example DAGs, run `docker compose down -v && docker compose up -d`.

## Code Architecture
- **`dags/generate_yaml_dag.py`**: A mocked pipeline that simulates querying Trino. It groups returned metadata by `workspace` and generates configuration YAML files into `/opt/airflow/dags/configs/`.
- **`dags/dynamic_dag.py`**: The dynamic parser script. It recursively finds configured YAMLs on the scheduler and instantiates individual parameterized DAGs per workspace.

## Important Patterns for AI Agents
1. **Dynamic Task Mapping**: We heavily use Airflow 2.5+ `.expand()` concepts. `print_b` maps Python properties, and `SparkSubmitOperator` maps over the YARN argument lists dynamically parsed from the workspaces config without needing redundant intermediate tasks.
2. **Spark Mocking / Interceptor**: Currently, `spark_binary="/opt/airflow/dags/mock_spark_submit.sh"` is enforced in `SparkSubmitOperator.partial()`. Because the vanilla Docker image lacks Java, this bash interceptor safely strips all incoming Airflow CLI Spark flags (e.g., `--master`) and strictly executes `dummy_spark.py` locally using Python3.
3. **Map Index Templates**: We apply custom `map_index_template` to supply clean identifiers like `appname_table` in the Grid View UI safely overriding classic operators.
4. **Failure Tolerance & Mock Testing**: Dynamic spark logic simulates real integration testing. 
   - `dummy_spark.py` intentionally evaluates arguments, triggering `sys.exit(1)` crashing itself perfectly whenever the string `"fail"` is detected in a mapped index. 
   - Since native Airflow mapped containers officially turn **Red** when ANY single child task fails, we use a downstream mathematical validator task (`evaluate_failures`) linked with `TriggerRule.ALL_DONE`. 
   - `evaluate_failures` natively assesses all historical Airflow execution states. If the explicit config flag `tolerate_failures: True` exists, it evaluates the error matrix. If the threshold crashes `< 50%`, it silently permits the overall Pipeline Run to turn **Green**.

## Coding Style
- Write Pythonic code.
- Prefer Airflow TaskFlow API (`@dag`, `@task`) over classic operators whenever possible.
- When dynamic mapping fails, don't hack Airflow's internal Database via callbacks unless specifically requested. Accept native Red UI containers and evaluate thresholds downstream!
