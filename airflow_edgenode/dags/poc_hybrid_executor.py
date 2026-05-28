from datetime import datetime
from airflow.decorators import dag, task
from airflow.providers.docker.operators.docker import DockerOperator


@dag(
    dag_id="poc_hybrid_executor",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["poc", "hybrid-executor"],
    description="POC: task หนึ่งรันบน CeleryExecutor อีกตัวรันบน EdgeExecutor",
)
def poc_hybrid_executor():

    @task(executor="CeleryExecutor")
    def run_on_celery():
        import socket
        print(f"Running on Celery worker: {socket.gethostname()}")
        return "celery-done"

    @task(executor="EdgeExecutor", queue="cpcrt-onprem")
    def run_on_edge():
        import socket
        print(f"Running on Edge worker: {socket.gethostname()}")
        return "edge-done"

    run_docker_on_edge = DockerOperator(
        task_id="run_docker_on_edge",
        image="python:3.11-slim",
        command="python -c \"import socket; print(f'Docker container on: {socket.gethostname()}')\"",
        docker_url="unix://var/run/docker.sock",
        auto_remove="force",
        network_mode="bridge",
        executor="EdgeExecutor",
        queue="cpcrt-onprem",
    )

    celery_result = run_on_celery()
    edge_result = run_on_edge()

    celery_result >> edge_result >> run_docker_on_edge


poc_hybrid_executor()