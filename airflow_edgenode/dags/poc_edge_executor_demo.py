"""
POC DAG: Airflow 3 Edge Executor Demo

แสดงการใช้งาน Edge Executor ที่ส่ง task ไปรันบน Edge Worker
โดยสามารถกำหนด queue เพื่อ route task ไปยัง edge worker ที่ต้องการได้
"""

from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.models import Variable
import time
import platform
import socket


default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


@dag(
    dag_id="poc_edge_executor_demo",
    default_args=default_args,
    schedule=None,  # Manual trigger only
    start_date=datetime(2025, 1, 1),
    catchup=True,
    tags=["poc", "edge-executor"],
    description="POC: Airflow 3 Edge Executor - shows task routing to edge workers",
)
def edge_executor_demo():
    """
    ### POC: Airflow 3 Edge Executor

    DAG นี้แสดงการทำงานของ Edge Executor ใน Airflow 3
    โดย task จะถูกส่งไปรันบน Edge Worker ที่ remote node

    Architecture:
    ```
    Scheduler ──► API Server ──► Edge Worker 1 (edge-node-1)
                              └─► Edge Worker 2 (edge-node-2)
    ```
    """

    @task(queue="default")
    def get_worker_info():
        """Task รันบน edge worker และรายงานข้อมูล host"""
        info = {
            "hostname": socket.gethostname(),
            "platform": platform.system(),
            "python": platform.python_version(),
            "timestamp": datetime.now().isoformat(),
        }
        print(f"🖥️  Running on Edge Worker: {info}")
        return info

    @task(queue="default")
    def simulate_data_collection(worker_info: dict):
        """จำลองการเก็บ data จาก edge node (เช่น sensor, IoT)"""
        print(f"📡 Collecting data from edge node: {worker_info['hostname']}")
        time.sleep(2)  # simulate work

        data = {
            "source": worker_info["hostname"],
            "records_collected": 1000,
            "collection_time_ms": 2000,
            "timestamp": datetime.now().isoformat(),
        }
        print(f"✅ Data collected: {data}")
        return data

    @task(queue="default")
    def process_data(raw_data: dict):
        """จำลองการประมวลผล data บน edge (edge computing)"""
        print(f"⚙️  Processing data on edge: {raw_data}")
        time.sleep(1)

        processed = {
            **raw_data,
            "processed": True,
            "records_after_filter": int(raw_data["records_collected"] * 0.85),
            "processing_node": socket.gethostname(),
        }
        print(f"✅ Processing done: {processed}")
        return processed

    @task(queue="default")
    def send_to_central(processed_data: dict):
        """จำลองการส่ง processed data กลับไปยัง central system"""
        print(f"📤 Sending to central system from: {processed_data['source']}")
        time.sleep(1)

        result = {
            "status": "success",
            "sent_records": processed_data["records_after_filter"],
            "from_edge": processed_data["source"],
            "to_central": "central-data-lake",
            "timestamp": datetime.now().isoformat(),
        }
        print(f"✅ Sent to central: {result}")
        return result

    @task(queue="default")
    def summary_report(send_result: dict):
        """สรุปผลการทำงาน"""
        print("=" * 50)
        print("📊 EDGE EXECUTOR POC - SUMMARY REPORT")
        print("=" * 50)
        print(f"  Status       : {send_result['status']}")
        print(f"  Edge Node    : {send_result['from_edge']}")
        print(f"  Records Sent : {send_result['sent_records']}")
        print(f"  Destination  : {send_result['to_central']}")
        print(f"  Completed At : {send_result['timestamp']}")
        print("=" * 50)
        print("✅ Edge Executor POC completed successfully!")

    # ─── DAG Flow ──────────────────────────────────────────
    worker_info = get_worker_info()
    raw_data = simulate_data_collection(worker_info)
    processed_data = process_data(raw_data)
    send_result = send_to_central(processed_data)
    summary_report(send_result)


# Instantiate the DAG
edge_executor_demo()
