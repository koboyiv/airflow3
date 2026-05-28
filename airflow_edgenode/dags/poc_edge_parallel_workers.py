"""
POC DAG: Multi-Edge Worker Parallel Execution

แสดงการกระจาย task ไปยัง Edge Worker หลายตัวพร้อมกัน
"""

from datetime import datetime, timedelta
from airflow.decorators import dag, task
import socket
import time


@dag(
    dag_id="poc_edge_parallel_workers",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=True,
    tags=["poc", "edge-executor", "parallel"],
    description="POC: ส่ง task ไปรันบน edge workers หลายตัวพร้อมกัน",
)
def edge_parallel_workers():
    """
    ### POC: Parallel Edge Worker Execution

    แสดงการทำงาน parallel tasks บน edge workers
    ```
    start
      ├── edge_task_A  (worker 1 หรือ 2)
      ├── edge_task_B  (worker 1 หรือ 2)
      └── edge_task_C  (worker 1 หรือ 2)
            └── aggregate_results
    ```
    """

    @task
    def start():
        print("🚀 Starting parallel edge worker POC")
        return {"started_at": datetime.now().isoformat()}

    @task(queue="default")
    def edge_task_region_a(context: dict):
        """จำลอง task สำหรับ Region A"""
        print(f"🔵 Region A task - running on: {socket.gethostname()}")
        time.sleep(3)
        return {
            "region": "A",
            "worker": socket.gethostname(),
            "status": "done",
            "records": 500,
        }

    @task(queue="default")
    def edge_task_region_b(context: dict):
        """จำลอง task สำหรับ Region B"""
        print(f"🟡 Region B task - running on: {socket.gethostname()}")
        time.sleep(2)
        return {
            "region": "B",
            "worker": socket.gethostname(),
            "status": "done",
            "records": 750,
        }

    @task(queue="default")
    def edge_task_region_c(context: dict):
        """จำลอง task สำหรับ Region C"""
        print(f"🟢 Region C task - running on: {socket.gethostname()}")
        time.sleep(4)
        return {
            "region": "C",
            "worker": socket.gethostname(),
            "status": "done",
            "records": 320,
        }

    @task
    def aggregate_results(result_a: dict, result_b: dict, result_c: dict):
        """รวมผลลัพธ์จากทุก edge worker"""
        results = [result_a, result_b, result_c]
        total_records = sum(r["records"] for r in results)
        workers_used = list(set(r["worker"] for r in results))

        print("=" * 55)
        print("📊 PARALLEL EDGE WORKERS - AGGREGATED RESULTS")
        print("=" * 55)
        for r in results:
            print(f"  Region {r['region']}: {r['records']} records  [worker: {r['worker']}]")
        print(f"  ─────────────────────────────────────────────")
        print(f"  Total Records  : {total_records}")
        print(f"  Workers Used   : {workers_used}")
        print(f"  Completed At   : {datetime.now().isoformat()}")
        print("=" * 55)

    # ─── DAG Flow ──────────────────────────────────────────
    ctx = start()

    # Tasks run in parallel on available edge workers
    result_a = edge_task_region_a(ctx)
    result_b = edge_task_region_b(ctx)
    result_c = edge_task_region_c(ctx)

    aggregate_results(result_a, result_b, result_c)


edge_parallel_workers()
