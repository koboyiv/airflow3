# Airflow 3 Hybrid Executor — POC

POC สำหรับทดสอบ **Hybrid Executor** บน Docker Compose  
รัน **CeleryExecutor** และ **EdgeExecutor** พร้อมกันใน stack เดียว  
Edge Worker สื่อสารกับ API Server ผ่าน HTTP polling แทนการเชื่อมต่อ Database โดยตรง

---

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                       Docker Network (airflow-net)           │
│                                                              │
│  ┌───────────────┐    ┌─────────────────────────────────┐   │
│  │   Scheduler   │───▶│  API Server (Web UI + REST API) │   │
│  └───────────────┘    │  :8080                          │   │
│                       └──────────────┬──────────────────┘   │
│  ┌───────────────┐                   │                       │
│  │ DAG Processor │                   │ HTTP Polling          │
│  └───────────────┘                   │                       │
│                       ┌──────────────▼──────────────────┐   │
│  ┌───────────────┐    │  Edge Worker 1 (edge-node-1)    │   │
│  │     Redis     │    │  queue: cpcrt-onprem            │   │
│  │  (broker)     │    └─────────────────────────────────┘   │
│  └───────┬───────┘                                          │
│          │                                                   │
│  ┌───────▼───────┐    ┌─────────────────────────────────┐   │
│  │ Celery Worker │    │  Flower (Celery Monitor)         │   │
│  └───────────────┘    │  :5555                          │   │
│                       └─────────────────────────────────┘   │
│  ┌───────────────┐                                          │
│  │  PostgreSQL   │                                          │
│  └───────────────┘                                          │
└──────────────────────────────────────────────────────────────┘
```

### Key Concepts

- Stack ใช้ **Hybrid Executor**: `CeleryExecutor,EdgeExecutor` — แต่ละ task เลือก executor ได้เอง
- **Edge Worker** ไม่ต้องเชื่อมต่อ Database โดยตรง — สื่อสารผ่าน API Server เท่านั้น
- **Celery Worker** รับ task ปกติผ่าน Redis broker
- ใน Airflow 3 **API Server รวม Web UI ไว้ในตัวเดียว** (ไม่มี Webserver แยก)
- Edge Worker รองรับ **DockerOperator** ผ่าน Docker socket

---

## Quick Start

### Prerequisites

- Docker & Docker Compose
- Port ว่าง: `8080` (API Server / Web UI), `5555` (Flower)

### 1. Start Stack

```bash
cd airflow_edgenode

docker compose up -d

# ดู status ทุก service
docker compose ps
```

### 2. รอ services ขึ้น (~3-5 นาที)

```bash
# ดู logs ของ edge worker
docker compose logs -f airflow-edge-worker-1

# ดู logs ของ celery worker
docker compose logs -f airflow-celery-worker
```

### 3. เข้า Airflow UI

เปิด [http://localhost:8080](http://localhost:8080)  
ระบบใช้ `SimpleAuthManager` — ทุก user เป็น Admin อัตโนมัติ (POC only)

### 4. Trigger DAGs

ไปที่ DAGs แล้ว unpause และ trigger:

| DAG | รายละเอียด |
|-----|-----------|
| `poc_edge_executor_demo` | Basic edge workflow |
| `poc_edge_parallel_workers` | Parallel tasks บน edge worker |
| `poc_hybrid_executor` | Task หนึ่งบน CeleryExecutor, อีกตัวบน EdgeExecutor พร้อม DockerOperator |

---

## Services

| Service | URL | รายละเอียด |
|---------|-----|-----------|
| API Server / Web UI | http://localhost:8080 | Airflow 3 REST API + UI รวมกัน |
| Flower | http://localhost:5555 | Celery worker monitor |
| PostgreSQL | localhost:5432 | Database (airflow/airflow) |
| Redis | localhost:6379 | Celery broker |

---

## Useful Commands

```bash
# ดู logs ทั้งหมด
docker compose logs -f

# ดู logs เฉพาะ edge worker
docker compose logs -f airflow-edge-worker-1

# ดู edge workers ที่ connected
docker compose exec airflow-api-server airflow edge workers list

# Stop ทั้งหมด
docker compose down

# Stop และลบ volumes (reset ทุกอย่าง)
docker compose down -v
```

---

## Project Structure

```
airflow_edgenode/
├── docker-compose.yml                    # Stack definition
└── dags/
    ├── poc_edge_executor_demo.py         # Basic edge demo
    ├── poc_edge_parallel_workers.py      # Parallel edge workers demo
    └── poc_hybrid_executor.py            # Hybrid: Celery + Edge + Docker
```

---

## Stack Versions

| Component | Version |
|-----------|---------|
| Apache Airflow | `3.2.1` |
| Edge Provider | `apache-airflow-providers-edge3==3.4.0` |
| PostgreSQL | `15` |
| Redis | `7-alpine` |

---

## Notes

- `FERNET_KEY`, `JWT_SECRET`, `SECRET_KEY` ใน `docker-compose.yml` เป็น **example only** — ต้องเปลี่ยนก่อน production
- Edge Executor เป็น feature ใหม่ใน Airflow 3 — ใช้ provider `apache-airflow-providers-edge3`
- Edge Worker เชื่อมต่อ API Server ที่ `http://airflow-api-server:8080/edge_worker/v1/`

---

## References

- [Apache Airflow 3 Release Notes](https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html)
- [Edge Executor Documentation](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/executor/edge.html)
- [apache-airflow-providers-edge3 on PyPI](https://pypi.org/project/apache-airflow-providers-edge3/)
