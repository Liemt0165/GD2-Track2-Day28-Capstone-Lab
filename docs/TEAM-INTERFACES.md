# Quy ước thư mục & giao diện dùng chung (nhóm 4 người)

Tài liệu này chốt nơi đặt mã nguồn của từng thành viên để cả 4 người làm việc song song qua Pull Request mà không xung đột file.

## 1. Cây thư mục theo người phụ trách

| Thư mục | Người phụ trách | Nội dung |
|---|---|---|
| `docker-compose.yml`, `Makefile`, `.env.example`, `scripts/` | **Liêm** | Hạ tầng Compose (`vin-day28`), script `init_env.py`, `download_models.py`, `wait_healthy.py` |
| `infra/prometheus/`, `infra/grafana/` | **Liêm** | `prometheus.yml`, `slo.yaml`, datasource & dashboard Grafana (>= 12 panel) |
| `tests/` | **Liêm** | `verify.py` (CP1–CP6) và `acceptance_test.py` (`make test`, 10 case) |
| `infra/postgres/init/`, `infra/debezium/`, `infra/airflow/dags/` | **Hiệp** | SQL khởi tạo 5 DB + roles + publication, connector Debezium, 2 DAG Airflow |
| `services/pipeline/`, `data/` | **Hiệp** | Pipeline 5 bước + docs, contract YAML (>= 15 check), bộ sinh dữ liệu xác định & 40+ tài liệu |
| `infra/litellm/`, `shared/` | **Nguyên** | `litellm` config (`llm` & `embed`, `/mcp`), thư viện `jwt` & constants dùng chung |
| `services/mcp-data/`, `services/mcp-knowledge/`, `services/mcp-actions/`, `services/research-agent/` | **Nguyên** | 3 MCP server (RBAC lớp 2, Qdrant filter, idempotency) và A2A `research-agent` |
| `services/agent-api/`, `services/sandbox-runner/` | **Trọng** | `agent-api` (LangGraph + HITL + Prompt + Langfuse trace) và `sandbox-runner` (Docker SDK) |

## 2. Quy ước mạng & địa chỉ nội bộ trong Docker

- `postgres:5432` (`core-net`)
- `minio:9000` / `minio:9001` (`core-net`)
- `qdrant:6333` (`core-net`, `agents-net`)
- `kafka:9092` (`core-net`)
- `connect:8083` (`core-net`)
- `airflow-webserver:8080` (`core-net`)
- `pipeline:8000` (`core-net`, `agents-net`, `obs-net`)
- `vllm-embedding:8000` (`models`)
- `litellm:4000` (`models`, `core-net`, `agents-net`, `obs-net`)
- `mcp-data:8000`, `mcp-knowledge:8000`, `mcp-actions:8000` (`core-net`, `agents-net`, `obs-net`)
- `research-agent:8000` (`agents-net`, `obs-net`)
- `sandbox-runner:8000` (`agents-net`, `sandbox-net`, `obs-net`)
- `agent-api:8000` (`core-net`, `agents-net`, `obs-net`)
- `prometheus:9090`, `grafana:3000`, `langfuse-web:3000`, `clickhouse:8123`, `redis:6379` (`obs-net`)

## 3. Lưu ý dành cho từng thành viên khi thêm service

- Khi thêm `Dockerfile` + code vào thư mục của mình (`services/<tên>/`), bỏ comment `build:` hoặc cập nhật đúng tên biến từ `.env.example`.
- Mọi service HTTP phải có `GET /health` trả HTTP 200 và `GET /metrics` cho Prometheus (trừ LiteLLM là `/metrics/`).
- Không ghi bí mật vào log, ảnh container hoặc Git.
