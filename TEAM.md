# TEAM

| Họ tên | MSSV | GitHub | Vai chính | Vai phụ |
|---|---|---|---|---|
| Nguyễn Thanh Liêm _(Nhóm trưởng)_ | 2A202603358 | Liemt0165 | Platform, Observability, Tích hợp/Báo cáo | Hỗ trợ kiểm thử & rà soát bảo mật |
| Chử Văn Hiệp | 2A202603382 | hiepchuvanpc | Data & Lakehouse | Hỗ trợ Platform (DB/Storage CP1) |
| Khương Hoàng Nguyên | 2A202603987 | NguyenGL03 | Gateway, MCP & A2A | Phân quyền lớp 2 & idempotency |
| Nguyễn Đức Trọng | 2A202603367 | trongnguyen104 | Agent API & Sandbox | Gắn metrics/trace Langfuse trên `agent-api` |

## Phạm vi chi tiết theo thành viên

- **Liêm (Nhóm trưởng) — Platform, Observability & Tích hợp**:
  - `docker-compose.yml` (`vin-day28`, profile, network, `mem_limit`, cổng `127.0.0.1:28101–28116`), `init-env`, `Makefile` (`make models`, `make up`, `make verify`, `make test`, `make stop`, `make status`).
  - Prometheus (`slo.yaml`), Grafana (>= 12 panel), Langfuse (`langfuse-web`, `langfuse-worker`, `clickhouse`, `redis`).
  - Bộ test chấp nhận (`make test` 10 case), điều phối CP7, tổng hợp `evidence/` & `submission/REPORT.md`.
- **Hiệp — Data & Lakehouse**:
  - Postgres (`pgvector/pgvector:pg16`, 5 DB, roles tối thiểu quyền, `wal_level=logical`, `day28_publication`), MinIO (3 bucket), Qdrant (`docs`).
  - Bộ sinh dữ liệu xác định (>= 200 công ty, 2000 đơn, 300 yêu cầu) & >= 40 tài liệu chính sách (gồm `min_role=analyst` và `DOC-VENDOR-07`).
  - Kafka, Debezium (`connect`, `register-cdc`), `pipeline` (Bronze → Silver → Contract YAML >= 15 check → Gold → Publish + OpenLineage + Quarantine + `docs_*`), 2 DAG Airflow.
- **Nguyên — Gateway, MCP & A2A**:
  - `vllm-embedding` (384 chiều, mạng nội bộ `models`), LiteLLM (alias `llm` & `embed`, virtual keys + budget, `/mcp`, `/metrics/`).
  - Thư viện JWT dùng chung (HS256, `iss="vin-day28"`), 3 MCP server (`mcp-data`, `mcp-knowledge`, `mcp-actions` — RBAC lớp 2, lọc `min_role` trong Qdrant, idempotency).
  - `research-agent` (A2A: `/.well-known/agent-card.json` & JSON-RPC `POST /`).
- **Trọng — Agent API & Sandbox**:
  - `agent-api` (`/health`, `/auth/login`, `/chat`, `/chat/resume`, `/threads/{id}`, `/tools/call`, `/sandbox/probe`, `/metrics`).
  - LangChain `create_agent`, Postgres checkpointer (`<sub>:<thread_id>`), RBAC lớp 1, HITL (`interrupt()` + `Command(resume=...)`), System Prompt chống prompt injection, trace Langfuse `agent-chat`.
  - `sandbox-runner` (Docker SDK, container tạm không mạng, read-only, `cap_drop=ALL`, user 65534, `runc` cứng hóa hoặc `runsc`).

## Quy ước review chéo (Pull Request)

- **Hiệp** (Data) ↔ **Liêm** (Platform/Obs/Test)
- **Nguyên** (Gateway/MCP/A2A) ↔ **Trọng** (Agent/Sandbox)
