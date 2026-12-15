# Capstone Day 28 · Trợ lý dữ liệu nội bộ (`vin-day28`)

Nền tảng trợ lý dữ liệu nội bộ đầy đủ 4 mặt phẳng (Dữ liệu, Agent/Gateway, Quan sát, Hạ tầng) chạy trên Docker Compose:
- **Dữ liệu & Lakehouse**: Postgres + pgvector (`wal_level=logical`) → Debezium CDC → Kafka → Pipeline 5 bước (Bronze / Silver / Contract YAML / Gold / Publish Delta trên MinIO, OpenLineage) → Airflow; tài liệu chính sách → LiteLLM (`embed` → `vllm-embedding` 384 chiều) → Qdrant (`docs`, lọc theo `min_role`).
- **Agent & An toàn**: `agent-api` (FastAPI + LangGraph Postgres checkpointer + HITL duyệt người trước khi ghi ERP + System Prompt chống injection) → LiteLLM gateway (`llm` / `embed`) → 3 MCP server (`mcp-data`, `mcp-knowledge`, `mcp-actions`, RBAC 2 lớp, idempotent) + `sandbox-runner` (Python không mạng) + `research-agent` (A2A).
- **Quan sát**: Prometheus (10/10 target, `slo.yaml`) → Grafana (16 panel); Langfuse (+ ClickHouse, Redis) lưu trace `agent-chat` & LiteLLM.

![Tổng quan kiến trúc](assets/diagrams/overview.png)

---

## Chạy từ máy trống (<= 10 lệnh)

> Yêu cầu máy: Docker Engine / Docker Desktop (`docker compose` v2), Python 3.11+, RAM cấp Docker `>= 12 GiB` (`>= 6` CPU, `>= 40 GiB` đĩa trống). Không cần GPU.

```bash
# 1. Clone repo & điền API key LLM (OpenRouter / OpenAI / DeepInfra / Anthropic...)
git clone https://github.com/Liemt0165/K5-Track2-DAY28-nhom4nguoi-Capstone-Lab.git && cd K5-Track2-DAY28-nhom4nguoi-Capstone-Lab
printf "LLM_API_KEY=<YOUR_KEY>\nLLM_MODEL=<PROVIDER/MODEL>\n" > .llm.env && chmod 600 .llm.env

# 2. Dựng toàn bộ 22 container từ máy trống (tự sinh .env, tải model embedding, chờ healthy & seed dữ liệu)
make up

# 3. Kiểm tra từng chặng CP1–CP6 và chạy bộ 10 case chấp nhận
make verify && make test
```

*(Trên Windows PowerShell chưa cài `make`, thay bước 2–3 bằng: `python scripts/cli.py up` rồi `python scripts/cli.py verify` và `python scripts/cli.py test`.)*

Các lệnh quản lý khác: `make status` (trạng thái container), `make stop` (dừng), `make clean` (xóa container + volume).

---

## Bảng cổng dịch vụ (chỉ bind `127.0.0.1`)

| Service | Cổng host | Ghi chú |
|---|---|---|
| `agent-api` | `127.0.0.1:28101` | `/health`, `/auth/login`, `/chat`, `/chat/resume`, `/threads/{id}`, `/tools/call`, `/sandbox/probe`, `/metrics` |
| `airflow` | `127.0.0.1:28102` | Web UI & scheduler (`cdc_lakehouse` 1m, `documents_qdrant` 10m) |
| `minio` | `127.0.0.1:28103` / `28104` | S3 API (`lake`, `artifacts`, `langfuse`) / MinIO Console |
| `grafana` | `127.0.0.1:28105` | Dashboard `capstone-day28` (16 panel) |
| `prometheus` | `127.0.0.1:28106` | Scrape 10 target + `slo.yaml` |
| `qdrant` | `127.0.0.1:28107` | Vector DB (bắt buộc `api-key`) |
| `litellm` | `127.0.0.1:28108` | Gateway (`llm`, `embed`, `/mcp`, `/metrics/`) |
| `langfuse-web` | `127.0.0.1:28109` | Trace `agent-chat` & LiteLLM |
| `research-agent` | `127.0.0.1:28111` | A2A (`/.well-known/agent-card.json`, JSON-RPC `POST /`) |
| `mcp-data` | `127.0.0.1:28112` | `describe_dataset`, `read_crm`, `read_erp`, `query_gold`, `get_lineage` |
| `mcp-knowledge` | `127.0.0.1:28113` | `search_documents`, `get_document` |
| `mcp-actions` | `127.0.0.1:28114` | `create_credit_request` (idempotent) |
| `connect` | `127.0.0.1:28115` | Debezium Kafka Connect REST |
| `pipeline` | `127.0.0.1:28116` | Lakehouse steps, `/publication`, `/facts/{id}`, `/tables`, `/lineage/events` |
| Nội bộ (không mở cổng) | — | `postgres`, `kafka`, `vllm-embedding`, `sandbox-runner`, `clickhouse`, `redis`, `langfuse-worker`, `airflow-scheduler` |

---

## Thành viên & Vai trò (chi tiết tại [TEAM.md](TEAM.md))

| Thành viên | MSSV | GitHub | Vai chính |
|---|---|---|---|
| Nguyễn Thanh Liêm _(Nhóm trưởng)_ | `2A202603358` | `Liemt0165` | Platform (`docker-compose.yml`, `Makefile`, `scripts/`), Observability (Prometheus/Grafana/Langfuse), Bộ test (`verify.py`, `acceptance_test.py`), Tích hợp & Báo cáo |
| Chử Văn Hiệp | `2A202603382` | `hiepchuvanpc` | Data & Lakehouse (`postgres` init, Debezium CDC, Kafka, MinIO, Qdrant, `pipeline`, Airflow DAGs, bộ sinh dữ liệu & tài liệu) |
| Khương Hoàng Nguyên | `2A202603987` | `NguyenGL03` | Gateway, MCP & A2A (`vllm-embedding`, LiteLLM, `shared/` JWT/RBAC, `mcp-data`, `mcp-knowledge`, `mcp-actions`, `research-agent`) |
| Nguyễn Đức Trọng | `2A202603367` | `trongnguyen104` | Agent API & Sandbox (`agent-api` LangGraph/HITL/Prompt/Langfuse, `sandbox-runner` Docker SDK) |

---

## Tài liệu & Bằng chứng nộp bài
- Báo cáo tổng kết nhóm: [submission/REPORT.md](submission/REPORT.md) (kèm ảnh Grafana & Langfuse trong `submission/`)
- Bằng chứng từng chặng: [evidence/](evidence/) (`cp1-core.txt` .. `cp7-acceptance-3x.txt`)
- Quy ước dữ liệu & tích hợp: [docs/DATA-DEFINITIONS.md](docs/DATA-DEFINITIONS.md), [docs/TEAM-INTERFACES.md](docs/TEAM-INTERFACES.md)
