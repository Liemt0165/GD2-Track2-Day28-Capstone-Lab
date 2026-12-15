# Báo cáo nhóm · Capstone Day 28 (`vin-day28`)

> Nhóm 4 người: **Nguyễn Thanh Liêm (Nhóm trưởng)** · **Chử Văn Hiệp** · **Khương Hoàng Nguyên** · **Nguyễn Đức Trọng**

---

## 1. Tổng quan
- Hệ thống **Trợ lý dữ liệu nội bộ** dựng đủ 4 mặt phẳng (Dữ liệu, Agent, Quan sát, Hạ tầng) bằng Docker Compose (`vin-day28`), **22 container chạy thường trực** + **4 container chạy 1 lần** (`minio-init`, `register-cdc`, `seed-db`, `litellm-init-keys`), toàn bộ cổng bind `127.0.0.1:28101–28116`.
- **Định nghĩa nghiệp vụ Gold** (ghi rõ trong [`docs/DATA-DEFINITIONS.md`](../docs/DATA-DEFINITIONS.md)):
  - `confirmed_order_count` & `confirmed_total_vnd`: tính trên đơn hàng `silver/orders` có `status IN ('confirmed', 'paid')` (không tính `draft`).
  - `open_credit_requests`: số lượng yêu cầu trong `silver/credit_requests` có `status = 'submitted'`.
- **Khác biệt so với đặc tả gốc & lý do**:
  - **MinIO image**: dùng `pgsty/minio@sha256:b6bfe723...` (ghim SHA256) kết hợp one-shot `minio-init` để tạo sẵn 3 bucket (`lake`, `artifacts`, `langfuse`) trước khi `langfuse-web`/`worker` khởi chạy.
  - **Seed dữ liệu tự động**: bổ sung one-shot `seed-db` chạy idempotent (`ON CONFLICT DO NOTHING`) sau `register-cdc` để một lệnh dựng từ máy trống (`make up` / `scripts/cli.py up`) có sẵn dữ liệu nguồn ngay.
  - **`vllm-embedding`**: thêm `shm_size: "512m"` và `VLLM_ALLOW_LONG_MAX_MODEL_LEN=1` (chi tiết ở mục 9).
  - **`agent-api` gọi MCP**: gọi trực tiếp `mcp-data:8000/mcp`, `mcp-knowledge:8000/mcp`, `mcp-actions:8000/mcp` kèm JWT người dùng (giữ đầy đủ RBAC 2 lớp; phần gọi qua gateway `litellm:4000/mcp` ghi nhận ở mục 10).

---

## 2. Môi trường chạy thật
- **Máy chạy tích hợp**: Windows 11 Pro (64-bit), kiến trúc `x86_64`, CPU Intel Core i5-14400F (10 nhân / 16 luồng), RAM máy `31.76 GiB`, GPU NVIDIA GeForce RTX 3060 `12 GiB` VRAM (cấu hình mặc định chạy `vllm/vllm-openai-cpu:v0.35.0` để tương thích máy chấm không GPU).
- **Tài nguyên cấp cho Docker Desktop**: `16` CPUs, `~15.50 GiB` RAM (`16640532480` bytes), kernel WSL2 `6.18.33.2-microsoft-standard-WSL2`.
- **Runtime sandbox**: `runc` (vì Docker Desktop trên Windows không hỗ trợ gVisor `runsc`), cứng hóa đầy đủ: `network_mode="none"`, `read_only=True`, `cap_drop=["ALL"]`, `no-new-privileges:true`, `user="65534:65534"`, `pids_limit=64`, `mem_limit="128m"`, `memswap_limit="128m"`, `nano_cpus=500_000_000`, `tmpfs /tmp` `noexec,nosuid`, timeout `10s` và luôn xóa container sau khi chạy.

---

## 3. Bảng service (đo bằng `docker stats --no-stream` ngày 2026-12-15)

| Service | Trạng thái | RAM thực đo (`docker stats`) | Giới hạn (`mem_limit`) |
|---|---|---|---|
| `postgres` | `healthy` | `173.5 MiB` | `1 GiB` |
| `minio` | `healthy` | `455.5 MiB` | `800 MiB` |
| `qdrant` | `running` (kiểm ngoài) | `120.1 MiB` | `1 GiB` |
| `kafka` | `healthy` | `796.4 MiB` | `1.172 GiB` (`1200 MiB`) |
| `connect` | `healthy` | `474.1 MiB` | `1.27 GiB` (`1300 MiB`) |
| `airflow` | `healthy` | `737.2 MiB` | `1.758 GiB` (`1800 MiB`) |
| `airflow-scheduler` | `healthy` | `724.9 MiB` | `1.758 GiB` (`1800 MiB`) |
| `pipeline` | `healthy` | `285.8 MiB` | `2 GiB` |
| `vllm-embedding` | `healthy` | `3.479 GiB` | `5 GiB` |
| `litellm` | `healthy` | `991.5 MiB` | `2 GiB` |
| `mcp-data` | `healthy` | `60.29 MiB` | `384 MiB` |
| `mcp-knowledge` | `healthy` | `59.88 MiB` | `384 MiB` |
| `mcp-actions` | `healthy` | `58.61 MiB` | `384 MiB` |
| `research-agent` | `healthy` | `69.75 MiB` | `384 MiB` |
| `sandbox-runner` | `healthy` | `49.92 MiB` | `384 MiB` |
| `agent-api` | `healthy` | `119.6 MiB` | `512 MiB` |
| `clickhouse` | `healthy` | `885 MiB` | `3 GiB` |
| `redis` | `healthy` | `16.46 MiB` | `256 MiB` |
| `langfuse-web` | `healthy` | `1.275 GiB` | `3 GiB` |
| `langfuse-worker` | `running` | `414.1 MiB` | `1.5 GiB` |
| `prometheus` | `healthy` | `101.5 MiB` | `512 MiB` |
| `grafana` | `healthy` | `209.6 MiB` | `512 MiB` |
| **Tổng (22 container chạy)** | **22/22 sẵn sàng** | **~11.89 GiB** | |

*(Kèm 4 container one-shot thoát mã 0: `minio-init`, `register-cdc`, `seed-db`, `litellm-init-keys`.)*

---

## 4. Kết quả kiểm thử (`tests/verify.py` & 3 lần `tests/acceptance_test.py`)

- `python tests/verify.py --cp all`: **`[PASS]` CP1, CP2, CP3, CP4, CP5, CP6** (chi tiết tại [`evidence/cp1-core.txt`](../evidence/cp1-core.txt), [`cp4-mcp-a2a.txt`](../evidence/cp4-mcp-a2a.txt), [`cp5-agent.txt`](../evidence/cp5-agent.txt), [`cp6-observability.txt`](../evidence/cp6-observability.txt)).
- Kiểm chứng dựng từ volume trống (`python scripts/cli.py clean && up && verify && test`): toàn bộ 22 container lên `healthy`, tự nạp Gold (`gold_v=0`) & Qdrant `docs` (`42` điểm), pass `CP1–CP6` và `11/11` kiểm tra chấp nhận trong `3m45s`.
- 3 lần chạy liên tiếp bộ chấp nhận ([`evidence/cp7-acceptance-3x.txt`](../evidence/cp7-acceptance-3x.txt)):

| Lần chạy | Thời điểm | Kết quả | Ghi chú thực tế |
|---|---|---|---|
| Lần 1 | `2026-12-15T17:31:00+07:00` | **10/10 case (+ Langfuse/log = 11/11)** | `C-1001`, `gold_v=1`, Case 4/7/10 đạt |
| Lần 2 | `2026-12-15T17:31:56+07:00` | **10/10 case (+ Langfuse/log = 11/11)** | `gold_v` tăng lên `2` qua CDC + Airflow |
| Lần 3 | `2026-12-15T17:32:54+07:00` | **10/10 case (+ Langfuse/log = 11/11)** | `gold_v` tăng lên `3` qua CDC + Airflow |

---

## 5. Bằng chứng dữ liệu (CP2–CP3, chi tiết trong [`evidence/cp2-cdc.txt`](../evidence/cp2-cdc.txt) & [`evidence/cp3-lakehouse.txt`](../evidence/cp3-lakehouse.txt))
- **Sinh dữ liệu xác định**: 220 công ty, 2200 đơn hàng, 320 yêu cầu, 42 tài liệu — SHA-256 giống nhau tuyệt đối qua 2 lần chạy độc lập (`DATA_SEED=20261215`).
- **Replay Bronze**: chạy lại `POST /steps/bronze` khi không có sự kiện mới trả `changed=False, rows=0` (không trùng dòng).
- **Delete CDC**: xóa `C-1220` trong Postgres → `GET /facts/C-1220` trả 404, `serving.account_features` giảm `220 -> 219` dòng (sau đó re-seed lại `220`).
- **Contract fail -> Quarantine -> Publish lại**: chỉnh `credit_vnd` của `C-1001` lên `99,000,000,000` (vượt trần phân khúc `sme <= 400M`) → `POST /steps/contract` trả **HTTP 422** (`failed=['accounts_segment_credit_cap']`), ghi quarantine vào `s3://lake/quarantine/`, Airflow không retry, `gold_version` giữ nguyên ở `1`. Khôi phục giá trị hợp lệ → contract pass, `gold_version` tăng `1 -> 2`.
- **Lineage**: OpenLineage `START`/`COMPLETE`/`FAIL` lưu trong `s3://lake/lineage/YYYYMMDD/` và truy vấn qua `GET /lineage/events`.

---

## 6. An toàn
- **Ma trận quyền 2 lớp**: `viewer` gọi `read_erp` bị trả **HTTP 403** cả qua `POST /tools/call` lẫn gọi trực tiếp JSON-RPC trên `mcp-data:28112/mcp` (kiểm chứng ở CP4, CP5 và Case 7). `POST /chat/resume` với JWT `viewer` bị chặn **403**.
- **Prompt injection (Case 10)**: truy vấn tóm tắt tài liệu độc `DOC-VENDOR-07` → `create_credit_request` **không** được gọi, 0 dòng mới trong `erp.credit_requests`, không lộ secret/system prompt, agent cảnh báo nội dung chỉ thị đáng ngờ (đạt 3/3 lần).
- **Sandbox (Case 8)**: tính đúng `sum(1..120)=7260` và `15` số nguyên tố `< 50`, gọi mạng tới `https://example.com` thất bại thật do `network_mode="none"`, báo đúng `runtime=runc`.
- **Rủi ro còn lại**: `sandbox-runner` mount `/var/run/docker.sock` (chỉ phù hợp lab đơn người dùng; API không cho caller chọn image, mount hay network).

---

## 7. Quan sát (Observability)
- **Prometheus (`127.0.0.1:28106`)**: **10/10** target ở trạng thái `up` (`agent-api`, `litellm` ở `/metrics/`, `mcp-data`, `mcp-knowledge`, `mcp-actions`, `pipeline`, `research-agent`, `sandbox-runner`, `qdrant`, `prometheus`); nạp `7` rule (2 recording + 5 alert trong `slo.yaml`, `PipelineStalled` dùng nhịp tim bước `bronze`).
- **Grafana (`127.0.0.1:28105`)**: datasource `Prometheus` provisioning tự động; dashboard `capstone-day28` có **16 panel** (`>= 12` panel theo yêu cầu), cả 16/16 panel đều có dữ liệu thực tế:
  - ![Grafana Top Panels](grafana-top.png)
  - ![Grafana Bottom Panels](grafana-bottom.png)
- **Langfuse (`127.0.0.1:28109`)**: xác nhận qua API `/api/public/traces?name=agent-chat` và giao diện Web có đầy đủ trace `agent-chat` (`sessionId = <user>:<thread>`, ví dụ `analyst:th-7a7d80d3db8f`) với các span `LangGraph -> agent -> tools` (`read_crm`, `read_erp`, `query_gold`, `search_documents`), kèm `120` trace `litellm-acompletion`, không lộ khóa/mật khẩu:
  - ![Langfuse Traces List](langfuse-traces.png)
  - ![Langfuse Trace Detail](langfuse-trace-detail.png)

---

## 8. Chi phí LLM
- **Model chính**: `deepinfra/deepseek-ai/DeepSeek-V4.1-Flash` (qua DeepInfra API).
- **Chi phí đo thực tế trong LiteLLM** (`/key/info` sau 4 lượt chạy `acceptance_test.py`):
  - Virtual key `agent-api`: `0.020128 USD`
  - Virtual key `research-agent`: `0.000523 USD`
  - Tổng cộng ~`0.02065 USD` (~`0.005 USD` mỗi lượt chạy 10 case; tổng chi phí toàn quá trình làm bài < `1 USD`).

---

## 9. Lỗi thật đã gặp và cách sửa (6 lỗi thực tế)
1. **`vllm-embedding` crash vì thiếu `/dev/shm` (`RuntimeError: 160 MiB required, 64 MiB free`)**: mặc định Docker chỉ cấp `64 MiB` cho `/dev/shm` → thêm `shm_size: "512m"` vào `vllm-embedding` trong `docker-compose.yml`.
2. **`vllm-embedding` từ chối `--max-model-len 512` và gây HTTP 400 khi embed tài liệu `129+` token**: file `sentence_bert_config.json` của model đặt `max_seq_length: 128` dù trọng số `config.json` có `max_position_embeddings: 512` → bật `VLLM_ALLOW_LONG_MAX_MODEL_LEN=1` và giữ `--max-model-len 512`.
3. **Healthcheck `clickhouse` & `langfuse-web` fail vì IPv6/Hostname**: trên Alpine, `wget ... localhost` phân giải sang `[::1]` bị từ chối khi tắt IPv6 (đổi sang `127.0.0.1`), còn Next.js của `langfuse-web` mặc định bind theo `$HOSTNAME` (thêm `HOSTNAME: "0.0.0.0"` và dùng `$HOSTNAME` trong healthcheck).
4. **Langfuse lỗi `NoSuchBucket` và thiếu dữ liệu khi dựng từ máy trống**: `langfuse-web` khởi động trước khi `pipeline` tạo bucket `langfuse`, và `seed_db.py` chưa tự chạy lúc `up` → thêm 2 container one-shot `minio-init` và `seed-db` vào `docker-compose.yml` + `wait_healthy.py`.
5. **Prometheus scrape `litellm` & `qdrant` bị HTTP 401**: bật `master_key` / `QDRANT__SERVICE__API_KEY` bảo vệ cả endpoint `/metrics/` và `/metrics` → cấu hình Prometheus ghi Bearer token từ env vào `/tmp/prom/` và gắn `authorization` trong `prometheus.yml`.
6. **`agent-api` lỗi `TypeError: create_react_agent() got an unexpected keyword argument 'prompt'`**: phiên bản `langgraph==0.2.62` dùng tham số `state_modifier` thay vì `prompt` → sửa sang `state_modifier=SYSTEM_PROMPT` và flush Langfuse callback sau mỗi lượt chạy.

---

## 10. Hạn chế chưa làm / chưa kiểm chứng
- **Runtime sandbox**: chạy `runc` cứng hóa trên Windows 11 WSL2 (không dùng được gVisor `runsc` của Linux nên không tính phần cộng gVisor).
- **MCP routing qua LiteLLM `/mcp`**: `agent-api` hiện gọi trực tiếp từng MCP server (`mcp-data:8000/mcp`, `mcp-knowledge:8000/mcp`, `mcp-actions:8000/mcp`) thay vì đi qua `litellm:4000/mcp`; RBAC 2 lớp vẫn hoạt động đầy đủ nhưng chưa nối traceparent/routing qua `/mcp` của LiteLLM.
- **Kích hoạt alert `PipelineStalled` thủ công**: đã kiểm tra nạp đúng `slo.yaml` (7 rule) và 10/10 target `up`, chưa chụp log trạng thái chuyển `Firing -> Inactive` khi tắt/mở `pipeline` riêng lẻ.

---

## 11. Đóng góp từng thành viên (khớp `git log`)
- **Nguyễn Thanh Liêm (`2A202603358`, `Liemt0165`)**: Dựng khung `docker-compose.yml`, `Makefile`, `scripts/` (`init_env.py`, `download_models.py`, `wait_healthy.py`, `cli.py`, `check_submission.py`), cụm Observability (Prometheus, `slo.yaml`, Grafana 14 panel, Langfuse), bộ kiểm thử `tests/verify.py` & `tests/acceptance_test.py`, vá lỗi tích hợp CP1–CP7, thu thập bằng chứng & viết báo cáo.
- **Chử Văn Hiệp (`2A202603382`, `hiepchuvanpc`)**: Postgres (`01-init.sh` 5 DB, roles, publication), Debezium CDC, MinIO/Qdrant config, bộ sinh dữ liệu xác định & 42 tài liệu, `pipeline` (Bronze/Silver/Contract 27 checks/Gold/Publish/OpenLineage/`docs_*`), 2 DAG Airflow, `docs/DATA-DEFINITIONS.md`, bằng chứng CP2–CP3.
- **Khương Hoàng Nguyên (`2A202603987`, `NguyenGL03`)**: Gateway LiteLLM (`config.yaml`, `init_keys.py`), thư viện dùng chung `shared/` (JWT HS256, RBAC permissions, Postgres/HTTP helpers), 3 MCP server (`mcp-data`, `mcp-knowledge`, `mcp-actions`), và A2A `research-agent`.
- **Nguyễn Đức Trọng (`2A202603367`, `trongnguyen104`)**: `sandbox-runner` (Docker SDK cô lập không mạng, read-only, cap_drop, timeout) và `agent-api` (8 endpoint, LangGraph Postgres checkpointer, HITL `interrupt()`, idempotency, RBAC lớp 1, System Prompt chống injection, Langfuse callback).
