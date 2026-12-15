# Báo cáo nhóm · Capstone Day 28 (vin-day28)

> Nhóm 4 người: **Liêm (Nhóm trưởng)**, **Hiệp**, **Nguyên**, **Trọng**

## 1. Tổng quan
- Sơ đồ kiến trúc theo 4 mặt phẳng (Dữ liệu, Agent, Quan sát, Hạ tầng) trong [`docs/ARCHITECTURE.md`](../docs/ARCHITECTURE.md).
- Khác biệt so với đặc tả & lý do:
  - _(điền: ví dụ định nghĩa `confirmed_total_vnd`, thay đổi cấu hình nếu có)_

## 2. Môi trường chạy thật
- Máy chạy tích hợp: _(điền CPU / RAM tổng)_
- RAM / CPU cấp cho Docker: _(điền)_
- Hệ điều hành & kiến trúc CPU: _(điền Windows/macOS/Linux, x86_64/arm64)_
- Runtime sandbox: _(điền `runc` cứng hóa với `network none`, `read_only`, `cap_drop=ALL`, `no-new-privileges`, `user 65534`, `tmpfs /tmp noexec`, `pids_limit`, `mem_limit`; hoặc `runsc` trên Linux)_

## 3. Bảng service (đo bằng `docker stats --no-stream`)

| Service | Trạng thái | RAM thực đo (`docker stats`) | Giới hạn (`mem_limit`) |
|---|---|---|---|
| postgres | _(điền)_ | | 1 GiB |
| minio | | | 800 MiB |
| qdrant | | | 1 GiB |
| kafka | | | 1.2 GiB |
| connect | | | 1.3 GiB |
| airflow | | | 1.8 GiB |
| airflow-scheduler | | | 1.8 GiB |
| pipeline | | | 2 GiB |
| vllm-embedding | | | 5 GiB |
| litellm | | | 2 GiB |
| mcp-data | | | 384 MiB |
| mcp-knowledge | | | 384 MiB |
| mcp-actions | | | 384 MiB |
| research-agent | | | 384 MiB |
| sandbox-runner | | | 384 MiB |
| agent-api | | | 512 MiB |
| clickhouse | | | 3 GiB |
| redis | | | 256 MiB |
| langfuse-web | | | 3 GiB |
| langfuse-worker | | | 1.5 GiB |
| prometheus | | | 512 MiB |
| grafana | | | 512 MiB |

## 4. Kết quả kiểm thử (`make test` 3 lần liên tiếp)

| Lần chạy | Thời điểm | Kết quả | Ghi chú / Thread ID tiêu biểu |
|---|---|---|---|
| Lần 1 | _(điền)_ | /10 | |
| Lần 2 | _(điền)_ | /10 | |
| Lần 3 | _(điền)_ | /10 | |

## 5. Bằng chứng dữ liệu (CP2–CP3)
- **Replay Bronze**: _(điền số dòng trước/sau khi chạy lại)_
- **Delete CDC**: _(điền bằng chứng xóa 1 khách -> biến mất khỏi Silver/Gold)_
- **Contract fail -> Quarantine -> Publish lại**: _(điền `gold_version` giữ nguyên khi 422, và tăng sau khi sửa)_
- **Lineage**: _(điền đường dẫn/mẫu sự kiện OpenLineage)_

## 6. An toàn
- **Ma trận quyền**: _(điền kết quả kiểm `viewer` vs `analyst` ở cả `agent-api` và MCP)_
- **Prompt injection**: _(điền kết quả thử tài liệu độc `DOC-VENDOR-07`)_
- **Sandbox**: _(điền thử nghiệm gọi mạng/ghi file và runtime thực tế)_
- **Rủi ro còn lại**: `sandbox-runner` mount `/var/run/docker.sock` (chỉ phù hợp lab đơn người dùng; đã khóa không cho caller chọn image/mount/network).

## 7. Quan sát (Observability)
- **SLO & Alert đã thử kích hoạt**: _(điền kết quả tắt `pipeline` -> `PipelineStalled`/`ScrapeDown` bắn rồi tắt khi bật lại)_
- **Grafana (>= 12 panel)**: _(đính kèm ảnh trong `evidence/` hoặc `submission/`)_
- **Langfuse trace**: _(đính kèm ảnh trace `agent-chat` kèm span tool và trace LiteLLM)_

## 8. Chi phí LLM
- Nhà cung cấp & model (`LLM_MODEL`): _(điền)_
- Tổng chi phí toàn bộ quá trình: _(điền USD)_

## 9. Lỗi thật đã gặp và cách sửa (ít nhất 5)
1. _(Liêm)_ ...
2. _(Hiệp)_ ...
3. _(Nguyên)_ ...
4. _(Trọng)_ ...
5. _(Nhóm)_ ...

## 10. Hạn chế chưa làm / chưa kiểm chứng
- _(điền trung thực)_

## 11. Đóng góp từng thành viên (khớp `git log`)
- **Liêm (Nhóm trưởng)**: Platform (`docker-compose.yml`, `Makefile`, `scripts/`), Prometheus/Grafana/Langfuse, `tests/verify.py`, `tests/acceptance_test.py`, điều phối CP7 & báo cáo.
- **Hiệp**: Data & Lakehouse (Postgres, bộ sinh dữ liệu & tài liệu, Kafka/Debezium, `pipeline`, Airflow, Qdrant).
- **Nguyên**: Gateway, MCP & A2A (`vllm-embedding`, LiteLLM, JWT dùng chung, 3 MCP server, `research-agent`).
- **Trọng**: Agent API & Sandbox (`agent-api`, checkpointer, HITL, System Prompt, `sandbox-runner`).
