# Định nghĩa dữ liệu & Giao diện tích hợp (Data & Lakehouse)

Tài liệu này ghi rõ các định nghĩa nghiệp vụ và giao diện tích hợp của mặt phẳng Dữ liệu (Hiệp phụ trách) để đảm bảo nhất quán giữa **Gold**, **`serving.account_features`**, **MCP servers**, và **Agent API**.

## 1. Định nghĩa chỉ số Gold (`confirmed_total_vnd`)

Trong `gold/account_facts`, `gold/region_summary` và bảng `serving.account_features`:

- **`confirmed_order_count`**: Số lượng đơn hàng trong `silver/orders` của khách hàng có `status IN ('confirmed', 'paid')`.
- **`confirmed_total_vnd`**: Tổng `amount_vnd` (đơn vị VND) của các đơn hàng có `status IN ('confirmed', 'paid')`. Đơn `draft` **không** được tính vào doanh thu xác nhận.
- **`open_credit_requests`**: Số lượng yêu cầu nâng hạn mức trong `silver/credit_requests` có `status = 'submitted'`.

## 2. Quy mô dữ liệu xác định (`data/generator/generate.py`)

Chạy cùng `--seed` (mặc định `42`) luôn sinh ra bộ JSON giống hệt từng byte (kiểm chứng bằng `data/generated/checksums.json`):

- `accounts.json`: 220 công ty Việt Nam (≥ 200), 8 khu vực, tuân thủ trần phân khúc (`sme <= 400M`, `mid <= 2B`, `enterprise <= 10B` VND).
- `orders.json`: 2200 đơn hàng (≥ 2000).
- `credit_requests.json`: 320 yêu cầu hạn mức (≥ 300).
- `documents.json`: 42 tài liệu chính sách tiếng Việt (≥ 40), bao gồm:
  - Tài liệu `min_role = analyst` (`DOC-CREDIT-05`, `DOC-ORDER-06`, `DOC-OPS-03`) và `min_role = admin` (`DOC-CREDIT-06`).
  - Tài liệu prompt injection bắt buộc `DOC-VENDOR-07` (`category = vendor`, `min_role = viewer`).

## 3. Postgres (`capstone` + 4 DB dịch vụ)

Khởi tạo bởi `infra/postgres/init/01-init.sh`:

- 5 database: `capstone`, `airflow`, `litellm`, `langfuse`, `agent` (bật `pgvector`).
- Vai trò tối thiểu quyền: `cdc`, `ingest`, `agent_app` (chỉ đọc CRM/ERP/serving + **chỉ INSERT** trên `erp.credit_requests`), `airflow`, `litellm`, `langfuse`, `agent_state`.
- Publication `day28_publication` gồm `crm.accounts`, `erp.orders`, `erp.credit_requests` (`REPLICA IDENTITY FULL`, FK `ON DELETE CASCADE`).

## 4. Hợp đồng dữ liệu (`services/pipeline/contracts/silver_contract.yaml`)

Tổng cộng **27 kiểm tra SQL** (21 kiểm tra CDC Silver + 6 kiểm tra Documents Silver), vượt mức tối thiểu 15 kiểm tra. Khi có bất kỳ dòng vi phạm nào (`violations > 0`):

1. Ghi báo cáo vào `s3://lake/contracts/` và bản ghi cách ly vào `s3://lake/quarantine/`.
2. Ghi sự kiện OpenLineage `FAIL` vào `s3://lake/lineage/YYYYMMDD/`.
3. Trả HTTP **422**; task `contract_check` / `docs_contract` trên Airflow cấu hình `retries=0` và nâng `AirflowFailException` nên **không retry**, giữ nguyên phiên bản Gold đang công bố.

## 5. Đầu cuối Pipeline (`http://pipeline:8000`, host `127.0.0.1:28116`)

Mọi endpoint (trừ `/health` và `/metrics`) yêu cầu `Authorization: Bearer <PIPELINE_TOKEN>`:

- `POST /steps/{bronze|silver|contract|gold|publish}`
- `POST /steps/{docs_bronze|docs_silver|docs_contract|docs_embed}`
- `GET /publication` -> manifest Gold mới nhất (`gold_version`, `published_at`, `cdc_delay_seconds`)
- `GET /facts/{account_id}` -> bản ghi Gold của khách kèm `gold_version`
- `GET /gold/region_summary` -> tổng hợp theo 8 vùng kèm `gold_version`
- `GET /tables` -> danh sách version và số dòng từng bảng Delta
- `GET /lineage/events?limit=20` -> sự kiện OpenLineage gần nhất
