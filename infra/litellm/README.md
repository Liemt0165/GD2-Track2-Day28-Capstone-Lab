# Tích hợp Gateway, MCP và A2A

`scripts/init_env.py` tạo bốn giá trị virtual key trong `.env`. Service
`litellm-init-keys` đăng ký các giá trị đó sau khi LiteLLM sẵn sàng. Khai báo
`LLM_MODEL` theo cú pháp LiteLLM, ví dụ `openrouter/<model>`, và `LLM_API_KEY`
trong `.llm.env`. `make models` tải model 384 chiều dùng chung cho pipeline và
`mcp-knowledge`.

## Agent API

- Dùng `shared.jwt.issue(sub, role, ttl)` và `shared.jwt.verify(token)` với
  `JWT_SECRET`, cùng `shared.permissions.TOOL_ROLES` cho RBAC lớp 1. Dockerfile
  có thể sao chép `shared` bằng named build context như các service MCP.
- Gọi `http://litellm:4000/mcp` qua MCP Streamable HTTP với
  `x-litellm-api-key: Bearer <LITELLM_AGENT_KEY>` và ba header
  `x-mcp-mcp_data-authorization`, `x-mcp-mcp_knowledge-authorization`,
  `x-mcp-mcp_actions-authorization`, mỗi header có giá trị `Bearer <JWT>`.
  Tên tool từ gateway có tiền tố alias, ví dụ `mcp_data-read_crm`.
- Gửi `message/send` đến `POST http://research-agent:8000/` với
  `Authorization: Bearer <A2A_TOKEN>`. Gửi một user message chứa text part.
  Tác vụ trả hai artifact có tên `answer` (text part) và `sources` (data part
  với mảng `doc_ids`). `GET /.well-known/agent-card.json` công khai.
- Giữ nguyên `idempotency_key` khi retry cùng tài khoản, số tiền và lý do.
  Gọi tool ghi sau khi bước duyệt của agent hoàn tất.

## Data và pipeline

- `agent_app` cần quyền đọc các bảng CRM/ERP và quyền INSERT vào
  `erp.credit_requests`. Khóa unique trên `idempotency_key` bảo đảm gọi lặp
  đồng thời chỉ tạo một yêu cầu.
- Hai endpoint `GET /facts/{account_id}` và `GET /gold/region_summary`
  cần trả object có trường `gold_version` của chính dữ liệu đã đọc.
- Qdrant collection `docs` dùng 384 chiều, cosine và payload
  `doc_id`, `title`, `category`, `min_role`, `content`. Danh tính A2A
  `research` dùng phạm vi tài liệu `viewer`. Để demo A2A hỏi trần hạn mức,
  tài liệu chứa trần theo phân khúc cần khả dụng ở phạm vi đó.
