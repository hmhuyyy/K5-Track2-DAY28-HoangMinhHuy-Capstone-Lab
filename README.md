# Capstone Day 28 · Trợ lý dữ liệu nội bộ (`vin-day28`)

Nền tảng **Trợ lý dữ liệu nội bộ** cho nhà phân phối thiết bị văn phòng chạy trọn gói bằng **Docker Compose (22 container chạy thường trực + 1 container chạy một lần `register-cdc`)**, thực hiện độc lập bởi **Hoàng Minh Huy (`hmhuyyy`)** (xem [TEAM.md](TEAM.md)).

![Tổng quan kiến trúc](assets/diagrams/overview.png)

## Chạy từ máy trống (<= 10 lệnh)

```bash
# 1. Clone repo và vào thư mục dự án
git clone https://github.com/hmhuyyy/K5-Track2-DAY28-HoangMinhHuy-Capstone-Lab.git
cd K5-Track2-DAY28-HoangMinhHuy-Capstone-Lab

# 2. Cài công cụ Python phía host cho script điều phối & kiểm thử
pip install httpx pytest pyyaml huggingface_hub

# 3. Tạo file .llm.env chứa API key mô hình (KHÔNG commit, đặt quyền 600)
printf "LLM_API_KEY=<YOUR_API_KEY>\nLLM_MODEL=openrouter/anthropic/claude-haiku-4.5\n" > .llm.env
chmod 600 .llm.env

# 4. Tải mô hình embedding đa ngôn ngữ 384 chiều vào ./models (chỉ làm 1 lần)
make models

# 5. Dựng toàn bộ 22 container + seed dữ liệu + đăng ký CDC + tạo virtual key + publish Gold & Qdrant
#    (Nếu laptop 16 GiB bị thiếu RAM với vLLM CPU, dùng `make up-tei` để chạy TEI CPU ~500 MiB)
make up

# 6. Kiểm tra trạng thái container, RAM và phiên bản Gold
make status

# 7. Kiểm chứng từng checkpoint CP1–CP6 (xuất bằng chứng sạch vào evidence/)
make verify

# 8. Chạy bộ 10 test chấp nhận (chạy 3 lần liên tiếp để kiểm độ ổn định)
make test

# 9. (Điểm cộng) Chạy kịch bản load & chaos test
make chaos

# 10. Dừng hệ thống
make stop
```

> **Trên Windows không có `make`:** Có thể gọi trực tiếp bằng Python (`python scripts/download_models.py`, `python scripts/up.py`, `python scripts/status.py`, `python scripts/verify.py`, `python -m pytest tests/test_acceptance.py -v -s`, `python -m pytest tests/unit -v`).

## Bảng dịch vụ và cổng (chỉ bind `127.0.0.1`)

| Dịch vụ | Cổng host (`127.0.0.1`) | Vai trò |
|---|---|---|
| `agent-api` | `28101` | FastAPI + LangChain `create_agent` + LangGraph Postgres checkpointer + HITL + OTel Langfuse |
| `airflow-webserver` | `28102` | Điều phối 2 DAG: `day28_cdc_lakehouse` (1 phút) & `day28_docs_qdrant` (10 phút) |
| `minio` | `28103` (S3) / `28104` (UI) | Lakehouse Delta (`lake`), `artifacts`, Langfuse S3 (`langfuse`) |
| `grafana` | `28105` | Dashboard SLO 14 panel (auto-provisioned) |
| `prometheus` | `28106` | Scrape 10 target + 5 luật cảnh báo SLO (`slo.yaml`) |
| `qdrant` | `28107` | Vector DB collection `docs` (384 chiều, bảo vệ `api-key`, lọc `min_role` trong query) |
| `litellm` | `28108` | Cổng AI: alias `llm`, alias `embed`, `/mcp` proxy chuyển tiếp JWT, virtual key có ngân sách |
| `langfuse-web` | `28109` | Giao diện trace Langfuse v3 (headless init, nối trace `traceparent` với LiteLLM) |
| `research-agent` | `28111` | A2A SDK server (`/.well-known/agent-card.json` công khai, `POST /` bảo vệ `A2A_TOKEN`) |
| `mcp-data` | `28112` | Streamable HTTP MCP: `describe_dataset`, `read_crm`, `read_erp`, `query_gold`, `get_lineage` |
| `mcp-knowledge` | `28113` | Streamable HTTP MCP: `search_documents`, `get_document` |
| `mcp-actions` | `28114` | Streamable HTTP MCP: `create_credit_request` (idempotent `R-<số>`, <= 5 tỷ VND) |
| `connect` | `28115` | Debezium PostgreSQL CDC Connector (`day28-pg-cdc` -> topic `vin.*`) |
| `pipeline` | `28116` | Lakehouse 5 bước (DuckDB + Delta Lake + ODCS 22 luật + OpenLineage) & RAG docs sync |
| Nội bộ (không publish) | — | `postgres`, `kafka`, `register-cdc` (one-shot), `airflow-scheduler`, `vllm-embedding` (mạng `models` nội bộ), `sandbox-runner` (mạng `sandbox-net` nội bộ), `clickhouse`, `redis`, `langfuse-worker` |

## Định nghĩa & Điểm nhấn triển khai

- **Doanh thu xác nhận (`confirmed_total_vnd`):** Tổng `amount_vnd` của các đơn có `status IN ('confirmed', 'paid')` (nhất quán Gold, `serving.account_features`, `describe_dataset`, và Agent — ghi rõ trong [docs/DATA-SPEC.md](docs/DATA-SPEC.md)).
- **Phân quyền 2 lớp:** Cả `agent-api` lẫn từng MCP server độc lập xác thực JWT HS256 (`iss="vin-day28"`) từ HTTP header `Authorization` và kiểm tra ma trận quyền.
- **Điểm cộng đã tích hợp:**
  1. **Trace correlation (`traceparent`):** `agent-api` phát span OpenTelemetry tới Langfuse v3 và gắn W3C `traceparent` sang LiteLLM (`langfuse_otel`).
  2. **Tự động phát hiện gVisor (`runsc`):** `sandbox-runner` tự dùng `runsc` nếu host Linux hỗ trợ, tự fallback sang `runc` cứng hóa đầy đủ trên Windows/macOS.
  3. **Profile chạy LLM cục bộ (Qwen):** Hỗ trợ qua `docker-compose.local-llm.yml` (`--profile local-llm`).
  4. **Load & Chaos test:** `scripts/chaos_load.py` (`make chaos`).

## Tài liệu tham chiếu
- Đặc tả: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/SERVICES.md](docs/SERVICES.md), [docs/DATA-SPEC.md](docs/DATA-SPEC.md), [docs/API-SPEC.md](docs/API-SPEC.md)
- Chặng kiểm chứng & Chấm điểm: [guides/PHASES.md](guides/PHASES.md), [tests/ACCEPTANCE.md](tests/ACCEPTANCE.md), [RUBRIC.md](RUBRIC.md), [SUBMISSION.md](SUBMISSION.md)
- Thành viên & Báo cáo: [TEAM.md](TEAM.md), [submission/REPORT.md](submission/REPORT.md)
