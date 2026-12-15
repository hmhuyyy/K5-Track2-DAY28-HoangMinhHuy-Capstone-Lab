# Báo cáo Capstone Day 28 · Trợ lý dữ liệu nội bộ (`vin-day28`)

> **Trạng thái báo cáo:** Mã nguồn, cấu hình 22 container, bộ kiểm chứng (`CP1–CP6`), bộ 10 acceptance test, kịch bản chaos/load và unit test offline đã được xây dựng hoàn chỉnh. Các mục có nhãn `[CHỜ CHẠY DOCKER THẬT]` sẽ được cập nhật bằng số đo thật sau khi bật Docker Desktop, cung cấp `.llm.env` và chạy `make up && make verify && make test` (3 lần) + `make chaos`.

## 1. Tổng quan kiến trúc & khác biệt so với đặc tả
- **Kiến trúc triển khai:** Đầy đủ 4 mặt phẳng với 22 container chạy thường trực + 1 container chạy một lần `register-cdc` (thoát mã 0), compose project `vin-day28`, toàn bộ cổng host bind `127.0.0.1:28101–28116`, tách 5 mạng Docker (`core-net`, `agents-net`, `obs-net`, `sandbox-net` internal, `models` internal).
- **Định nghĩa `confirmed_total_vnd`:** Tổng `amount_vnd` của các đơn có `status IN ('confirmed', 'paid')`, nhất quán giữa Gold (`account_facts`, `region_summary`), `serving.account_features`, `describe_dataset` và câu trả lời của Agent.
- **Lựa chọn embedding cho máy 16 GiB:** `docker-compose.yml` mặc định dùng `vllm/vllm-openai-cpu:v0.35.0` đúng đặc tả; đồng thời cung cấp `docker-compose.tei.yml` (`make up-tei`, HuggingFace TEI CPU ~500 MiB RAM, giữ nguyên alias `embed`, 384 chiều, mạng nội bộ `models`, mount `./models:ro`) để phòng OOM trên laptop 16 GiB RAM (theo cho phép tại `docs/SERVICES.md`).
- **Điểm cộng tích hợp:**
  - Nối trace `agent-api` ↔ LiteLLM trong Langfuse v3 qua OpenTelemetry OTLP và header W3C `traceparent`.
  - `sandbox-runner` tự động nhận diện `runsc` (gVisor) trên Linux và fallback sang `runc` cứng hóa đầy đủ trên Windows Docker Desktop.
  - Kịch bản load & chaos test (`scripts/chaos_load.py`).
  - Compose override cho profile Qwen cục bộ (`docker-compose.local-llm.yml`).

## 2. Môi trường chạy thật
- **Hệ điều hành:** Windows (Docker Desktop, WSL2 backend)
- **Phần cứng host:** 15.69 GiB RAM tổng, 12 CPU logic, 86.9 GiB ổ đĩa trống, không GPU NVIDIA
- **Cấu hình Docker Desktop:** `[CHỜ CHẠY DOCKER THẬT: ghi RAM/CPU cấp cho Docker Desktop từ docker info]`
- **Sandbox runtime:** `runc` cứng hóa đầy đủ trên Windows Docker Desktop (`network_mode=none`, `read_only=true`, `cap_drop=ALL`, `no-new-privileges:true`, `user=65534:65534`, `pids_limit=64`, `mem_limit=memswap_limit=128m`, `nano_cpus=500000000`, `tmpfs /tmp noexec,nosuid,size=32m`, timeout 10s, luôn xóa container sau chạy). Khi chấm trên Linux có cài `runsc`, service tự động sử dụng gVisor `runsc`.

## 3. Bảng service & RAM thực đo (`docker stats`)
`[CHỜ CHẠY DOCKER THẬT: chạy make status và dán bảng 22 container Healthy + RAM đo thực tế]`

## 4. Kết quả kiểm thử (`make test` × 3 lần)
- **Unit & Integration test offline (`pytest tests/unit -v`):** Đã kiểm chứng toàn bộ auth/RBAC 2 lớp, generator xác định, Lakehouse Delta/DuckDB (replay, delete, contract 422 + quarantine, Gold version), sandbox hardening và cấu hình hạ tầng.
- **Acceptance test E2E (`make test` 3 lần liên tiếp):** `[CHỜ CHẠY DOCKER THẬT + .llm.env: điền bảng 3 lần chạy với số case đạt/10, thời gian, run ID và file log trong evidence/]`

## 5. Bằng chứng dữ liệu (CDC, Replay, Delete, Contract/Quarantine, Lineage)
- **Tập dữ liệu xác định (`DATA_SEED=20260428`):** 200 công ty Việt Nam trên 8 vùng, 2.000 đơn hàng, 300 yêu cầu hạn mức, 45 tài liệu chính sách (gồm tài liệu `min_role=analyst`, `admin` và tài liệu thử prompt injection `DOC-VENDOR-07`).
- **Contract ODCS (`contracts/silver_contracts.yaml`):** 22 luật SQL trên Silver + 6 luật trên `silver_documents`.
- **Kết quả kiểm thử trực tiếp trên Docker (`evidence/cp2-cdc.txt`, `evidence/cp3-lakehouse.txt`):** `[CHỜ CHẠY DOCKER THẬT: chạy make verify và tóm tắt kết quả replay, delete, contract 422 -> Gold giữ nguyên -> phục hồi publish, OpenLineage]`

## 6. An toàn & Rủi ro còn lại
- **Phân quyền 2 lớp:** Kiểm tra JWT HS256 (từ chối `alg=none`, bắt buộc `iss="vin-day28"`, `exp`, `sub`, `role`) tại cả `agent-api` (Layer 1) và từng MCP server từ HTTP header `Authorization` (Layer 2). Qdrant lọc `min_role` trực tiếp bằng `Filter(must=[...])`.
- **Chống Prompt Injection:** `DOC-VENDOR-07` được xử lý như dữ liệu thụ động; kiểm thử đảm bảo không gọi `create_credit_request`, không ghi ERP, không rò rỉ bí mật và cảnh báo người dùng.
- **Sandbox & Rủi ro còn lại:**
  - `sandbox-runner` mount `/var/run/docker.sock` để khởi tạo container tạm — rủi ro đã biết theo `TROUBLESHOOTING.md` (chỉ phù hợp lab đơn người dùng; đã giảm thiểu bằng việc tách `sandbox-runner` trong mạng nội bộ `sandbox-net`, bảo vệ bearer `SANDBOX_TOKEN` và không cho caller chọn image/mount/mạng).
  - Trên Windows Docker Desktop không có nhân gVisor (`runsc`), sử dụng `runc` cứng hóa đầy đủ thay thế.
- **Bằng chứng thực chạy (`evidence/cp4-gateway-mcp-a2a.txt`):** `[CHỜ CHẠY DOCKER THẬT]`

## 7. Quan sát (Prometheus, SLO, Grafana, Langfuse)
- **Prometheus:** 10 target (chú ý LiteLLM scrape `/metrics/` tránh 307; Qdrant dùng credentials file `.work/prometheus/qdrant_api_key`), 5 luật cảnh báo SLO (`AgentAvailabilityLow`, `AgentLatencyHigh`, `PipelineStalled` dùng nhịp tim bronze tránh báo giả khi nhàn rỗi, `PipelineErrors`, `ScrapeDown`).
- **Grafana:** Tự động provision datasource Prometheus và dashboard 14 panel (`vin-day28-overview`).
- **Langfuse v3:** Tự động khởi tạo headless, trace `agent-chat` kèm `sessionId = <sub>:<thread_id>`, span `CHAT` và từng `TOOL:*`, nối với LiteLLM qua `traceparent`.
- **Bằng chứng & ảnh chụp (`evidence/cp6-observability.txt`, `submission/grafana.png`, `submission/langfuse.png`):** `[CHỜ CHẠY DOCKER THẬT]`

## 8. Chi phí LLM
`[CHỜ CHẠY DOCKER THẬT: ghi tên nhà cung cấp/model trong .llm.env, tổng token và tổng chi phí USD từ LiteLLM / nhà cung cấp]`

## 9. Lỗi thật đã gặp và cách sửa
1. **Mount `./data:/app/data:ro` chặn `seed.py` ghi `documents.json`:** Đã phát hiện khi rà soát `docker-compose.yml` và sửa thành `./data:/app/data` (read-write) để `make up` sinh và đồng bộ tài liệu chính sách sạch từ máy trống.
2. **Đường dẫn `/mcp/mcp` khi mount `FastMCP.streamable_http_app()`:** Khắc phục bằng cách đặt `streamable_http_path="/mcp"` và mount sub-app tại `"/"` sau các route `/health` và `/metrics`, đồng thời wire `mcp.session_manager.run()` vào `lifespan` của FastAPI để tránh lỗi `Task group is not initialized`.
3. **Delta Lake (`deltalake` / delta-rs) từ chối commit trên MinIO S3 nếu thiếu locking:** Khắc phục bằng `AWS_S3_ALLOW_UNSAFE_RENAME="true"` và `AWS_ALLOW_HTTP="true"` trong `storage_options`.
4. **Xóa khách hàng gây lỗi khóa ngoại khi kiểm tra Silver contract:** Khắc phục bằng `ON DELETE CASCADE` trên `erp.orders` và `erp.credit_requests` kèm `REPLICA IDENTITY FULL` để Debezium phát đủ sự kiện xóa `op='d'` + tombstone, giúp tầng Silver nhất quán.
5. **Line ending CRLF trên Windows làm lỗi script `.sh` trong container Linux:** Khắc phục bằng `.gitattributes` ép `eol=lf` cho `*.sh`, `Makefile`, `*.py`, `*.yml`, `*.yaml`.
6. `[CHỜ CHẠY DOCKER THẬT: bổ sung thêm các lỗi thực tế gặp khi dựng Docker Compose trên máy]`

## 10. Hạn chế chưa làm / chưa kiểm chứng
- Trên Windows Docker Desktop chưa chạy được gVisor `runsc` thật (chỉ chạy `runc` cứng hóa; code đã sẵn sàng nhận diện `runsc` trên Linux).
- `[CHỜ CHẠY DOCKER THẬT: cập nhật sau khi chạy đủ 22 container và bộ 10 acceptance tests]`

## 11. Đóng góp từng thành viên
- **Hoàng Minh Huy (`hmhuyyy` — Solo):** 100% thiết kế kiến trúc, mã nguồn, hạ tầng Docker Compose, kiểm thử và báo cáo (xem chi tiết `git log`).
