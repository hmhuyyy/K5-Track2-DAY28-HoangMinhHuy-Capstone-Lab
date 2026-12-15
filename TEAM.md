# TEAM

| Họ tên | MSSV | GitHub | Vai chính | Vai phụ |
|---|---|---|---|---|
| Hoàng Minh Huy | _(bổ sung MSSV nếu cần)_ | `hmhuyyy` | Thực hiện độc lập (Solo): Platform, Data, Gateway/Tools, Agent, Observability, Tích hợp & Báo cáo | Toàn bộ các vai |

## Phân công (Solo)
- **Platform:** `docker-compose.yml` (22 container + `register-cdc`), mạng tách biệt (`core-net`, `agents-net`, `obs-net`, `sandbox-net`, `models`), `mem_limit`, `Makefile`, `scripts/init_env.py`, `scripts/up.py`, `scripts/download_models.py`.
- **Data:** `infra/postgres/init.sh`, bộ sinh dữ liệu xác định (`services/data_gen/`), Debezium CDC (`infra/debezium/register.sh`), Kafka KRaft, Lakehouse Pipeline 5 bước + RAG Docs (`services/pipeline/`), ODCS Data Contract 22 luật (`contracts/silver_contracts.yaml`), 2 Airflow DAGs (`infra/airflow/dags/`), Qdrant.
- **Gateway / Tools:** LiteLLM (`infra/litellm/config.yaml`), xác thực JWT HS256 & RBAC 2 lớp (`services/shared/`), 3 MCP server (`mcp-data`, `mcp-knowledge`, `mcp-actions`), A2A `research-agent`.
- **Agent & Sandbox:** `agent-api` (LangChain `create_agent`, LangGraph Postgres checkpointer, HITL `interrupt`/`Command(resume)`, idempotency, chống prompt injection, OpenTelemetry Langfuse + `traceparent`), `sandbox-runner` (`runsc` / `runc` cứng hóa).
- **Observability & Testing:** Prometheus (10 target + 5 luật SLO), Grafana (dashboard 14 panel), Langfuse v3, bộ kiểm chứng `scripts/verify.py`, 10 acceptance tests (`tests/test_acceptance.py`), unit test offline (`tests/unit/`), chaos/load test (`scripts/chaos_load.py`), báo cáo (`submission/REPORT.md`).
