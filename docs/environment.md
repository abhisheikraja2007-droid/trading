# Environment Configuration

Copy `.env.example` to `.env` and populate the required settings:

| Variable | Description | Default / Example |
| :--- | :--- | :--- |
| `DATABASE_URL` | PostgreSQL + TimescaleDB connection string (`psycopg` v3 driver) | `postgresql+psycopg://postgres:postgres@localhost:5432/pit_research` |
| `TEST_DATABASE_URL` | Dedicated PostgreSQL + TimescaleDB URL for integration tests | `postgresql+psycopg://postgres:postgres@localhost:5432/pit_research_test` |
| `SEC_USER_AGENT` | Required SEC EDGAR contact `User-Agent` header | `PiTResearchPlatform/0.1 (research@example.com)` |
| `SEC_RATE_LIMIT_RPS` | Maximum SEC EDGAR requests per second (`<= 10.0`) | `8.0` |
| `RAW_PAYLOAD_DIR` | Directory for immutable SHA-256 raw payload archives | `data/raw` |
| `YAHOO_FALLBACK_ENABLED` | Enable `yfinance` OHLCV & corporate-action fallback | `true` |
| `HTTP_TIMEOUT_SECONDS` | HTTP client timeout in seconds | `30.0` |
| `API_HOST` / `API_PORT` | FastAPI dashboard host and port | `127.0.0.1` / `8000` |

## Bootstrap Commands

```bash
uv sync
uv run pit db-migrate
uv run pit sync-calendars
uv run pit seed-universe
uv run pit ingest-us
uv run pit ingest-in
uv run pit verify-dq
uv run pit serve
```
