from datetime import UTC, date, datetime
from typing import Any
from uuid import UUID

import httpx

from pit_research.calendars import map_to_next_exec_session
from pit_research.db.temporal import ensure_utc
from pit_research.ingestion.base import (
    IngestedFiling,
    IngestionResult,
    RawPayloadStore,
    TokenBucketRateLimiter,
)

SEC_SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik10}.json"


def _parse_sec_acceptance_timestamp(raw_ts: str | None) -> datetime | None:
    if not raw_ts or not isinstance(raw_ts, str):
        return None
    cleaned = raw_ts.strip()
    for fmt in ("%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.strptime(cleaned, fmt)
            return dt.replace(tzinfo=UTC)
        except ValueError:
            continue
    try:
        parsed = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
        return ensure_utc(parsed)
    except ValueError:
        return None


class SecEdgarWorker:
    def __init__(
        self,
        user_agent: str,
        payload_store: RawPayloadStore,
        rate_limit_rps: float = 8.0,
        timeout_seconds: float = 30.0,
        processing_version: str = "0.1.0",
        http_client: httpx.Client | None = None,
    ) -> None:
        if not user_agent or "@" not in user_agent:
            raise ValueError("SEC EDGAR requires a descriptive User-Agent containing a contact email.")
        self.user_agent = user_agent
        self.payload_store = payload_store
        self.rate_limiter = TokenBucketRateLimiter(rate_limit_rps)
        self.timeout_seconds = timeout_seconds
        self.processing_version = processing_version
        self._external_client = http_client

    def parse_submissions_payload(
        self,
        payload: dict[str, Any],
        entity_id: UUID,
        exchange: str,
        cik: str,
        raw_payload_ref: str,
        payload_sha256: str,
        target_forms: set[str] | None = None,
        since_date: date | None = None,
    ) -> tuple[list[IngestedFiling], list[str]]:
        allowed_forms = target_forms or {"8-K", "10-K", "10-Q", "25", "25-NSE"}
        recent = payload.get("filings", {}).get("recent", {})
        forms = recent.get("form", [])
        accessions = recent.get("accessionNumber", [])
        acceptance_dts = recent.get("acceptanceDateTime", [])
        report_dates = recent.get("reportDate", [])
        primary_docs = recent.get("primaryDocument", [])
        primary_descs = recent.get("primaryDocDescription", [])

        retrieved_at = datetime.now(UTC)
        cik_num = str(int(cik))
        filings: list[IngestedFiling] = []
        issues: list[str] = []

        for idx, form in enumerate(forms):
            if form not in allowed_forms:
                continue
            acc_no = accessions[idx] if idx < len(accessions) else None
            raw_acc_dt = acceptance_dts[idx] if idx < len(acceptance_dts) else None
            pub_utc = _parse_sec_acceptance_timestamp(raw_acc_dt)
            if not acc_no or pub_utc is None:
                issues.append(
                    f"Rejected SEC filing at index {idx} (form={form}, acc={acc_no}): "
                    "missing/invalid acceptanceDateTime."
                )
                continue
            if since_date is not None and pub_utc.date() < since_date:
                continue

            period_end: date | None = None
            raw_report_date = report_dates[idx] if idx < len(report_dates) else None
            if isinstance(raw_report_date, str) and raw_report_date.strip():
                try:
                    period_end = date.fromisoformat(raw_report_date.strip())
                except ValueError:
                    period_end = None

            exec_map = map_to_next_exec_session(exchange, pub_utc)
            doc_name = primary_docs[idx] if idx < len(primary_docs) else ""
            acc_clean = acc_no.replace("-", "")
            source_url = (
                f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_clean}/{doc_name}" if doc_name else None
            )
            headline = primary_descs[idx] if idx < len(primary_descs) and primary_descs[idx] else f"SEC Form {form}"

            filings.append(
                IngestedFiling(
                    entity_id=entity_id,
                    market="US",
                    exchange=exchange,
                    filing_type=form,
                    accession_number=acc_no,
                    headline=headline,
                    reporting_period_end=period_end,
                    source_published_at=pub_utc,
                    source_timezone="America/New_York",
                    published_at_utc=pub_utc,
                    next_exec_session_open_utc=exec_map.next_exec_session_open_utc,
                    next_exec_session_date=exec_map.next_exec_session_date,
                    calendar_version=exec_map.calendar_version,
                    calendar_session_id=exec_map.session_id,
                    source_provider="sec_edgar",
                    source_record_id=acc_no,
                    source_url=source_url,
                    retrieved_at=retrieved_at,
                    raw_payload_reference=raw_payload_ref,
                    payload_sha256=payload_sha256,
                    processing_version=self.processing_version,
                    ingestion_status="VERIFIED",
                )
            )
        return filings, issues

    def fetch_company_filings(
        self,
        entity_id: UUID,
        cik: str,
        exchange: str,
        target_forms: set[str] | None = None,
        since_date: date | None = None,
    ) -> tuple[list[IngestedFiling], IngestionResult]:
        cik10 = cik.strip().zfill(10)
        url = SEC_SUBMISSIONS_URL.format(cik10=cik10)
        headers = {
            "User-Agent": self.user_agent,
            "Accept": "application/json",
        }
        self.rate_limiter.acquire()
        client = self._external_client or httpx.Client(timeout=self.timeout_seconds, headers=headers)
        close_client = self._external_client is None
        try:
            resp = client.get(url, headers=headers)
            if resp.status_code in (403, 429):
                return [], IngestionResult(
                    provider="sec_edgar",
                    status="BLOCKED",
                    issues=[f"SEC EDGAR returned HTTP {resp.status_code} for CIK {cik10}."],
                )
            resp.raise_for_status()
            payload = resp.json()
            raw_ref, sha = self.payload_store.save_json("sec_edgar", f"submissions_{cik10}", payload)
            filings, issues = self.parse_submissions_payload(
                payload=payload,
                entity_id=entity_id,
                exchange=exchange,
                cik=cik10,
                raw_payload_ref=raw_ref,
                payload_sha256=sha,
                target_forms=target_forms,
                since_date=since_date,
            )
            return filings, IngestionResult(
                provider="sec_edgar",
                status="PARTIAL" if issues else "OK",
                filings_ingested=len(filings),
                issues=issues,
            )
        except Exception as exc:
            return [], IngestionResult(
                provider="sec_edgar",
                status="FAILED",
                issues=[f"SEC EDGAR fetch error for CIK {cik10}: {exc}"],
            )
        finally:
            if close_client:
                client.close()
