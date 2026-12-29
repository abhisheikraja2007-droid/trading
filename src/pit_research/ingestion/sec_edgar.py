import xml.etree.ElementTree as ET
from datetime import UTC, date, datetime
from typing import Any, Literal
from uuid import UUID

import httpx
from sqlalchemy.orm import Session

from pit_research.calendars import map_to_next_exec_session
from pit_research.db.temporal import ensure_utc
from pit_research.ingestion.base import (
    IngestedCorporateAction,
    IngestedFiling,
    IngestedOhlcvBar,
    IngestionResult,
    RawPayloadStore,
)
from pit_research.ingestion.contracts import (
    EntityTarget,
    FailureReason,
    FilingRecord,
    IngestionIssue,
    PriceProviderAdapter,
    ProviderFetchResult,
    WorkerStatus,
)
from pit_research.ingestion.market_prices import PriceProvider, YahooFinancePriceProvider
from pit_research.ingestion.retry import (
    ConfigurableRateLimiter,
    RetryableHttpError,
    RetryConfig,
    request_with_retry,
)

SEC_SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik10}.json"
SEC_SUBMISSIONS_ARCHIVE_URL = "https://data.sec.gov/submissions/{file_name}"
SEC_ARCHIVE_BASE_URL = "https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_clean}"
SEC_MAX_RATE_LIMIT_RPS = 8.0

REQUIRED_BASE_FORMS: frozenset[str] = frozenset({"10-K", "10-Q", "8-K", "4", "DEF 14A", "25", "25-NSE"})
DEFAULT_SEC_FORMS: frozenset[str] = frozenset(
    {
        "10-K",
        "10-K/A",
        "10-Q",
        "10-Q/A",
        "8-K",
        "8-K/A",
        "4",
        "4/A",
        "DEF 14A",
        "DEF 14A/A",
        "25",
        "25/A",
        "25-NSE",
        "25-NSE/A",
    }
)

SEC_API_EVALUATION: dict[str, Any] = {
    "selected_approach": "official_sec_edgar_rest_apis",
    "edgartools_installed": False,
    "endpoints": [
        "https://data.sec.gov/submissions/CIK{cik10}.json",
        "https://data.sec.gov/submissions/{archive_file_name}",
        "https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_clean}/FilingSummary.xml",
        "https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_clean}/index.json",
    ],
    "rationale": (
        "Official SEC EDGAR REST JSON APIs expose exact ISO-8601 UTC acceptanceDateTime, "
        "filingDate, reportDate, form, items, primaryDocument, XBRL flags, formerNames, "
        "and paginated filings.files[] archives back to 1994 without third-party wrappers."
    ),
}


def _normalize_cik10(cik: str) -> str:
    cleaned = cik.strip().upper()
    if cleaned.startswith("CIK"):
        cleaned = cleaned[3:]
    if not cleaned or not cleaned.isdigit() or len(cleaned) > 10:
        raise ValueError(f"Invalid SEC CIK: {cik!r}")
    return cleaned.zfill(10)


def _expand_target_forms(
    target_forms: set[str] | frozenset[str] | None,
    include_amendments: bool = True,
) -> set[str]:
    if target_forms is None:
        return set(DEFAULT_SEC_FORMS) if include_amendments else set(REQUIRED_BASE_FORMS)
    expanded: set[str] = set()
    for raw_form in target_forms:
        norm = raw_form.strip().upper()
        if not norm:
            continue
        expanded.add(norm)
        if include_amendments and not norm.endswith("/A"):
            expanded.add(f"{norm}/A")
    return expanded


def _parse_sec_acceptance_timestamp(raw_ts: Any) -> datetime | None:
    if not isinstance(raw_ts, str):
        return None
    cleaned = raw_ts.strip()
    if not cleaned or ("T" not in cleaned and " " not in cleaned and ":" not in cleaned):
        return None
    for fmt in ("%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.strptime(cleaned, fmt)
            return dt.replace(tzinfo=UTC)
        except ValueError:
            continue
    try:
        parsed = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return ensure_utc(parsed)
    except ValueError:
        return None


def _parse_optional_iso_date(raw_val: Any) -> date | None:
    if not isinstance(raw_val, str):
        return None
    cleaned = raw_val.strip()
    if not cleaned:
        return None
    try:
        return date.fromisoformat(cleaned[:10])
    except ValueError:
        return None


def _parse_optional_int(raw_val: Any) -> int | None:
    if raw_val is None or isinstance(raw_val, bool):
        return None
    try:
        return int(raw_val)
    except (TypeError, ValueError):
        return None


def _parse_filing_summary_xml(xml_bytes: bytes) -> dict[str, Any]:
    root = ET.fromstring(xml_bytes)
    reports: list[dict[str, str | None]] = []
    for rep in root.findall(".//Report")[:25]:
        reports.append(
            {
                "menu_category": rep.findtext("MenuCategory"),
                "short_name": rep.findtext("ShortName"),
                "html_file_name": rep.findtext("HtmlFileName"),
                "role": rep.findtext("Role"),
            }
        )
    all_reports = root.findall(".//Report")
    return {
        "version": root.findtext("Version"),
        "report_format": root.findtext("ReportFormat"),
        "context_count": _parse_optional_int(root.findtext("ContextCount")),
        "element_count": _parse_optional_int(root.findtext("ElementCount")),
        "entity_count": _parse_optional_int(root.findtext("EntityCount")),
        "report_count": len(all_reports),
        "reports_sample": reports,
    }


def _should_fetch_archive_file(
    file_meta: dict[str, Any],
    since_date: date | None,
    end_date: date | None,
) -> bool:
    file_from = _parse_optional_iso_date(file_meta.get("filingFrom"))
    file_to = _parse_optional_iso_date(file_meta.get("filingTo"))
    if since_date is not None and file_to is not None and file_to < since_date:
        return False
    return not (end_date is not None and file_from is not None and file_from > end_date)


def _column_value(columnar: dict[str, Any], key: str, idx: int) -> Any:
    values = columnar.get(key)
    if isinstance(values, list) and idx < len(values):
        return values[idx]
    return None


class SecEdgarWorker:
    provider_name: str = "sec_edgar"

    def __init__(
        self,
        user_agent: str,
        payload_store: RawPayloadStore,
        rate_limit_rps: float = SEC_MAX_RATE_LIMIT_RPS,
        timeout_seconds: float = 30.0,
        processing_version: str = "0.1.0",
        http_client: httpx.Client | None = None,
        retry_config: RetryConfig | None = None,
        fetch_xbrl_summary: bool = False,
        db_session: Session | None = None,
    ) -> None:
        if not user_agent or "@" not in user_agent:
            raise ValueError("SEC EDGAR requires a descriptive User-Agent containing a contact email.")
        if rate_limit_rps <= 0:
            raise ValueError("rate_limit_rps must be positive.")
        self.user_agent = user_agent
        self.payload_store = payload_store
        effective_rps = min(rate_limit_rps, SEC_MAX_RATE_LIMIT_RPS)
        self.rate_limiter = ConfigurableRateLimiter(requests_per_second=effective_rps, burst_capacity=1)
        self.timeout_seconds = timeout_seconds
        self.processing_version = processing_version
        self._external_client = http_client
        self.retry_config = retry_config or RetryConfig()
        self.fetch_xbrl_summary = fetch_xbrl_summary
        self.db_session = db_session

    def _headers(self, accept: str = "application/json") -> dict[str, str]:
        return {
            "User-Agent": self.user_agent,
            "Accept": accept,
        }

    def fetch_filing_summary(
        self,
        cik: str,
        accession_number: str,
        client: httpx.Client | None = None,
    ) -> tuple[dict[str, Any] | None, str | None, str | None, int]:
        cik10 = _normalize_cik10(cik)
        cik_num = str(int(cik10))
        acc_clean = accession_number.replace("-", "").strip()
        summary_url = f"{SEC_ARCHIVE_BASE_URL.format(cik_num=cik_num, acc_clean=acc_clean)}/FilingSummary.xml"
        active_client = client or self._external_client or httpx.Client(timeout=self.timeout_seconds)
        close_client = client is None and self._external_client is None
        try:
            resp, outcome = request_with_retry(
                active_client,
                "GET",
                summary_url,
                retry_config=self.retry_config,
                rate_limiter=self.rate_limiter,
                headers=self._headers("application/xml,text/xml,*/*"),
            )
            if resp.status_code != 200:
                return None, None, None, outcome.retries_attempted
            raw_ref, sha = self.payload_store.save_bytes(
                "sec_edgar",
                f"xbrl_summary_{cik10}",
                resp.content,
                ext="xml",
            )
            parsed = _parse_filing_summary_xml(resp.content)
            return parsed, raw_ref, sha, outcome.retries_attempted
        except (ET.ParseError, httpx.HTTPError, RetryableHttpError):
            return None, None, None, 0
        finally:
            if close_client:
                active_client.close()

    def _parse_columnar_filings(
        self,
        columnar: dict[str, Any],
        entity_id: UUID,
        exchange: str,
        cik10: str,
        company_name: str | None,
        raw_payload_ref: str,
        payload_sha256: str,
        allowed_forms: set[str],
        since_date: date | None,
        end_date: date | None,
        seen_accessions: set[str],
        retrieved_at: datetime,
        ticker: str | None = None,
        client: httpx.Client | None = None,
    ) -> tuple[list[FilingRecord], list[IngestionIssue], int, int, int]:
        forms = columnar.get("form")
        if not isinstance(forms, list):
            return (
                [],
                [
                    IngestionIssue(
                        entity_id=entity_id,
                        ticker=ticker,
                        exchange=exchange,
                        source_provider=self.provider_name,
                        failure_reason="PARSING_FAILURE",
                        status="FAILED",
                        message=f"SEC payload for CIK {cik10} missing columnar 'form' list.",
                    )
                ],
                0,
                0,
                0,
            )

        cik_num = str(int(cik10))
        filings: list[FilingRecord] = []
        structured_issues: list[IngestionIssue] = []
        rejected_count = 0
        duplicate_count = 0
        extra_retries = 0

        for idx, raw_form in enumerate(forms):
            form = str(raw_form or "").strip().upper()
            if form not in allowed_forms:
                continue

            raw_acc = _column_value(columnar, "accessionNumber", idx)
            acc_no = str(raw_acc).strip() if raw_acc else ""
            if not acc_no:
                rejected_count += 1
                structured_issues.append(
                    IngestionIssue(
                        entity_id=entity_id,
                        ticker=ticker,
                        exchange=exchange,
                        source_provider=self.provider_name,
                        failure_reason="PARSING_FAILURE",
                        status="PARTIAL",
                        message=(
                            f"Rejected SEC filing at index {idx} (form={form}, cik={cik10}): "
                            "missing accessionNumber."
                        ),
                        details={"cik": cik10, "form": form, "index": idx},
                    )
                )
                continue

            raw_acc_dt = _column_value(columnar, "acceptanceDateTime", idx)
            pub_utc = _parse_sec_acceptance_timestamp(raw_acc_dt)
            if pub_utc is None:
                rejected_count += 1
                structured_issues.append(
                    IngestionIssue(
                        entity_id=entity_id,
                        ticker=ticker,
                        exchange=exchange,
                        source_provider=self.provider_name,
                        failure_reason="PARSING_FAILURE",
                        status="PARTIAL",
                        message=(
                            f"Rejected SEC filing at index {idx} (form={form}, acc={acc_no}): "
                            "missing/invalid acceptanceDateTime."
                        ),
                        details={
                            "cik": cik10,
                            "form": form,
                            "accession_number": acc_no,
                            "raw_acceptance_datetime": raw_acc_dt,
                        },
                    )
                )
                continue

            if since_date is not None and pub_utc.date() < since_date:
                continue
            if end_date is not None and pub_utc.date() > end_date:
                continue
            if acc_no in seen_accessions:
                duplicate_count += 1
                continue

            seen_accessions.add(acc_no)

            raw_report_date = _column_value(columnar, "reportDate", idx)
            raw_filing_date = _column_value(columnar, "filingDate", idx)
            period_end = _parse_optional_iso_date(raw_report_date)

            try:
                exec_map = map_to_next_exec_session(exchange, pub_utc, db_session=self.db_session)
            except (ValueError, LookupError) as exc:
                rejected_count += 1
                structured_issues.append(
                    IngestionIssue(
                        entity_id=entity_id,
                        ticker=ticker,
                        exchange=exchange,
                        source_provider=self.provider_name,
                        failure_reason="HISTORICAL_COVERAGE_UNAVAILABLE",
                        status="PARTIAL",
                        message=(
                            f"Rejected SEC filing {acc_no} (form={form}, pub={pub_utc.isoformat()}): {exc}"
                        ),
                        details={
                            "cik": cik10,
                            "form": form,
                            "accession_number": acc_no,
                            "published_at_utc": pub_utc.isoformat(),
                        },
                    )
                )
                continue

            doc_name = str(_column_value(columnar, "primaryDocument", idx) or "").strip()
            acc_clean = acc_no.replace("-", "")
            archive_base = SEC_ARCHIVE_BASE_URL.format(cik_num=cik_num, acc_clean=acc_clean)
            source_url = f"{archive_base}/{doc_name}" if doc_name else f"{archive_base}/index.json"
            raw_desc = _column_value(columnar, "primaryDocDescription", idx)
            headline = str(raw_desc).strip() if raw_desc else f"SEC Form {form}"

            is_xbrl = bool(_column_value(columnar, "isXBRL", idx))
            is_inline_xbrl = bool(_column_value(columnar, "isInlineXBRL", idx))
            is_xbrl_numeric = bool(_column_value(columnar, "isXBRLNumeric", idx))
            filing_summary_url = f"{archive_base}/FilingSummary.xml" if (is_xbrl or is_inline_xbrl) else None

            doc_meta: dict[str, Any] = {
                "cik": cik10,
                "company_name": company_name,
                "form": form,
                "is_amendment": form.endswith("/A"),
                "filing_date": str(raw_filing_date).strip() if raw_filing_date else None,
                "acceptance_datetime_raw": str(raw_acc_dt).strip(),
                "report_date": period_end.isoformat() if period_end is not None else None,
                "primary_document": doc_name or None,
                "primary_doc_description": str(raw_desc).strip() if raw_desc else None,
                "items": _column_value(columnar, "items", idx),
                "core_type": _column_value(columnar, "core_type", idx),
                "size": _parse_optional_int(_column_value(columnar, "size", idx)),
                "file_number": _column_value(columnar, "fileNumber", idx),
                "film_number": _column_value(columnar, "filmNumber", idx),
                "is_xbrl": is_xbrl,
                "is_inline_xbrl": is_inline_xbrl,
                "is_xbrl_numeric": is_xbrl_numeric,
                "archive_index_url": f"{archive_base}/index.json",
                "filing_summary_url": filing_summary_url,
            }

            if self.fetch_xbrl_summary and (is_xbrl or is_inline_xbrl) and client is not None:
                xbrl_summary, summary_ref, summary_sha, summary_retries = self.fetch_filing_summary(
                    cik=cik10,
                    accession_number=acc_no,
                    client=client,
                )
                extra_retries += summary_retries
                if xbrl_summary is not None:
                    doc_meta["xbrl_summary"] = xbrl_summary
                    doc_meta["xbrl_summary_raw_ref"] = summary_ref
                    doc_meta["xbrl_summary_sha256"] = summary_sha

            filings.append(
                FilingRecord(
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
                    source_provider=self.provider_name,
                    source_record_id=acc_no,
                    source_url=source_url,
                    retrieved_at=retrieved_at,
                    raw_payload_reference=raw_payload_ref,
                    payload_sha256=payload_sha256,
                    processing_version=self.processing_version,
                    ingestion_status="VERIFIED",
                    document_metadata=doc_meta,
                )
            )

        return filings, structured_issues, rejected_count, duplicate_count, extra_retries

    def parse_submissions_with_diagnostics(
        self,
        payload: dict[str, Any],
        entity_id: UUID,
        exchange: str,
        cik: str,
        raw_payload_ref: str,
        payload_sha256: str,
        target_forms: set[str] | None = None,
        since_date: date | None = None,
        end_date: date | None = None,
        include_amendments: bool = True,
        seen_accessions: set[str] | None = None,
        ticker: str | None = None,
    ) -> tuple[list[FilingRecord], list[IngestionIssue], int, int]:
        cik10 = _normalize_cik10(cik)
        allowed_forms = _expand_target_forms(target_forms, include_amendments=include_amendments)
        columnar = payload.get("filings", {}).get("recent", payload) if "filings" in payload else payload
        company_name = str(payload.get("name")).strip() if payload.get("name") else None
        filings, structured_issues, rejected_count, duplicate_count, _ = self._parse_columnar_filings(
            columnar=columnar if isinstance(columnar, dict) else {},
            entity_id=entity_id,
            exchange=exchange,
            cik10=cik10,
            company_name=company_name,
            raw_payload_ref=raw_payload_ref,
            payload_sha256=payload_sha256,
            allowed_forms=allowed_forms,
            since_date=since_date,
            end_date=end_date,
            seen_accessions=seen_accessions if seen_accessions is not None else set(),
            retrieved_at=datetime.now(UTC),
            ticker=ticker,
        )
        return filings, structured_issues, rejected_count, duplicate_count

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
        end_date: date | None = None,
        include_amendments: bool = True,
        seen_accessions: set[str] | None = None,
    ) -> tuple[list[IngestedFiling], list[str]]:
        filings, structured_issues, _, _ = self.parse_submissions_with_diagnostics(
            payload=payload,
            entity_id=entity_id,
            exchange=exchange,
            cik=cik,
            raw_payload_ref=raw_payload_ref,
            payload_sha256=payload_sha256,
            target_forms=target_forms,
            since_date=since_date,
            end_date=end_date,
            include_amendments=include_amendments,
            seen_accessions=seen_accessions,
        )
        return list(filings), [issue.message for issue in structured_issues]

    def fetch_filings(
        self,
        target: EntityTarget,
        start_date: date,
        end_date: date,
        target_forms: set[str] | None = None,
    ) -> ProviderFetchResult:
        if not target.cik:
            issue = IngestionIssue(
                entity_id=target.entity_id,
                ticker=target.ticker,
                exchange=target.exchange,
                source_provider=self.provider_name,
                failure_reason="UNSUPPORTED_IDENTIFIER",
                status="FAILED",
                message=f"Missing SEC CIK for US entity {target.ticker} ({target.entity_id}).",
            )
            return ProviderFetchResult(
                provider=self.provider_name,
                status="FAILED",
                structured_issues=[issue],
                issues=[issue.message],
            )

        try:
            cik10 = _normalize_cik10(target.cik)
        except ValueError as exc:
            issue = IngestionIssue(
                entity_id=target.entity_id,
                ticker=target.ticker,
                exchange=target.exchange,
                source_provider=self.provider_name,
                failure_reason="UNSUPPORTED_IDENTIFIER",
                status="FAILED",
                message=str(exc),
            )
            return ProviderFetchResult(
                provider=self.provider_name,
                status="FAILED",
                structured_issues=[issue],
                issues=[issue.message],
            )

        allowed_forms = _expand_target_forms(target_forms, include_amendments=True)
        url = SEC_SUBMISSIONS_URL.format(cik10=cik10)
        client = self._external_client or httpx.Client(timeout=self.timeout_seconds)
        close_client = self._external_client is None
        retries_attempted = 0
        http_requests = 0

        try:
            http_requests += 1
            resp, outcome = request_with_retry(
                client,
                "GET",
                url,
                retry_config=self.retry_config,
                rate_limiter=self.rate_limiter,
                headers=self._headers("application/json"),
            )
            retries_attempted += outcome.retries_attempted

            if resp.status_code == 403:
                issue = IngestionIssue(
                    entity_id=target.entity_id,
                    ticker=target.ticker,
                    exchange=target.exchange,
                    source_provider=self.provider_name,
                    failure_reason="SOURCE_INACCESSIBLE",
                    status="BLOCKED",
                    http_status=403,
                    source_url=url,
                    message=f"SEC EDGAR returned HTTP 403 for CIK {cik10}.",
                )
                return ProviderFetchResult(
                    provider=self.provider_name,
                    status="BLOCKED",
                    structured_issues=[issue],
                    issues=[issue.message],
                    retries_attempted=retries_attempted,
                )

            if resp.status_code == 404:
                issue = IngestionIssue(
                    entity_id=target.entity_id,
                    ticker=target.ticker,
                    exchange=target.exchange,
                    source_provider=self.provider_name,
                    failure_reason="NO_SOURCE_RECORD",
                    status="FAILED",
                    http_status=404,
                    source_url=url,
                    message=f"SEC EDGAR submissions JSON not found (404) for CIK {cik10}.",
                )
                return ProviderFetchResult(
                    provider=self.provider_name,
                    status="FAILED",
                    structured_issues=[issue],
                    issues=[issue.message],
                    retries_attempted=retries_attempted,
                )

            resp.raise_for_status()
            payload = resp.json()
            if not isinstance(payload, dict):
                raise ValueError("SEC submissions payload is not a JSON object.")

            raw_ref, sha = self.payload_store.save_json("sec_edgar", f"submissions_{cik10}", payload)
            company_name = str(payload.get("name")).strip() if payload.get("name") else None
            retrieved_at = datetime.now(UTC)
            seen_accessions: set[str] = set()
            all_filings: list[IngestedFiling] = []
            all_issues: list[IngestionIssue] = []
            total_rejected = 0
            total_duplicates = 0
            pages_fetched = 1

            recent = payload.get("filings", {}).get("recent", {})
            rec_filings, rec_issues, rec_rej, rec_dup, rec_extra_retries = self._parse_columnar_filings(
                columnar=recent if isinstance(recent, dict) else {},
                entity_id=target.entity_id,
                exchange=target.exchange,
                cik10=cik10,
                company_name=company_name,
                raw_payload_ref=raw_ref,
                payload_sha256=sha,
                allowed_forms=allowed_forms,
                since_date=start_date,
                end_date=end_date,
                seen_accessions=seen_accessions,
                retrieved_at=retrieved_at,
                ticker=target.ticker,
                client=client,
            )
            all_filings.extend(rec_filings)
            all_issues.extend(rec_issues)
            total_rejected += rec_rej
            total_duplicates += rec_dup
            retries_attempted += rec_extra_retries

            archive_files = payload.get("filings", {}).get("files", [])
            if isinstance(archive_files, list):
                for page_idx, file_meta in enumerate(archive_files):
                    if not isinstance(file_meta, dict):
                        continue
                    file_name = str(file_meta.get("name") or "").strip()
                    if not file_name or not _should_fetch_archive_file(file_meta, start_date, end_date):
                        continue
                    page_url = SEC_SUBMISSIONS_ARCHIVE_URL.format(file_name=file_name)
                    http_requests += 1
                    page_resp, page_outcome = request_with_retry(
                        client,
                        "GET",
                        page_url,
                        retry_config=self.retry_config,
                        rate_limiter=self.rate_limiter,
                        headers=self._headers("application/json"),
                    )
                    retries_attempted += page_outcome.retries_attempted
                    if page_resp.status_code in (403, 404):
                        all_issues.append(
                            IngestionIssue(
                                entity_id=target.entity_id,
                                ticker=target.ticker,
                                exchange=target.exchange,
                                source_provider=self.provider_name,
                                failure_reason="SOURCE_INACCESSIBLE"
                                if page_resp.status_code == 403
                                else "NO_SOURCE_RECORD",
                                status="PARTIAL",
                                http_status=page_resp.status_code,
                                source_url=page_url,
                                message=(
                                    f"SEC archive page {file_name} returned HTTP {page_resp.status_code} "
                                    f"for CIK {cik10}."
                                ),
                            )
                        )
                        continue
                    page_resp.raise_for_status()
                    page_payload = page_resp.json()
                    if not isinstance(page_payload, dict):
                        all_issues.append(
                            IngestionIssue(
                                entity_id=target.entity_id,
                                ticker=target.ticker,
                                exchange=target.exchange,
                                source_provider=self.provider_name,
                                failure_reason="PARSING_FAILURE",
                                status="PARTIAL",
                                source_url=page_url,
                                message=f"SEC archive page {file_name} is not a JSON object.",
                            )
                        )
                        continue
                    page_ref, page_sha = self.payload_store.save_json(
                        "sec_edgar",
                        f"submissions_{cik10}_page_{page_idx}",
                        page_payload,
                    )
                    pages_fetched += 1
                    p_filings, p_issues, p_rej, p_dup, p_extra_retries = self._parse_columnar_filings(
                        columnar=page_payload,
                        entity_id=target.entity_id,
                        exchange=target.exchange,
                        cik10=cik10,
                        company_name=company_name,
                        raw_payload_ref=page_ref,
                        payload_sha256=page_sha,
                        allowed_forms=allowed_forms,
                        since_date=start_date,
                        end_date=end_date,
                        seen_accessions=seen_accessions,
                        retrieved_at=retrieved_at,
                        ticker=target.ticker,
                        client=client,
                    )
                    all_filings.extend(p_filings)
                    all_issues.extend(p_issues)
                    total_rejected += p_rej
                    total_duplicates += p_dup
                    retries_attempted += p_extra_retries

            if not all_filings and not all_issues:
                all_issues.append(
                    IngestionIssue(
                        entity_id=target.entity_id,
                        ticker=target.ticker,
                        exchange=target.exchange,
                        source_provider=self.provider_name,
                        failure_reason="NO_SOURCE_RECORD",
                        status="PARTIAL",
                        source_url=url,
                        message=(
                            f"No SEC EDGAR filings matching {sorted(allowed_forms)} found for "
                            f"{target.ticker} (CIK {cik10}) between {start_date} and {end_date}."
                        ),
                        details={
                            "cik": cik10,
                            "company_name": company_name,
                            "start_date": start_date.isoformat(),
                            "end_date": end_date.isoformat(),
                        },
                    )
                )

            status: WorkerStatus = "PARTIAL" if all_issues else "OK"
            if not all_filings and any(i.status == "FAILED" for i in all_issues):
                status = "FAILED"

            return ProviderFetchResult(
                provider=self.provider_name,
                status=status,
                filings=all_filings,
                structured_issues=all_issues,
                issues=[i.message for i in all_issues],
                retries_attempted=retries_attempted,
                metadata={
                    "cik": cik10,
                    "company_name": company_name,
                    "pages_fetched": pages_fetched,
                    "rejected_count": total_rejected,
                    "duplicate_count": total_duplicates,
                    "http_requests": http_requests,
                    "former_names_count": len(payload.get("formerNames") or []),
                },
            )
        except RetryableHttpError as exc:
            status_val: WorkerStatus = "BLOCKED" if exc.status_code == 429 else "FAILED"
            issue = IngestionIssue(
                entity_id=target.entity_id,
                ticker=target.ticker,
                exchange=target.exchange,
                source_provider=self.provider_name,
                failure_reason="SOURCE_INACCESSIBLE",
                status=status_val,
                http_status=exc.status_code,
                source_url=url,
                message=f"SEC EDGAR returned HTTP {exc.status_code} for CIK {cik10} after retries.",
            )
            return ProviderFetchResult(
                provider=self.provider_name,
                status=status_val,
                structured_issues=[issue],
                issues=[issue.message],
                retries_attempted=retries_attempted,
                metadata={"cik": cik10, "http_requests": http_requests},
            )
        except (httpx.HTTPError, ValueError) as exc:
            reason: FailureReason = (
                "SOURCE_INACCESSIBLE" if isinstance(exc, httpx.HTTPError) else "PARSING_FAILURE"
            )
            issue = IngestionIssue(
                entity_id=target.entity_id,
                ticker=target.ticker,
                exchange=target.exchange,
                source_provider=self.provider_name,
                failure_reason=reason,
                status="FAILED",
                source_url=url,
                message=f"SEC EDGAR fetch error for CIK {cik10}: {exc}",
            )
            return ProviderFetchResult(
                provider=self.provider_name,
                status="FAILED",
                structured_issues=[issue],
                issues=[issue.message],
                retries_attempted=retries_attempted,
                metadata={"cik": cik10, "http_requests": http_requests},
            )
        finally:
            if close_client:
                client.close()

    def fetch_company_filings(
        self,
        entity_id: UUID,
        cik: str,
        exchange: str,
        target_forms: set[str] | None = None,
        since_date: date | None = None,
        end_date: date | None = None,
    ) -> tuple[list[IngestedFiling], IngestionResult]:
        start_d = since_date or date(2007, 1, 3)
        end_d = end_date or datetime.now(UTC).date()
        target = EntityTarget(
            entity_id=entity_id,
            market="US",
            exchange=exchange,
            ticker=cik,
            cik=cik,
        )
        res = self.fetch_filings(target=target, start_date=start_d, end_date=end_d, target_forms=target_forms)
        return res.filings, IngestionResult(
            provider=self.provider_name,
            status=res.status,
            filings_ingested=len(res.filings),
            issues=res.issues,
        )


class UsEdgarWorker:
    worker_name: str = "us_edgar_worker"
    market: Literal["US", "IN"] = "US"

    def __init__(
        self,
        user_agent: str,
        payload_store: RawPayloadStore,
        price_provider: PriceProviderAdapter | PriceProvider | None = None,
        rate_limit_rps: float = SEC_MAX_RATE_LIMIT_RPS,
        timeout_seconds: float = 30.0,
        processing_version: str = "0.1.0",
        http_client: httpx.Client | None = None,
        retry_config: RetryConfig | None = None,
        fetch_xbrl_summary: bool = False,
        db_session: Session | None = None,
    ) -> None:
        self.payload_store = payload_store
        self.processing_version = processing_version
        self.sec_worker = SecEdgarWorker(
            user_agent=user_agent,
            payload_store=payload_store,
            rate_limit_rps=rate_limit_rps,
            timeout_seconds=timeout_seconds,
            processing_version=processing_version,
            http_client=http_client,
            retry_config=retry_config,
            fetch_xbrl_summary=fetch_xbrl_summary,
            db_session=db_session,
        )
        self.price_provider: PriceProviderAdapter | PriceProvider = price_provider or YahooFinancePriceProvider(
            payload_store=payload_store,
            processing_version=processing_version,
        )

    @staticmethod
    def resolve_yahoo_symbol(target: EntityTarget) -> str:
        if target.yahoo_symbol:
            return target.yahoo_symbol
        return target.ticker.strip().replace(".", "-")

    def ingest_entity(
        self,
        target: EntityTarget,
        start_date: date,
        end_date: date,
        target_forms: set[str] | None = None,
    ) -> ProviderFetchResult:
        yf_symbol = self.resolve_yahoo_symbol(target)
        price_provider_name = str(getattr(self.price_provider, "provider_name", "yfinance"))
        bars: list[IngestedOhlcvBar] = []
        actions: list[IngestedCorporateAction] = []
        price_issues: list[str] = []
        structured_issues: list[IngestionIssue] = []
        price_ok = False

        try:
            bars, actions, price_issues = self.price_provider.fetch_daily_history(
                entity_id=target.entity_id,
                symbol=yf_symbol,
                exchange=target.exchange,
                currency=target.currency,
                start_date=start_date,
                end_date=end_date,
            )
            price_ok = len(bars) > 0
            if not bars:
                reason: FailureReason = (
                    "HISTORICAL_COVERAGE_UNAVAILABLE" if target.status != "ACTIVE" else "NO_SOURCE_RECORD"
                )
                msg = price_issues[0] if price_issues else f"No OHLCV bars returned for {yf_symbol}."
                structured_issues.append(
                    IngestionIssue(
                        entity_id=target.entity_id,
                        ticker=target.ticker,
                        exchange=target.exchange,
                        source_provider=price_provider_name,
                        failure_reason=reason,
                        status="PARTIAL",
                        message=msg,
                        details={"yahoo_symbol": yf_symbol, "entity_status": target.status},
                    )
                )
        except Exception as exc:
            structured_issues.append(
                IngestionIssue(
                    entity_id=target.entity_id,
                    ticker=target.ticker,
                    exchange=target.exchange,
                    source_provider=price_provider_name,
                    failure_reason="SOURCE_INACCESSIBLE",
                    status="FAILED",
                    message=f"Yahoo Finance price fetch error for {yf_symbol}: {exc}",
                    details={"yahoo_symbol": yf_symbol},
                )
            )

        filings: list[IngestedFiling] = []
        retries_attempted = 0
        edgar_meta: dict[str, Any] = {}
        edgar_status: WorkerStatus | None = None

        if target.entity_type == "EQUITY":
            edgar_res = self.sec_worker.fetch_filings(
                target=target,
                start_date=start_date,
                end_date=end_date,
                target_forms=target_forms,
            )
            filings = edgar_res.filings
            retries_attempted += edgar_res.retries_attempted
            structured_issues.extend(edgar_res.structured_issues)
            edgar_meta = edgar_res.metadata
            edgar_status = edgar_res.status

        if edgar_status == "BLOCKED" and not price_ok:
            overall_status: WorkerStatus = "BLOCKED"
        elif not price_ok and (edgar_status in ("FAILED", None)) and not filings:
            overall_status = "FAILED"
        elif structured_issues or edgar_status in ("PARTIAL", "BLOCKED", "FAILED"):
            overall_status = "PARTIAL"
        else:
            overall_status = "OK"

        combined_issues = [issue.message for issue in structured_issues]
        for msg in price_issues:
            if msg not in combined_issues:
                combined_issues.append(msg)

        return ProviderFetchResult(
            provider=self.worker_name,
            status=overall_status,
            filings=filings,
            ohlcv_bars=bars,
            corporate_actions=actions,
            structured_issues=structured_issues,
            issues=combined_issues,
            retries_attempted=retries_attempted,
            metadata={
                "yahoo_symbol": yf_symbol,
                "price_issues_count": len(price_issues),
                "edgar_status": edgar_status,
                **edgar_meta,
            },
        )
