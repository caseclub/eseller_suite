# amazon_sync_fba_inventory.py
# =========================================
#  Syncs Amazon FBA inventory quantities to ERPNext using the FBA Inventory API,
#  with a 10 PM Pacific MYI ALL request and 11 PM Pacific inventory sync.
# =========================================
# New FC-transfer disappearances are protected for 96 elapsed hours.
# Keep amazon_fba_fc_transfer_hold.json and its .initialized marker beside
# this program across restarts and upgrades. No historical quantities are seeded.
# The independent 14-day Inbound/Main transition window is unchanged.
# 2026-11-12: ERP-ledger Prep aging; 14-day evidence-based debt repayment.
# Existing transfer gates and synthetic-duplicate reconciliation safeguards remain.
# 2026-11-13: Isolate Prep-aging item failures and conservatively scope valuation reposts.
# 2026-11-17: Atomic linked cleanup evidence; combined orphan aging/cleanup report.
# 2026-11-18: Separate explanation/trace comments; corrected cleanup diagnostics.
# 2026-11-20: One verified reconciliation per orphan cleanup run, with batch-wide comments.
# 2026-11-20: Independent Amazon Item promo history phase.
# 2026-11-23: US Seller ID; bound repost holds, defer orphan work for saved/unknown progress.
# 2026-11-24: Refresh promo units from exact-price ERP Sales Order lines.
from __future__ import annotations
import csv
import base64
import gzip
import inspect
import io
import json, requests
import re
import fcntl
import hashlib
import math
import os
from pathlib import Path
import tempfile
import uuid

from datetime import datetime, timedelta, timezone
import time
from zoneinfo import ZoneInfo
import frappe
from . import amazon_repository as _amazon_repository
from .amazon_repository import _sp_get, AmazonRepository

from urllib.parse import urlencode

from collections import defaultdict
from contextlib import contextmanager
from contextvars import ContextVar

from erpnext.stock.doctype.batch.batch import get_batch_qty
from erpnext.stock.stock_ledger import NegativeStockError

import pytz

# When True all docs are left as drafts and not submitted
DEBUG = False  # Toggle to False to disable all debug prints. Also set to True to run the progam on demand as opposed to during the set time
# Belt-and-suspenders guard: if a single sync run would zero out more than this
# fraction of the Amazon-linked items currently holding stock in a warehouse,
# treat the API pull as partial/unhealthy and SKIP the zero-out for that warehouse
# (reported adjustments still apply). Prevents a truncated response from wiping stock.
MAX_ZERO_OUT_FRACTION = 0.10  # tune to your catalog's normal daily sell-through-to-zero rate

# ──────────────────────────────────────────
# Helper Functions
# ──────────────────────────────────────────
def parse_marketplaces(mkt_str: str) -> list[str]:
    if not mkt_str:
        return []
    return [m.strip() for m in mkt_str.split(',') if m.strip()]


MYI_ALL_REPORT_TYPE = "GET_FBA_MYI_ALL_INVENTORY_DATA"
MYI_REPORT_LOOKBACK_HOURS = 48
MYI_SCHEDULE_TZ = ZoneInfo("America/Los_Angeles")
MYI_REPORT_REQUEST_HOUR = 22
FBA_INVENTORY_SYNC_HOUR = 23
FBA_INVENTORY_SYNC_MINUTE = 30
MYI_US_MARKETPLACE_ID = "ATVPDKIKX0DER"
FINISHED_GOODS_WAREHOUSE = "Finished Goods Post Production - CC"
MAIN_TO_PREP_SOURCE_WAREHOUSE = "Main Warehouse - CC"
MAX_INBOUND_FLOW_EXAMPLES_PER_GROUP = 10
MAX_INBOUND_FLOW_EXAMPLES_TOTAL = 50
MAX_DOCUMENT_NAMES_PER_GROUP = 10
INBOUND_DEBT_LOOKBACK_DAYS = 14
INBOUND_DEBT_ATTRIBUTION_CONTEXT_DAYS = 14
INBOUND_DEBT_HISTORY_ROW_LIMIT = 100000
INBOUND_DEBT_TIMEZONE = "America/Los_Angeles"
INBOUND_DEBT_WINDOW_START_SECONDS = 6 * 60 * 60
INBOUND_DEBT_WINDOW_END_SECONDS = 8 * 60 * 60
INBOUND_DEBT_QTY_TOLERANCE = 1e-6
INBOUND_DEBT_ORIGIN_DECISION = (
    "Set ERP Amazon FBA Inbound quantities to the remaining protected "
    "inbound targets after transfers"
)
INBOUND_DEBT_SOURCE_FIELD = "custom_amazon_inbound_debt_source_id"
INBOUND_DEBT_LOCK_KEY = "amazon_fba_historical_inbound_debt_cleanup"
INBOUND_DEBT_LOCK_TIMEOUT_SECONDS = 60 * 60
MAX_INBOUND_DEBT_FAILURE_EXAMPLES = 10


_SYNC_ERROR_LOG_TITLE = "Amazon FBA Inventory Sync"
_SYNC_ERROR_LOG_MAX_BYTES = 48000
_SYNC_ERROR_SECTIONS = ContextVar("amazon_fba_sync_error_sections", default=None)
_SYNC_FULL_REPORT = ContextVar("amazon_fba_sync_full_report", default=False)


def _sync_error_section(message, title):
    try:
        sections = _SYNC_ERROR_SECTIONS.get()
        if sections is None:
            # Standalone callers (including the separate 10 p.m. request).
            frappe.log_error(title=title, message=message)
        elif message:
            sections.append((title, str(message)))
    except Exception:
        # Logging is diagnostic; it must not alter inventory or promo outcomes.
        try:
            frappe.logger().warning("%s: %s", title, message)
        except Exception:
            pass


def _sync_error_parts(run_id, status, sections, max_bytes=_SYNC_ERROR_LOG_MAX_BYTES):
    header = f"Run ID: {run_id} | {status}\n"
    body = "\n\n".join(f"=== {title} ===\n{message}" for title, message in sections)
    if len((header + body).encode("utf-8")) <= max_bytes:
        return [header + body]
    # Reserve the full numbered header before splitting. Split at line breaks
    # where practical, but don't lose even a single oversized UTF-8 line.
    budget = max_bytes - len((header + "Part 0000000000 of 0000000000\n").encode("utf-8"))
    if budget < 4:
        raise ValueError("Sync error log header exceeds byte budget")
    data = body.encode("utf-8")
    chunks = []
    start = 0
    while start < len(data):
        end = min(start + budget, len(data))
        if end < len(data):
            while data[end] & 0xC0 == 0x80:
                end -= 1
            line_end = data.rfind(b"\n", start + budget // 2, end)
            if line_end >= 0:
                end = line_end + 1
        chunks.append(data[start:end].decode("utf-8"))
        start = end
    if len(chunks) >= 10 ** 10:
        raise ValueError("Too many sync error log parts")
    return [header + f"Part {index} of {len(chunks)}\n" + chunk
            for index, chunk in enumerate(chunks, 1)]


@contextmanager
def _sync_error_scope():
    if _SYNC_ERROR_SECTIONS.get() is not None:
        yield
        return
    sections = []
    token = _SYNC_ERROR_SECTIONS.set(sections)
    report_token = _SYNC_FULL_REPORT.set(False)
    aborted = True
    try:
        yield
        aborted = False
    finally:
        _SYNC_ERROR_SECTIONS.reset(token)
        _SYNC_FULL_REPORT.reset(report_token)
        if sections:
            try:
                run_id = uuid.uuid4().hex
                status = "Aborted" if aborted else "Finished"
                parts = _sync_error_parts(run_id, status, sections)
                for index, part in enumerate(parts, 1):
                    title = _SYNC_ERROR_LOG_TITLE
                    if len(parts) > 1:
                        title += f" (part {index}/{len(parts)})"
                    try:
                        # No commit/rollback here; deferred insert is preferred
                        # for failures where the caller may roll back.
                        frappe.log_error(title=title, message=part, defer_insert=aborted)
                    except Exception:
                        try:
                            frappe.logger().warning("%s\n%s", title, part)
                        except Exception:
                            pass
            except Exception:
                try:
                    frappe.logger().warning("Unable to package Amazon sync log: %s", sections)
                except Exception:
                    pass


def _sp_response_data(response):
    """Return a JSON dictionary from the project's SP-API helper response."""
    if isinstance(response, dict):
        return response
    json_method = getattr(response, "json", None)
    if callable(json_method):
        data = json_method()
        if isinstance(data, dict):
            return data
    raise TypeError("SP-API helper returned an unsupported response type")


def _sp_response_payload(response):
    data = _sp_response_data(response)
    payload = data.get("payload")
    return payload if isinstance(payload, dict) else data


def _sp_post_existing(path, body, settings, max_retry: int = 10):
    """
    POST to SP-API using the repository's existing auth primitives.

    Newer/older amazon_repository.py revisions may not expose a generic
    `_sp_post` helper, so fall back to the same LWA token/domain/timeout
    primitives already used by `_sp_get`.
    """
    sp_post = getattr(_amazon_repository, "_sp_post", None)
    if callable(sp_post):
        kwargs = {}
        try:
            if "return_full" in inspect.signature(sp_post).parameters:
                kwargs["return_full"] = True
        except (TypeError, ValueError):
            pass
        return sp_post(path, body, settings, **kwargs)

    get_lwa_token = getattr(_amazon_repository, "_get_lwa_token", None)
    sp_domain = getattr(_amazon_repository, "SP_DOMAIN", None)
    timeout = getattr(_amazon_repository, "SPAPI_TIMEOUT", (12.0, 45.0))
    if not callable(get_lwa_token) or not sp_domain:
        raise RuntimeError(
            "amazon_repository exposes neither _sp_post nor the "
            "_get_lwa_token/SP_DOMAIN primitives required for SP-API POST"
        )

    url = f"https://{sp_domain}{path}"
    token = get_lwa_token(settings)
    headers = {
        "host": sp_domain,
        "user-agent": "ERPNext-eSellerSuite/1.0",
        "x-amz-access-token": token,
        "accept": "application/json",
        "content-type": "application/json",
    }

    retryable_statuses = {429, 500, 502, 503, 504}
    last_error = None

    for attempt in range(max_retry):
        try:
            response = requests.post(
                url,
                headers=headers,
                json=body,
                timeout=timeout,
            )
        except requests.exceptions.RequestException as exc:
            last_error = exc
            frappe.logger().warning(
                f"SP-API POST {type(exc).__name__} for {path} "
                f"(attempt {attempt + 1}/{max_retry}): {str(exc)[:250]}"
            )
            if attempt == max_retry - 1:
                raise
            time.sleep(min(2 + attempt, 20))
            continue

        if 200 <= response.status_code < 300:
            return response.json()

        response_excerpt = (response.text or "")[:500]
        if response.status_code not in retryable_statuses:
            raise RuntimeError(
                f"SP-API POST {path} failed with HTTP {response.status_code}: "
                f"{response_excerpt}"
            )

        last_error = RuntimeError(
            f"SP-API POST {path} returned retryable HTTP {response.status_code}: "
            f"{response_excerpt}"
        )
        retry_after_raw = response.headers.get("Retry-After")
        try:
            retry_after = int(retry_after_raw) if retry_after_raw else (2 + attempt)
        except (TypeError, ValueError):
            retry_after = 2 + attempt
        frappe.logger().info(
            f"SP-API POST {response.status_code}, sleeping {retry_after}s for {path}"
        )
        time.sleep(min(retry_after, 60))

    raise RuntimeError(
        f"SP-API POST {path} failed after {max_retry} attempts: {last_error}"
    )


def request_manage_inventory_report(settings, marketplace_ids):
    """Request one fresh US MYI ALL report; do not poll, download, or persist its ID."""
    response = _sp_post_existing(
        "/reports/2021-06-30/reports",
        {
            "reportType": MYI_ALL_REPORT_TYPE,
            "marketplaceIds": [MYI_US_MARKETPLACE_ID],
        },
        settings,
    )
    report_id = _sp_response_payload(response).get("reportId")
    if not report_id:
        raise RuntimeError("Amazon createReport response did not include reportId")
    if DEBUG:
        print(
            f"[DEBUG] Requested MYI ALL report: {report_id} "
            f"for US marketplace {MYI_US_MARKETPLACE_ID}"
        )
    return report_id


def _utc_iso(value):
    return value.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _parse_amazon_datetime(value):
    text = str(value or "").strip()
    if not text:
        return None
    try:
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except (TypeError, ValueError):
        return None


def _list_recent_manage_inventory_reports(settings):
    """Return recent MYI ALL report candidates without assuming which daily report is valid."""
    cutoff = datetime.now(timezone.utc) - timedelta(hours=MYI_REPORT_LOOKBACK_HOURS)
    response = _sp_get(
        "/reports/2021-06-30/reports",
        {
            "reportTypes": MYI_ALL_REPORT_TYPE,
            "marketplaceIds": MYI_US_MARKETPLACE_ID,
            "createdSince": _utc_iso(cutoff),
            "pageSize": 100,
        },
        settings,
        return_full=True,
    )
    reports = _sp_response_payload(response).get("reports") or []
    return [report for report in reports if isinstance(report, dict)]


def _report_candidate_summary(reports):
    candidates = []
    for report in reports:
        candidates.append(
            f"{report.get('reportId', '<no-id>')}@{report.get('createdTime', '<no-time>')}"
            f"[{report.get('processingStatus', '<no-status>')},"
            f"doc={'yes' if report.get('reportDocumentId') else 'no'}]"
        )
    return ", ".join(candidates[:25]) or "<none>"


def _select_scheduled_manage_inventory_report(reports, target_date, local_tz):
    """Select the DONE report created in the scheduled Pacific hour for that date."""
    scheduled = []
    for report in reports:
        if report.get("reportType") != MYI_ALL_REPORT_TYPE:
            continue
        created_utc = _parse_amazon_datetime(report.get("createdTime"))
        if created_utc is None:
            continue
        created_local = created_utc.astimezone(local_tz)
        if created_local.date() == target_date and created_local.hour == MYI_REPORT_REQUEST_HOUR:
            scheduled.append((created_local, report))

    valid = [
        (created_local, report)
        for created_local, report in scheduled
        if report.get("processingStatus") == "DONE" and report.get("reportDocumentId")
    ]
    if not valid:
        if not scheduled:
            same_date = []
            for report in reports:
                created_utc = _parse_amazon_datetime(report.get("createdTime"))
                if created_utc is None:
                    continue
                created_local = created_utc.astimezone(local_tz)
                if created_local.date() == target_date:
                    same_date.append(
                        f"{report.get('reportId', '<no-id>')}@{created_local.isoformat()}"
                        f"[{report.get('processingStatus', '<no-status>')}]"
                    )
            detail = ", ".join(same_date[:10]) or "<none>"
            return None, f"missing strict {MYI_REPORT_REQUEST_HOUR:02d}:00 Pacific report; same-date candidates: {detail}"

        detail = []
        for created_local, report in scheduled:
            reason = []
            if report.get("processingStatus") != "DONE":
                reason.append(f"status={report.get('processingStatus')}")
            if not report.get("reportDocumentId"):
                reason.append("missing reportDocumentId")
            detail.append(
                f"{report.get('reportId', '<no-id>')}@{created_local.isoformat()}"
                f" ({', '.join(reason) or 'unusable'})"
            )
        return None, f"{MYI_REPORT_REQUEST_HOUR:02d}:00 Pacific candidate(s) unusable: " + "; ".join(detail)

    scheduled_start = datetime.combine(target_date, datetime.min.time(), tzinfo=local_tz).replace(hour=MYI_REPORT_REQUEST_HOUR)
    valid.sort(
        key=lambda item: (
            abs((item[0] - scheduled_start).total_seconds()),
            -item[0].timestamp(),
            str(item[1].get("reportId") or ""),
        )
    )
    return valid[0][1], None


def _parse_required_nonnegative_quantity(value, field_name, asin):
    """Parse a required Amazon quantity without turning missing/malformed data into zero."""
    if value is None:
        raise ValueError(f"{asin}: missing {field_name}")
    text = str(value).strip()
    if text == "":
        raise ValueError(f"{asin}: blank {field_name}")
    try:
        parsed = float(text)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{asin}: malformed {field_name}={value!r}") from exc
    if parsed < 0 or not parsed.is_integer():
        raise ValueError(f"{asin}: invalid {field_name}={value!r}")
    return int(parsed)


def _normalize_report_header(value):
    return str(value or "").lstrip("\ufeff").strip().lower()


def _parse_manage_inventory_report(report_bytes):
    """Return valid raw snapshots, per-ASIN failures, and schema metadata."""
    text = report_bytes.decode("utf-8-sig", errors="replace")
    reader = csv.DictReader(io.StringIO(text), delimiter="\t")
    if not reader.fieldnames:
        raise ValueError("MYI ALL report has no header row")

    reader.fieldnames = [_normalize_report_header(name) for name in reader.fieldnames]
    report_headers = set(reader.fieldnames)
    fundamental_headers = {
        "asin",
        "condition",
        "afn-inbound-shipped-quantity",
        "afn-inbound-receiving-quantity",
    }
    fc_transfer_header = "afn-fc-transfer-quantity"
    partial_report = fc_transfer_header not in report_headers
    core_headers = (
        {
            "afn-fulfillable-quantity",
            "afn-unsellable-quantity",
            "afn-reserved-quantity",
        }
        if partial_report
        else {
            "afn-warehouse-quantity",
            "afn-researching-quantity",
            fc_transfer_header,
        }
    )
    missing_headers = sorted(
        (fundamental_headers | core_headers) - report_headers
    )
    if missing_headers:
        raise ValueError(
            "MYI ALL report is missing required columns: " + ", ".join(missing_headers)
        )

    schema_metadata = {
        "partial": partial_report,
        "missing_headers": [fc_transfer_header] if partial_report else [],
        "unavailable_components": ["F"] if partial_report else [],
        "parsed_row_count": 0,
    }

    raw_by_asin = {}
    invalid_asins = {}
    parsed_rows = 0
    for raw_row in reader:
        row = {
            _normalize_report_header(key): value
            for key, value in raw_row.items()
            if key is not None
        }
        asin = str(row.get("asin") or "").strip()
        if not asin:
            continue

        condition = "".join(
            ch for ch in str(row.get("condition") or "").lower() if ch.isalnum()
        )
        # Only explicit New-condition inventory participates in this sync.
        if condition not in {"new", "newitem"}:
            continue
        if asin in invalid_asins:
            continue

        try:
            quantities = {
                "S": _parse_required_nonnegative_quantity(
                    row.get("afn-inbound-shipped-quantity"),
                    "afn-inbound-shipped-quantity",
                    asin,
                ),
                "R": _parse_required_nonnegative_quantity(
                    row.get("afn-inbound-receiving-quantity"),
                    "afn-inbound-receiving-quantity",
                    asin,
                ),
            }
            if partial_report:
                quantities["C"] = sum(
                    _parse_required_nonnegative_quantity(
                        row.get(field_name), field_name, asin
                    )
                    for field_name in (
                        "afn-fulfillable-quantity",
                        "afn-unsellable-quantity",
                        "afn-reserved-quantity",
                    )
                )
            else:
                quantities.update(
                    {
                        "warehouse": _parse_required_nonnegative_quantity(
                            row.get("afn-warehouse-quantity"),
                            "afn-warehouse-quantity",
                            asin,
                        ),
                        "researching": _parse_required_nonnegative_quantity(
                            row.get("afn-researching-quantity"),
                            "afn-researching-quantity",
                            asin,
                        ),
                        "F": _parse_required_nonnegative_quantity(
                            row.get(fc_transfer_header),
                            fc_transfer_header,
                            asin,
                        ),
                    }
                )
        except ValueError as exc:
            invalid_asins[asin] = str(exc)
            raw_by_asin.pop(asin, None)
            continue

        aggregate = raw_by_asin.setdefault(
            asin,
            {"C": 0, "S": 0, "R": 0, "F": None}
            if partial_report
            else {"warehouse": 0, "S": 0, "R": 0, "researching": 0, "F": 0},
        )
        for key, value in quantities.items():
            aggregate[key] += value
        parsed_rows += 1

    snapshots = {}
    for asin, aggregate in raw_by_asin.items():
        if partial_report:
            snapshots[asin] = {
                "C": aggregate["C"],
                "S": aggregate["S"],
                "R": aggregate["R"],
                "F": None,
            }
            continue
        # A negative derived Core is intentionally floored to zero. Because F is
        # added back later, this can only bias the protected result high, which
        # is the desired conservative failure direction.
        core = max(
            0,
            aggregate["warehouse"] - aggregate["F"] - aggregate["researching"],
        )
        snapshots[asin] = {
            "C": core,
            "S": aggregate["S"],
            "R": aggregate["R"],
            "F": aggregate["F"],
        }

    schema_metadata["parsed_row_count"] = parsed_rows
    if DEBUG:
        print(
            f"[DEBUG] Parsed {parsed_rows} MYI ALL New-condition rows into "
            f"{len(snapshots)} valid ASIN snapshots; invalid ASINs={len(invalid_asins)}; "
            f"schema={'partial C/S/R' if partial_report else 'complete C/S/R/F'}"
        )
    return snapshots, invalid_asins, schema_metadata


def _download_manage_inventory_report(report, settings):
    report_document_id = report.get("reportDocumentId")
    if not report_document_id:
        raise RuntimeError("selected MYI ALL report is missing reportDocumentId")

    document_response = _sp_get(
        f"/reports/2021-06-30/documents/{report_document_id}",
        {},
        settings,
        return_full=True,
    )
    document = _sp_response_payload(document_response)
    if document.get("encryptionDetails"):
        raise RuntimeError(
            "Legacy encrypted report document is not supported by existing project context"
        )

    download_url = document.get("url")
    if not download_url:
        raise RuntimeError("Amazon report document response did not include a download URL")

    download = requests.get(download_url, timeout=90)
    download.raise_for_status()
    report_bytes = download.content
    if str(document.get("compressionAlgorithm") or "").upper() == "GZIP":
        report_bytes = gzip.decompress(report_bytes)

    return _parse_manage_inventory_report(report_bytes)


def _empty_report_source(label, expected_date):
    return {
        "label": label,
        "expected_date": expected_date,
        "available": False,
        "report": None,
        "snapshots": {},
        "invalid_asins": {},
        "partial": False,
        "missing_headers": [],
        "unavailable_components": [],
        "parsed_row_count": 0,
        "error": None,
    }


def _load_daily_manage_inventory_sources(settings, *, report_date=None):
    """Load the scheduled Pacific date and its preceding calendar date."""
    local_tz = MYI_SCHEDULE_TZ
    # The scheduler pins the intended date before doing I/O: a late 23:xx
    # invocation can cross midnight before report discovery begins.
    local_today = report_date if report_date is not None else datetime.now(local_tz).date()
    yesterday = local_today - timedelta(days=1)
    today_source = _empty_report_source("TODAY", local_today)
    yesterday_source = _empty_report_source("YESTERDAY", yesterday)

    try:
        reports = _list_recent_manage_inventory_reports(settings)
    except Exception as exc:
        reason = f"Reports API discovery failed ({type(exc).__name__}: {exc})"
        today_source["error"] = reason
        yesterday_source["error"] = reason
        return today_source, yesterday_source, []

    for source in (today_source, yesterday_source):
        selected, selection_error = _select_scheduled_manage_inventory_report(
            reports, source["expected_date"], local_tz
        )
        source["report"] = selected
        if selection_error:
            source["error"] = selection_error
            continue
        try:
            (
                snapshots,
                invalid_asins,
                schema_metadata,
            ) = _download_manage_inventory_report(selected, settings)
            source["snapshots"] = snapshots
            source["invalid_asins"] = invalid_asins
            source.update(schema_metadata)
            source["available"] = True
        except Exception as exc:
            source["error"] = (
                f"report {selected.get('reportId', '<no-id>')} unusable "
                f"({type(exc).__name__}: {exc})"
            )

    if today_source["available"] and yesterday_source["available"]:
        today_time = _parse_amazon_datetime(today_source["report"].get("createdTime"))
        yesterday_time = _parse_amazon_datetime(
            yesterday_source["report"].get("createdTime")
        )
        if today_time is not None and yesterday_time is not None:
            hours_apart = (today_time - yesterday_time).total_seconds() / 3600.0
            if not 20 <= hours_apart <= 28:
                _sync_error_section(
                    f"Strict calendar-date MYI reports are {hours_apart:.2f} hours apart. "
                    f"The calendar-date/{MYI_REPORT_REQUEST_HOUR:02d}:00 Pacific selection remains authoritative.\n"
                    f"TODAY={today_source['report'].get('reportId')} "
                    f"{today_source['report'].get('createdTime')}\n"
                    f"YESTERDAY={yesterday_source['report'].get('reportId')} "
                    f"{yesterday_source['report'].get('createdTime')}",
                    "FBA MYI Daily Report Timestamp Sanity Error",
                )

    return today_source, yesterday_source, reports


def _api_required_quantity(container, key, field_name, asin):
    if not isinstance(container, dict) or key not in container:
        raise ValueError(f"{asin}: missing LIVE {field_name}")
    return _parse_required_nonnegative_quantity(container.get(key), f"LIVE {field_name}", asin)


def _reserved_future_supply_diagnostic_lines(summaries, live_global_error=None):
    """Read-only LIVE observations; these values never enter stock targets.

    Amazon does not guarantee the optional futureSupplyQuantity fields in its
    published Inventory Summaries model. Missing/invalid is not observed zero.
    Duplicate marketplace/SKU views are not summed; show one intact observation
    with the largest observed reserved value for each distinct NewItem ASIN.
    """
    heading = "LIVE RESERVED FUTURE SUPPLY (read-only; NewItem condition only)"
    if live_global_error:
        return [heading, "Qualifying distinct ASIN count: unavailable (LIVE pull unavailable/incomplete)",
                "Reserved future supply / future buyable / inbound: unavailable"]

    def quantity(container, key):
        if not isinstance(container, dict) or key not in container:
            return None
        value = container[key]
        if value is None or isinstance(value, bool):
            return None
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(number) or number < 0 or not number.is_integer():
            return None
        return int(number)

    def display(value):
        return "unavailable" if value is None else str(value)

    observed = {}
    for summary in summaries:
        if not isinstance(summary, dict) or summary.get("condition") != "NewItem":
            continue
        asin = str(summary.get("asin") or "").strip()
        if not asin:
            continue
        details = summary.get("inventoryDetails")
        details = details if isinstance(details, dict) else {}
        future = details.get("futureSupplyQuantity")
        inbound = [quantity(details, key) for key in (
            "inboundWorkingQuantity", "inboundShippedQuantity", "inboundReceivingQuantity")]
        row = {"reserved": quantity(future, "reservedFutureSupplyQuantity"),
               "buyable": quantity(future, "futureSupplyBuyableQuantity"),
               "inbound": sum(inbound) if all(v is not None for v in inbound) else None,
               "sku": str(summary.get("sellerSku") or "unavailable")}
        observed.setdefault(asin, []).append(row)

    qualifying = {}
    unavailable = 0
    partial = 0
    for asin, rows in observed.items():
        known = [row for row in rows if row["reserved"] is not None]
        if not known:
            unavailable += 1
        elif len(known) != len(rows):
            partial += 1
        positive = [row for row in known if row["reserved"] > 0]
        if positive:
            qualifying[asin] = max(positive, key=lambda row: (
                row["reserved"], row["inbound"] is not None, row["buyable"] is not None,
                row["sku"]))
    lines = [heading,
             f"Total qualifying distinct ASINs with observed reserved future supply > 0: {len(qualifying)}",
             f"Distinct NewItem ASINs inspected: {len(observed)}; reserved future supply unavailable: {unavailable}; "
             f"additional ASINs with some unavailable duplicate views: {partial}",
             "Unavailable fields are not zero; qualifying count includes observed positives only.",
             "At most 10 examples; duplicate marketplace/SKU views are not summed. "
             "Each example uses one observation with maximum reserved future supply.",
             "Inbound = working + shipped + receiving from that same LIVE observation."]
    sample_asins = sorted(qualifying)[:10]
    item_codes = {}
    if sample_asins:
        try:
            for item in frappe.get_all("Item", filters={"custom_asin": ["in", sample_asins],
                    "disabled": 0, "is_stock_item": 1}, fields=["name", "custom_asin"]):
                item_codes.setdefault(item.custom_asin, []).append(item.name)
        except Exception:
            # A diagnostic-only mapping lookup must never stop inventory sync.
            lines.append("ERP Item mapping lookup unavailable; ASIN/SKU observations retained.")
    for asin in sample_asins:
        row = qualifying[asin]
        items = ", ".join(sorted(set(item_codes.get(asin, [])))) or "unavailable"
        lines.append(f"- Item={items}; ASIN={asin}; seller SKU={row['sku']}; "
                     f"inbound={display(row['inbound'])}; "
                     f"reserved future supply={display(row['reserved'])}; "
                     f"future buyable={display(row['buyable'])}")
    if not sample_asins:
        lines.append("- No observed qualifying examples.")
    return lines


def _build_live_api_snapshots(summaries):
    """Map current Inventory Summaries to explicit per-ASIN C/S/R/F snapshots."""
    snapshots = {}
    invalid_asins = {}

    for summary in summaries:
        if summary.get("condition", "") != "NewItem":
            continue
        asin = str(summary.get("asin") or "").strip()
        if not asin:
            continue
        if asin in invalid_asins:
            continue

        try:
            if "totalQuantity" not in summary:
                raise ValueError(f"{asin}: missing LIVE totalQuantity")
            total_quantity = _parse_required_nonnegative_quantity(
                summary.get("totalQuantity"), "LIVE totalQuantity", asin
            )
            details = summary.get("inventoryDetails")
            if not isinstance(details, dict):
                raise ValueError(f"{asin}: missing LIVE inventoryDetails")

            inbound_working = _api_required_quantity(
                details, "inboundWorkingQuantity", "inboundWorkingQuantity", asin
            )
            shipped = _api_required_quantity(
                details, "inboundShippedQuantity", "inboundShippedQuantity", asin
            )
            receiving = _api_required_quantity(
                details, "inboundReceivingQuantity", "inboundReceivingQuantity", asin
            )

            researching_obj = details.get("researchingQuantity")
            researching = _api_required_quantity(
                researching_obj,
                "totalResearchingQuantity",
                "researchingQuantity.totalResearchingQuantity",
                asin,
            )
            reserved_obj = details.get("reservedQuantity")
            fc_transfer = _api_required_quantity(
                reserved_obj,
                "pendingTransshipmentQuantity",
                "reservedQuantity.pendingTransshipmentQuantity",
                asin,
            )

            core_from_total = max(
                0,
                total_quantity
                - inbound_working
                - shipped
                - receiving
                - researching
                - fc_transfer,
            )

            # Preserve the current program's max(total-derived, fulfillable-derived)
            # main-FBA semantics when fulfillableQuantity is explicitly available.
            core = core_from_total
            if "fulfillableQuantity" in details and details.get("fulfillableQuantity") is not None:
                fulfillable = _parse_required_nonnegative_quantity(
                    details.get("fulfillableQuantity"), "LIVE fulfillableQuantity", asin
                )
                core = max(core, fulfillable)
        except ValueError as exc:
            invalid_asins[asin] = str(exc)
            snapshots.pop(asin, None)
            continue

        candidate = {"C": core, "S": shipped, "R": receiving, "F": fc_transfer}
        if asin not in snapshots:
            snapshots[asin] = candidate
        else:
            # Preserve the existing cross-marketplace de-duplication behavior:
            # take the maximum observed quantity rather than summing duplicate
            # marketplace views of the same physical ASIN.
            for key in ("C", "S", "R", "F"):
                snapshots[asin][key] = max(snapshots[asin][key], candidate[key])

    return snapshots, invalid_asins


def _current_erp_qty_by_asin(warehouse):
    rows = frappe.db.sql(
        """
        SELECT i.custom_asin AS asin, SUM(b.actual_qty) AS actual_qty
        FROM `tabItem` i
        INNER JOIN `tabBin` b ON i.name = b.item_code
        WHERE b.warehouse = %s
          AND i.custom_asin IS NOT NULL
          AND i.custom_asin != ''
          AND i.disabled = 0
          AND i.is_stock_item = 1
        GROUP BY i.custom_asin
        """,
        warehouse,
        as_dict=True,
    )
    return {
        str(row.asin): int(row.actual_qty or 0)
        for row in rows
        if row.asin
    }


def _erp_items_with_multiple_asins():
    """Return enabled stock Items whose custom_asin contains 2+ distinct ASINs."""
    rows = frappe.db.sql(
        """
        SELECT i.name AS item_code, i.custom_asin AS custom_asin
        FROM `tabItem` i
        WHERE i.disabled = 0
          AND i.is_stock_item = 1
          AND i.custom_asin IS NOT NULL
          AND i.custom_asin != ''
        """,
        as_dict=True,
    )

    issues = []
    for row in rows:
        raw_value = str(row.custom_asin or "").strip()
        detected = []
        for token in re.findall(r"(?<![A-Z0-9])[A-Z0-9]{10}(?![A-Z0-9])", raw_value.upper()):
            if token not in detected:
                detected.append(token)
        if len(detected) > 1:
            issues.append(
                {
                    "item_code": str(row.item_code),
                    "custom_asin": raw_value,
                    "detected_asins": detected,
                }
            )
    return issues


def _allocate_shared_warehouse_gain(eligible, warehouse_gain):
    """Deterministically allocate one integer downstream-gain budget proportionally."""
    keys = ("S", "R", "F")
    eligible = {key: max(int(eligible.get(key, 0)), 0) for key in keys}
    total_eligible = sum(eligible.values())
    total_matched = min(max(int(warehouse_gain), 0), total_eligible)
    if not total_eligible or not total_matched:
        return {key: 0 for key in keys}

    matched = {
        key: (total_matched * eligible[key]) // total_eligible
        for key in keys
    }
    remainder = total_matched - sum(matched.values())
    order_index = {key: index for index, key in enumerate(keys)}
    remainder_order = sorted(
        keys,
        key=lambda key: (
            -((total_matched * eligible[key]) % total_eligible),
            order_index[key],
        ),
    )
    for key in remainder_order:
        if remainder <= 0:
            break
        if matched[key] < eligible[key]:
            matched[key] += 1
            remainder -= 1
    return matched


def _protect_snapshot_transition(old_snapshot, new_snapshot):
    """Mode 1/2 one-cycle transition matching and false-low carry."""
    shipped_drop = max(old_snapshot["S"] - new_snapshot["S"], 0)
    receiving_gain = max(new_snapshot["R"] - old_snapshot["R"], 0)
    shipped_to_receiving = min(shipped_drop, receiving_gain)
    remaining_shipped_drop = shipped_drop - shipped_to_receiving

    fc_eligible = {
        "S": remaining_shipped_drop,
        "R": max(old_snapshot["R"] - new_snapshot["R"], 0),
        "F": 0,
    }
    fc_gain = max(new_snapshot["F"] - old_snapshot["F"], 0)
    fc_matched = _allocate_shared_warehouse_gain(fc_eligible, fc_gain)

    eligible = {
        "S": fc_eligible["S"] - fc_matched["S"],
        "R": fc_eligible["R"] - fc_matched["R"],
        "F": max(old_snapshot["F"] - new_snapshot["F"], 0),
    }
    warehouse_gain = max(new_snapshot["C"] - old_snapshot["C"], 0)
    matched = _allocate_shared_warehouse_gain(eligible, warehouse_gain)
    carry = {key: eligible[key] - matched[key] for key in ("S", "R", "F")}

    protected_inbound = (
        new_snapshot["S"] + new_snapshot["R"] + carry["S"] + carry["R"]
    )
    protected_fc = new_snapshot["F"] + carry["F"]
    main_target = new_snapshot["C"] + protected_fc

    return main_target, protected_inbound, {
        "shipped_to_receiving": shipped_to_receiving,
        "fc_gain": fc_gain,
        "fc_eligible": fc_eligible,
        "fc_matched": fc_matched,
        "warehouse_gain": warehouse_gain,
        "eligible": eligible,
        "matched": matched,
        "carry": carry,
        "protected_fc": protected_fc,
    }


def _snapshot_is_complete(snapshot):
    return snapshot is not None and snapshot.get("F") is not None


def _protect_partial_snapshot_transition(partial_snapshot, current_snapshot):
    """Conservatively overlay known partial C/S/R onto a complete current snapshot."""
    if not _snapshot_is_complete(current_snapshot):
        raise ValueError("partial MYI protection requires a complete current snapshot")
    if partial_snapshot is None or partial_snapshot.get("F") is not None:
        raise ValueError("partial MYI protection requires an unknown F component")

    shipped_drop = max(partial_snapshot["S"] - current_snapshot["S"], 0)
    receiving_gain = max(current_snapshot["R"] - partial_snapshot["R"], 0)
    shipped_to_receiving = min(shipped_drop, receiving_gain)
    eligible = {
        "S": shipped_drop - shipped_to_receiving,
        "R": max(partial_snapshot["R"] - current_snapshot["R"], 0),
        "F": 0,
    }
    core_gain = max(current_snapshot["C"] - partial_snapshot["C"], 0)
    matched = _allocate_shared_warehouse_gain(eligible, core_gain)
    carry = {
        key: eligible[key] - matched[key]
        for key in ("S", "R")
    }

    return (
        current_snapshot["C"] + current_snapshot["F"],
        current_snapshot["S"]
        + current_snapshot["R"]
        + carry["S"]
        + carry["R"],
        {
            "shipped_to_receiving": shipped_to_receiving,
            "core_gain": core_gain,
            "eligible": eligible,
            "matched": matched,
            "carry": carry,
        },
    )


def _is_expected_live_only_asin(
    asin,
    today_source,
    yesterday_source,
    live_snapshots,
    live_invalid_asins,
    live_global_error,
):
    """Return whether report absence is routine coverage for a valid LIVE ASIN."""
    if (
        live_global_error
        or asin in live_invalid_asins
        or not _snapshot_is_complete(live_snapshots.get(asin))
    ):
        return False
    for source in (today_source, yesterday_source):
        if (
            not source["available"]
            or source.get("error")
            or asin in source["invalid_asins"]
            or asin in source["snapshots"]
        ):
            return False
    return True


def _source_asin_reason(source, asin):
    report = source.get("report") or {}
    identity = (
        f"{source['label']} report {report.get('reportId', '<no-id>')}"
        f"@{report.get('createdTime', '<no-time>')}"
    )
    if not source["available"]:
        return source["error"] or f"{identity} unavailable"
    if asin in source["invalid_asins"]:
        return f"{identity}: {source['invalid_asins'][asin]}"
    if asin not in source["snapshots"]:
        return f"ASIN ABSENT from {identity}"
    return None


def _mode4_targets(
    asin,
    today_snapshot,
    yesterday_snapshot,
    live_snapshot,
    current_main,
    current_inbound,
):
    """Best-effort Mode 4 protection without inventing absent source quantities."""
    if live_snapshot is not None:
        current_snapshot = live_snapshot
        current_source = "LIVE API"
    elif today_snapshot is not None:
        current_snapshot = today_snapshot
        current_source = "TODAY report"
    else:
        current_snapshot = None
        current_source = None

    report_baseline = today_snapshot or yesterday_snapshot
    if current_snapshot is not None:
        reliable_core = current_snapshot["C"]
        candidate_inbound = current_snapshot["S"] + current_snapshot["R"]
        candidate_fc = current_snapshot["F"]

        if report_baseline is not None:
            inbound_baseline = report_baseline["S"] + report_baseline["R"]
            fc_baseline = report_baseline["F"]
            baseline_source = "TODAY report" if today_snapshot is not None else "YESTERDAY report"
        else:
            # ERP Inbound is itself the protected S+R aggregate, so it is safe to
            # use as a component-level fallback floor. Main FBA cannot safely be
            # split into historical Core vs FC, so do not fabricate an FC baseline.
            inbound_baseline = max(current_inbound, 0)
            fc_baseline = None
            baseline_source = "current ERP Inbound (S+R aggregate)"

        protected_inbound = max(candidate_inbound, inbound_baseline)
        protected_fc = (
            max(candidate_fc, fc_baseline)
            if fc_baseline is not None
            else candidate_fc
        )
        main_target = reliable_core + protected_fc
        return main_target, protected_inbound, {
            "current_source": current_source,
            "baseline_source": baseline_source,
            "candidate_inbound": candidate_inbound,
            "candidate_fc": candidate_fc,
            "protected_inbound": protected_inbound,
            "protected_fc": protected_fc,
            "reliable_core": reliable_core,
            "fc_baseline_available": fc_baseline is not None,
        }

    # No trustworthy current Core snapshot exists. Do not manufacture a downward
    # current target from source absence. A yesterday-only report may still raise
    # a protected pool, but it cannot justify lowering current ERP stock.
    main_target = max(current_main, 0)
    inbound_target = max(current_inbound, 0)
    if yesterday_snapshot is not None:
        main_target = max(
            main_target, yesterday_snapshot["C"] + yesterday_snapshot["F"]
        )
        inbound_target = max(
            inbound_target, yesterday_snapshot["S"] + yesterday_snapshot["R"]
        )

    return main_target, inbound_target, {
        "current_source": "<none>",
        "baseline_source": "YESTERDAY report" if yesterday_snapshot is not None else "<none>",
        "candidate_inbound": None,
        "candidate_fc": None,
        "protected_inbound": inbound_target,
        "protected_fc": yesterday_snapshot["F"] if yesterday_snapshot is not None else None,
        "reliable_core": None,
        "fc_baseline_available": yesterday_snapshot is not None,
    }


def _build_protected_inventory_targets(
    today_source,
    yesterday_source,
    live_snapshots,
    live_invalid_asins,
    live_global_error,
    current_main_by_asin,
    current_inbound_by_asin,
):
    relevant_asins = (
        set(today_source["snapshots"])
        | set(yesterday_source["snapshots"])
        | set(today_source["invalid_asins"])
        | set(yesterday_source["invalid_asins"])
        | set(live_snapshots)
        | set(live_invalid_asins)
        | set(current_main_by_asin)
        | set(current_inbound_by_asin)
    )

    main_targets = {}
    inbound_targets = {}
    mode_by_asin = {}
    degradation_lines = []

    for asin in sorted(relevant_asins):
        today_snapshot = (
            today_source["snapshots"].get(asin) if today_source["available"] else None
        )
        yesterday_snapshot = (
            yesterday_source["snapshots"].get(asin)
            if yesterday_source["available"]
            else None
        )
        live_snapshot = live_snapshots.get(asin) if not live_global_error else None
        today_complete_snapshot = (
            today_snapshot if _snapshot_is_complete(today_snapshot) else None
        )
        yesterday_complete_snapshot = (
            yesterday_snapshot if _snapshot_is_complete(yesterday_snapshot) else None
        )
        current_main = int(current_main_by_asin.get(asin, 0) or 0)
        current_inbound = int(current_inbound_by_asin.get(asin, 0) or 0)

        if (
            yesterday_complete_snapshot is not None
            and today_complete_snapshot is not None
            and live_snapshot is not None
        ):
            mode = "YESTERDAY -> PROTECTED TODAY -> LIVE API"
            _, _, report_diagnostics = _protect_snapshot_transition(
                yesterday_complete_snapshot, today_complete_snapshot
            )
            protected_today = dict(today_complete_snapshot)
            for key in ("S", "R", "F"):
                protected_today[key] += report_diagnostics["carry"][key]
            main_target, inbound_target, diagnostics = _protect_snapshot_transition(
                protected_today, live_snapshot
            )
            if DEBUG:
                print(
                    f"[DEBUG] {asin} mode={mode} yesterday={yesterday_snapshot} "
                    f"today={today_snapshot} protected_today={protected_today} "
                    f"live={live_snapshot} first_carry={report_diagnostics['carry']} "
                    f"first_S->F/R->F={report_diagnostics['fc_matched']} "
                    f"second_S->R={diagnostics['shipped_to_receiving']} "
                    f"second_S->F/R->F={diagnostics['fc_matched']} "
                    f"warehouse_gain={diagnostics['warehouse_gain']} "
                    f"eligible={diagnostics['eligible']} matched={diagnostics['matched']} "
                    f"carry={diagnostics['carry']} main={main_target} inbound={inbound_target}"
                )

        elif today_complete_snapshot is not None and live_snapshot is not None:
            mode = "TODAY REPORT -> LIVE API"
            main_target, inbound_target, diagnostics = _protect_snapshot_transition(
                today_complete_snapshot, live_snapshot
            )
            if DEBUG:
                print(
                    f"[DEBUG] {asin} mode={mode} old={today_snapshot} "
                    f"new={live_snapshot} old_source=TODAY report "
                    f"{today_source['report'].get('reportId')} "
                    f"new_source=LIVE S->R={diagnostics['shipped_to_receiving']} "
                    f"S->F/R->F={diagnostics['fc_matched']} "
                    f"warehouse_gain={diagnostics['warehouse_gain']} "
                    f"eligible={diagnostics['eligible']} matched={diagnostics['matched']} "
                    f"carry={diagnostics['carry']} main={main_target} inbound={inbound_target}"
                )

        elif yesterday_complete_snapshot is not None and live_snapshot is not None:
            mode = "YESTERDAY REPORT -> LIVE API"
            main_target, inbound_target, diagnostics = _protect_snapshot_transition(
                yesterday_complete_snapshot, live_snapshot
            )
            if DEBUG:
                print(
                    f"[DEBUG] {asin} mode={mode} old={yesterday_snapshot} "
                    f"new={live_snapshot} old_source=YESTERDAY report "
                    f"{yesterday_source['report'].get('reportId')} "
                    f"new_source=LIVE S->R={diagnostics['shipped_to_receiving']} "
                    f"S->F/R->F={diagnostics['fc_matched']} "
                    f"warehouse_gain={diagnostics['warehouse_gain']} "
                    f"eligible={diagnostics['eligible']} matched={diagnostics['matched']} "
                    f"carry={diagnostics['carry']} main={main_target} inbound={inbound_target}"
                )

        elif (
            today_complete_snapshot is not None
            and yesterday_complete_snapshot is not None
        ):
            mode = "NORMAL TWO-REPORT"
            main_target, inbound_target, diagnostics = _protect_snapshot_transition(
                yesterday_complete_snapshot, today_complete_snapshot
            )
            old_source = (
                f"YESTERDAY report {yesterday_source['report'].get('reportId')}"
            )
            new_source = f"TODAY report {today_source['report'].get('reportId')}"
            if DEBUG:
                print(
                    f"[DEBUG] {asin} mode={mode} old={yesterday_snapshot} "
                    f"new={today_snapshot} old_source={old_source} new_source={new_source} "
                    f"S->R={diagnostics['shipped_to_receiving']} "
                    f"S->F/R->F={diagnostics['fc_matched']} "
                    f"warehouse_gain={diagnostics['warehouse_gain']} "
                    f"eligible={diagnostics['eligible']} matched={diagnostics['matched']} "
                    f"carry={diagnostics['carry']} main={main_target} inbound={inbound_target}"
                )

        else:
            mode = "PROBLEM-CATEGORY INCREASE-ONLY SAFETY MODE"
            main_target, inbound_target, diagnostics = _mode4_targets(
                asin,
                today_complete_snapshot,
                yesterday_complete_snapshot,
                live_snapshot,
                current_main,
                current_inbound,
            )
            if DEBUG:
                print(
                    f"[DEBUG] {asin} mode={mode} current_source={diagnostics['current_source']} "
                    f"baseline={diagnostics['baseline_source']} core={diagnostics['reliable_core']} "
                    f"candidate_inbound={diagnostics['candidate_inbound']} "
                    f"candidate_fc={diagnostics['candidate_fc']} "
                    f"protected_inbound={diagnostics['protected_inbound']} "
                    f"protected_fc={diagnostics['protected_fc']} "
                    f"current_main={current_main} current_inbound={current_inbound} "
                    f"main={main_target} inbound={inbound_target}"
                )

        base_mode = mode
        partial_overlays = []
        if _snapshot_is_complete(live_snapshot):
            for label, partial_snapshot in (
                ("YESTERDAY", yesterday_snapshot),
                ("TODAY", today_snapshot),
            ):
                if partial_snapshot is None or partial_snapshot.get("F") is not None:
                    continue
                (
                    partial_main,
                    partial_inbound,
                    partial_diagnostics,
                ) = _protect_partial_snapshot_transition(
                    partial_snapshot, live_snapshot
                )
                main_target = max(main_target, partial_main)
                inbound_target = max(inbound_target, partial_inbound)
                partial_overlays.append(label)
                if DEBUG:
                    print(
                        f"[DEBUG] {asin} partial_overlay={label} "
                        f"partial={partial_snapshot} live={live_snapshot} "
                        f"S->R={partial_diagnostics['shipped_to_receiving']} "
                        f"core_gain={partial_diagnostics['core_gain']} "
                        f"eligible={partial_diagnostics['eligible']} "
                        f"matched={partial_diagnostics['matched']} "
                        f"carry={partial_diagnostics['carry']} "
                        f"base_mode={base_mode} main={main_target} "
                        f"inbound={inbound_target}"
                    )

        if partial_overlays == ["YESTERDAY", "TODAY"]:
            mode = "PARTIAL YESTERDAY + PARTIAL TODAY (C/S/R) -> LIVE API"
        elif partial_overlays == ["YESTERDAY"]:
            mode = (
                "PARTIAL YESTERDAY (C/S/R) -> TODAY -> LIVE API"
                if today_complete_snapshot is not None
                else "PARTIAL YESTERDAY (C/S/R) -> LIVE API"
            )
        elif partial_overlays == ["TODAY"]:
            mode = (
                "YESTERDAY -> PARTIAL TODAY (C/S/R) -> LIVE API"
                if yesterday_complete_snapshot is not None
                else "PARTIAL TODAY (C/S/R) -> LIVE API"
            )

        main_targets[asin] = max(int(main_target), 0)
        inbound_targets[asin] = max(int(inbound_target), 0)
        mode_by_asin[asin] = mode

        expected_live_only = _is_expected_live_only_asin(
            asin,
            today_source,
            yesterday_source,
            live_snapshots,
            live_invalid_asins,
            live_global_error,
        )
        reasons = []
        for source in (today_source, yesterday_source):
            if asin in source["invalid_asins"]:
                reasons.append(_source_asin_reason(source, asin))
        if asin in live_invalid_asins:
            reasons.append(live_invalid_asins[asin])

        if (
            base_mode == "PROBLEM-CATEGORY INCREASE-ONLY SAFETY MODE"
            and not expected_live_only
            and live_snapshot is None
            and not live_global_error
        ):
            for source in (today_source, yesterday_source):
                if (
                    source["available"]
                    and asin not in source["snapshots"]
                    and asin not in source["invalid_asins"]
                ):
                    reasons.append(_source_asin_reason(source, asin))
            if asin not in live_snapshots and asin not in live_invalid_asins:
                reasons.append("ASIN ABSENT from LIVE API")

        reasons = [reason for reason in reasons if reason]
        if reasons:
            degradation_lines.append(
                f"ASIN {asin}: mode={mode}; " + "; ".join(reasons)
            )

    return main_targets, inbound_targets, mode_by_asin, degradation_lines


def _log_degraded_asins(lines):
    if not lines:
        return

    grouped_counts = defaultdict(int)
    for line in lines:
        mode_match = re.search(r"\bmode=([^;]+)", line)
        mode = mode_match.group(1) if mode_match else "<unknown mode>"
        categories = []
        for label in ("TODAY", "YESTERDAY", "LIVE API"):
            if f"ABSENT from {label}" in line:
                categories.append(f"absent from {label}")
        if any(
            marker in line
            for marker in (": missing ", ": blank ", ": malformed ", ": invalid ")
        ):
            categories.append("invalid or malformed source quantity")
        grouped_counts[(mode, tuple(categories or ["other ASIN-specific reason"]))] += 1

    representative_lines = lines[:40]
    log_lines = [
        f"Total affected ASINs: {len(lines)}",
        "Grouped reason/mode counts:",
    ]
    for (mode, categories), count in sorted(grouped_counts.items()):
        log_lines.append(
            f"- {mode} | {', '.join(categories)}: {count}"
        )
    log_lines.extend(["", "Representative ASIN lines (maximum 40):"])
    log_lines.extend(representative_lines)
    omitted_count = len(lines) - len(representative_lines)
    if omitted_count:
        log_lines.append(f"{omitted_count} additional ASINs omitted")

    _sync_error_section(
        "\n".join(log_lines),
        "FBA MYI Per-ASIN Degraded Protection",
    )


def _log_daily_report_errors(today_source, yesterday_source, reports, mode_by_asin):
    affected_sources = [
        source
        for source in (today_source, yesterday_source)
        if not source["available"] or source.get("partial")
    ]
    if not affected_sources:
        return

    mode_counts = defaultdict(int)
    for mode in mode_by_asin.values():
        mode_counts[mode] += 1
    issue_lines = []
    for source in affected_sources:
        if source.get("partial"):
            report = source.get("report") or {}
            issue_lines.append(
                f"{source['label']} expected {source['expected_date']}: "
                f"report {report.get('reportId', '<no-id>')}"
                f"@{report.get('createdTime', '<no-time>')} parsed partially; "
                f"missing headers={source.get('missing_headers') or []}; "
                f"unavailable components={source.get('unavailable_components') or []}; "
                f"partial valid ASIN snapshots={len(source['snapshots'])}; "
                f"invalid ASINs={len(source['invalid_asins'])}"
            )
        else:
            issue_lines.append(
                f"{source['label']} expected {source['expected_date']}: "
                f"{source['error'] or 'unavailable'}"
            )
    issue_text = "\n".join(issue_lines)
    _sync_error_section(
        f"{issue_text}\n"
        f"Discovered candidates: {_report_candidate_summary(reports)}\n"
        f"Per-ASIN operating modes: {dict(mode_counts)}",
        "FBA MYI Daily Report Protection Error",
    )


def _new_inbound_flow_diagnostics(asin_inbound, settings):
    """Create the run-local collector before any inventory documents are changed."""
    return {
        "active": False,
        "prep_warehouse": settings.custom_amazon_fba_staging_area,
        "finished_goods_warehouse": FINISHED_GOODS_WAREHOUSE,
        "inbound_warehouse": settings.custom_amazon_inbound_warehouse,
        "target_count": len(asin_inbound),
        "valid_target_count": 0,
        "positive_shortage_count": 0,
        "shortages_exceeding_prep_count": 0,
        "initial_short_after_prep_qty": 0,
        "drafts_inspected": 0,
        "drafts_eligible": 0,
        "drafts_revalidation_ineligible": 0,
        "drafts_debug_would_submit": 0,
        "drafts_attempted": 0,
        "drafts_submitted_verified": 0,
        "drafts_failed_submission": 0,
        "drafts_committed_unverified": 0,
        "unverified_draft_item_codes": [],
        "unverified_draft_scope_unknown": False,
        "unverified_draft_scope_errors": [],
        "submitted_finished_to_prep_qty": 0,
        "submitted_main_to_prep_qty": 0,
        "submitted_draft_net_prep_qty": 0,
        "prep_valid_row_count": 0,
        "prep_valid_row_qty": 0,
        "finished_valid_row_count": 0,
        "finished_valid_row_qty": 0,
        "aggregated_entry_name": "<none>",
        "aggregated_entry_status": "not created",
        "aggregated_item_count": 0,
        "aggregated_child_row_count": 0,
        "aggregated_sources": [],
        "prep_submitted_qty": 0,
        "finished_submitted_qty": 0,
        "reconciliation_shortage_count": 0,
        "reconciliation_shortage_qty": 0,
        "skipped_item_count": 0,
        "valuation_attempted": 0,
        "valuation_successful": 0,
        "valuation_failed": 0,
        "valuation_debug_drafts": 0,
        "trigger_reasons": {},
        "inventory_documents": {},
        "global_errors": [],
        "events": [],
        "items": {},
        "historical_debt": {
            "status": "not run",
            "lock_status": "not attempted",
            "context_original_count": 0,
            "actionable_original_count": 0,
            "actionable_bucket_count": 0,
            "original_debt_qty": 0,
            "linked_repayment_qty": 0,
            "manual_reduction_credit_qty": 0,
            "remaining_before_new_repayment_qty": 0,
            "second_pass_drafts_inspected": 0,
            "second_pass_drafts_eligible": 0,
            "second_pass_drafts_submitted": 0,
            "second_pass_draft_qty": 0,
            "second_pass_net_prep_qty": 0,
            "second_pass_draft_ids": [],
            "repayment_documents_created": 0,
            "repayment_document_ids": [],
            "prep_repayment_qty": 0,
            "finished_goods_repayment_qty": 0,
            "verified_repayment_qty": 0,
            "remaining_after_new_repayment_qty": 0,
            "actionable_original_ids": [],
            "manual_reconciliation_ids": [],
            "failure_examples": [],
        },
    }


def _concise_inventory_exception(exc):
    return f"{type(exc).__name__}: {str(exc).strip() or '<no message>'}"


def _record_inventory_trigger(diagnostics, code, summary, identifier=None, *, report_only=False):
    """Keep normal outcomes for the full report without treating them as errors."""
    if diagnostics is None:
        return
    try:
        triggers = diagnostics.setdefault("trigger_reasons", {})
        trigger = triggers.setdefault(
            code,
            {"summary": summary, "count": 0, "identifiers": []},
        )
        if not report_only:
            error = trigger.setdefault("error", {"summary": summary, "count": 0, "identifiers": []})
            if identifier is None or str(identifier) not in error["identifiers"]:
                error["count"] += 1
                if identifier is not None:
                    error["identifiers"].append(str(identifier))
        if identifier is None:
            trigger["count"] += 1
            return
        identifier = str(identifier)
        if identifier not in trigger["identifiers"]:
            trigger["identifiers"].append(identifier)
            trigger["count"] += 1
    except Exception:
        # Diagnostics must never affect inventory processing.
        return


def _upsert_inventory_document(
    diagnostics,
    doctype,
    document_id,
    purpose,
    origin,
    status,
    source_warehouses=None,
    target_warehouse=None,
    movement_quantity=None,
    affected_item_count=None,
    reconciliation_metrics=None,
    extra_details=None,
):
    """Register an inventory document once and update its final known state."""
    if diagnostics is None:
        return
    try:
        document_id = str(document_id or "<not assigned>")
        key = (doctype, document_id)
        if document_id == "<not assigned>":
            key = (
                doctype,
                document_id,
                purpose,
                tuple(sorted(source_warehouses or [])),
                target_warehouse,
            )
        documents = diagnostics.setdefault("inventory_documents", {})
        record = documents.setdefault(
            key,
            {
                "doctype": doctype,
                "document_id": document_id,
                "purpose": purpose,
                "origin": origin,
                "status": status,
                "source_warehouses": [],
                "target_warehouse": None,
                "movement_quantity": 0,
                "affected_item_count": 0,
                "changed_row_count": 0,
                "total_increase_qty": 0,
                "total_decrease_qty": 0,
                "net_quantity_delta": 0,
                "quantity_changed": False,
            },
        )
        record.update({
            "purpose": purpose,
            "origin": origin,
            "status": status,
        })
        for warehouse in source_warehouses or []:
            if warehouse and warehouse not in record["source_warehouses"]:
                record["source_warehouses"].append(warehouse)
        if target_warehouse is not None:
            record["target_warehouse"] = target_warehouse
        if movement_quantity is not None:
            record["movement_quantity"] = float(movement_quantity or 0)
        if affected_item_count is not None:
            record["affected_item_count"] = int(affected_item_count or 0)
        if reconciliation_metrics is not None:
            record.update(reconciliation_metrics)
        if extra_details:
            record.update(extra_details)
    except Exception:
        return


# Human-readable audit comments are separate from durable recovery/debt markers.
RECONCILIATION_EXPLANATION_MARKER = "AMAZON_RECONCILIATION_EXPLANATION_V1:"
RECONCILIATION_TRACE_MARKER = "AMAZON_RECONCILIATION_TRACE_V1:"
RECONCILIATION_COMMENT_MAX_BYTES = 50000


class _ReconciliationAuditRecoveryError(RuntimeError):
    """Optional comments cannot establish a trustworthy transaction boundary."""


def _reconciliation_audit_transaction_fatal(exc):
    """Do not hide connection loss, deadlocks or implicit transaction changes."""
    if isinstance(exc, _ReconciliationAuditRecoveryError):
        return True
    names = {cls.__name__ for cls in type(exc).__mro__}
    if names.intersection({"QueryDeadlockError", "QueryTimeoutError", "ImplicitCommitError",
                           "InterfaceError", "OperationalError", "ConnectionError"}):
        return True
    code = (getattr(exc, "args", ()) or (None,))[0]
    state = getattr(exc, "sqlstate", None) or getattr(exc, "pgcode", None)
    return code in (1213, 2006, 2013, 2055) or (isinstance(state, str) and
        (state.startswith("08") or state in ("40001", "40P01")))


def _reconciliation_discard_comment_notifications(document_name, attempted):
    """Remove only this failed attempt's standard queued Desk comment updates."""
    try:
        names = {comment.get("name") for comment in attempted if comment.get("name")}
        queue = getattr(frappe.local, "_realtime_log", None)
        if not names or not isinstance(queue, list):
            return
        def belongs(event):
            if not isinstance(event, (list, tuple)) or len(event) < 2 or event[0] != "docinfo_update":
                return False
            message = event[1]
            if not isinstance(message, dict) or message.get("key") != "comments" or message.get("action") not in ("add", "update"):
                return False
            row = message.get("doc")
            return isinstance(row, dict) and row.get("name") in names and row.get("reference_doctype") == "Stock Reconciliation" and row.get("reference_name") == document_name
        queue[:] = [event for event in queue if not belongs(event)]
    except Exception:
        # Cosmetic cleanup must not touch global callbacks or the SQL transaction.
        pass


def _reconciliation_comment_warning(document_name, exc):
    """Best-effort server warning only: no Error Log write, commit, or DB access."""
    try:
        import logging
        logging.getLogger(__name__).warning(
            "Readable reconciliation comments skipped for %s after savepoint rollback: %s: %s. "
            "Inventory processing may continue; durable machine evidence remains required.",
            str(document_name)[:160], type(exc).__name__, " ".join(str(exc).split())[:300])
    except Exception:
        # A diagnostic must not replace the recovered optional-comment failure.
        pass


def _reconciliation_audit_read(label, operation):
    """Isolate optional evidence reads, including database errors, with a savepoint."""
    import uuid as _audit_uuid
    point = "amazon_audit_read_" + _audit_uuid.uuid4().hex
    frappe.db.savepoint(point)
    try:
        return operation(), None
    except Exception as exc:
        # A failed inner rollback must not be mistaken for an optional read error.
        try:
            frappe.db.rollback(save_point=point)
        except Exception as recovery_error:
            raise _ReconciliationAuditRecoveryError(
                "Readable-comment evidence rollback failed; transaction recovery required") from recovery_error
        if _reconciliation_audit_transaction_fatal(exc):
            raise _ReconciliationAuditRecoveryError(
                "Readable-comment evidence read lost transaction certainty") from exc
        return None, label + ": unavailable (" + type(exc).__name__ + ")"


def _reconciliation_audit_text(value):
    """Bound one untrusted field; retain a visible omission indicator."""
    text = str(value) if value is not None else "unknown"
    if len(text) > 1500:
        return text[:1500] + " [field truncated; inspect source document]"
    return text


def _reconciliation_manufacture_candidates(item, company, batch=None, *, candidate_wos=None):
    """Bounded candidate context; even matching batch IDs do not allocate stock."""
    label = "matching batch" if batch else "same item across warehouses (no batch link)"
    filters = {"item_code": item, "docstatus": 1, "is_finished_item": 1}
    if batch:
        filters["batch_no"] = batch
    rows, error = _reconciliation_audit_read("Manufacturing candidates", lambda: frappe.get_all(
        "Stock Entry Detail", filters=filters,
        fields=["name", "parent", "item_code", "batch_no", "transfer_qty", "s_warehouse", "t_warehouse"],
        order_by="creation desc, name desc", limit_page_length=6))
    if error:
        return [error + "; upstream manufacture remains unknown."]
    lines = ["Upstream manufacturing search: " + label + ". Candidates do not establish a transfer-to-WO or reconciliation quantity allocation."]
    if not rows:
        lines.append("No manufacturing candidates returned in this search; provenance unknown.")
    if len(rows or []) > 5:
        lines.append("Only five recent manufacturing candidates inspected; additional history omitted.")
    for row in (rows or [])[:5]:
        entry, error = _reconciliation_audit_read("Manufacturing Stock Entry", lambda: frappe.get_doc("Stock Entry", row.get("parent")))
        if error:
            lines.append(error)
            continue
        if entry.get("company") != company or entry.get("docstatus") != 1 or entry.get("purpose") != "Manufacture":
            continue
        children = [child for child in entry.get("items") or [] if child.get("name") == row.get("name")
                    and child.get("item_code") == item and child.get("is_finished_item")
                    and (not batch or child.get("batch_no") == batch)]
        if len(children) != 1:
            lines.append("Manufacturing child changed or ambiguous; candidate unverified.")
            continue
        child = children[0]
        if candidate_wos is not None and entry.get("work_order"):
            candidate_wos.add(str(entry.get("work_order")))
        lines.append("Candidate manufacturing SE={}; output child={}; explicit WO={}; batch={}; output stock quantity={}; destination={}. Link basis: {}. Quantity reaching this reconciliation from this WO: unknown.".format(
            *[_reconciliation_audit_text(v) for v in (row.get("parent"), child.get("name"), entry.get("work_order"), child.get("batch_no"), child.get("transfer_qty"), child.get("t_warehouse"), label)]))
    return lines


def _reconciliation_trace_lines(document, evidence=None):
    """Document relationships, never physical provenance inferred from proximity."""
    lines = [
        "Trace evidence collected before submission; this is not verification of the new reconciliation.",
        "Each Case Club Work Order produces one batch, but later receipts/transfers can mix batches and Work Orders.",
        "Historical same-item movements are candidates only. Quantity allocated from each Work Order to this reconciliation is unknown unless explicit source evidence establishes it.",
        "FIFO receipt aging estimates residence; it does not prove physical identity. No WO is inferred from dates or quantity matches.",
    ]
    source = document.get(globals().get("INBOUND_DEBT_SOURCE_FIELD", "custom_amazon_inbound_debt_source_id"))
    if source:
        lines.append("Explicit debt-source reconciliation link: " + _reconciliation_audit_text(source) + "; not a WO provenance claim.")
    pairs = sorted({(str(row.get("item_code") or ""), str(row.get("warehouse") or ""))
                    for row in document.get("items") or []})
    # Bound database work independently of the number of reconciliation rows.
    for item, warehouse in pairs[:20]:
        lines.append("Item " + item + " @ " + warehouse + ":")
        rows, error = _reconciliation_audit_read("Stock Ledger history", lambda: frappe.get_all(
            "Stock Ledger Entry", filters={"item_code": item, "warehouse": warehouse,
                "company": document.get("company"), "is_cancelled": 0, "docstatus": 1},
            fields=["name", "voucher_type", "voucher_no", "voucher_detail_no", "posting_date",
                    "posting_time", "actual_qty", "qty_after_transaction", "batch_no"],
            order_by="posting_date desc, posting_time desc, creation desc, name desc", limit_page_length=11))
        if error:
            lines.append(error + "; receipt, transfer and WO links unknown.")
            if source:
                lines.append("WO(s): unknown; source ledger could not be read.")
            continue
        if not rows:
            lines.append("No matching submitted ledger rows returned; provenance unknown.")
        if len(rows or []) > 10:
            lines.append("Only the 10 most recent ledger rows are shown; older history omitted, not evidence of absence.")
        seen = set()
        work_orders = set()
        confirmed_receipt_wos = set()
        candidate_wos = set() if source else None
        upstream_searched = False
        for sle in (rows or [])[:10]:
            lines.append("SLE {name}; {posting_date} {posting_time}; {voucher_type} {voucher_no}; child {voucher_detail_no}; recorded actual_qty={actual_qty}; balance={qty_after_transaction}; batch={batch_no}".format(
                **{key: _reconciliation_audit_text(sle.get(key)) for key in
                   ("name", "posting_date", "posting_time", "voucher_type", "voucher_no", "voucher_detail_no", "actual_qty", "qty_after_transaction", "batch_no")}))
            if sle.get("voucher_type") == "Stock Reconciliation":
                lines.append("Reconciliation actual_qty is not assumed to be its quantity change; verified child/SLE reset evidence is required.")
            if sle.get("voucher_type") != "Stock Entry" or not sle.get("voucher_no") or sle.get("voucher_no") in seen:
                continue
            seen.add(sle.get("voucher_no"))
            entry, error = _reconciliation_audit_read("Stock Entry " + str(sle.get("voucher_no")),
                lambda: frappe.get_doc("Stock Entry", sle.get("voucher_no")))
            if error:
                lines.append(error)
                continue
            if entry.get("company") != document.get("company") or entry.get("docstatus") != 1:
                lines.append("Stock Entry company/status does not match submitted evidence; link unresolved.")
                continue
            children = [row for row in entry.get("items") or []
                        if row.get("name") == sle.get("voucher_detail_no") and row.get("item_code") == item
                        and warehouse in (row.get("s_warehouse"), row.get("t_warehouse"))]
            if len(children) != 1:
                lines.append("Exact Stock Entry child/warehouse link is missing or ambiguous; WO allocation unknown.")
                continue
            row = children[0]
            lines.append("Linked Stock Entry child: purpose={}; source={}; destination={}; stock quantity={}; batch={}; finished-output flag={}.".format(
                *[_reconciliation_audit_text(v) for v in (entry.get("purpose"), row.get("s_warehouse"), row.get("t_warehouse"), row.get("transfer_qty"), row.get("batch_no"), row.get("is_finished_item"))]))
            wo_name = entry.get("work_order")
            if not wo_name:
                lines.append("No explicit Work Order on this Stock Entry; allocated quantities unknown.")
                if not upstream_searched:
                    lines.extend(_reconciliation_manufacture_candidates(
                        item, document.get("company"), row.get("batch_no") or sle.get("batch_no"),
                        candidate_wos=candidate_wos))
                    upstream_searched = True
                continue
            work_orders.add(str(wo_name))
            lines.append("Explicit Stock Entry.work_order link: SE=" + _reconciliation_audit_text(sle.get("voucher_no")) + "; child=" + _reconciliation_audit_text(row.get("name")) + "; WO=" + _reconciliation_audit_text(wo_name) + ".")
            wo, error = _reconciliation_audit_read("Work Order " + str(wo_name), lambda: frappe.get_doc("Work Order", wo_name))
            if error:
                lines.append(error)
            elif wo.get("company") != document.get("company"):
                lines.append("Work Order company mismatch; manufacturing relationship unverified.")
            else:
                lines.append("Work Order production item={}; planned quantity={}; recorded produced quantity={}; status={}; docstatus={}. These are WO totals, not quantity attributed to this reconciliation.".format(
                    *[_reconciliation_audit_text(wo.get(k)) for k in ("production_item", "qty", "produced_qty", "status", "docstatus")]))
                if entry.get("purpose") != "Manufacture" or not row.get("is_finished_item") or wo.get("production_item") != item:
                    lines.append("This is not a confirmed matching manufacturing finished-output child; WO link alone does not establish item production.")
                elif (source and row.get("t_warehouse") == warehouse and wo.get("docstatus") == 1
                      and (sle.get("actual_qty") or 0) > 0):
                    confirmed_receipt_wos.add(str(wo_name))
        if not work_orders and not upstream_searched:
            lines.extend(_reconciliation_manufacture_candidates(
                item, document.get("company"), candidate_wos=candidate_wos))
        if source:
            if confirmed_receipt_wos:
                lines.append("WO(s) verified on manufacturing receipts: " +
                             _debt_wo_trace_ids(confirmed_receipt_wos) + "; repayment allocation unknown.")
            linked_only = work_orders - confirmed_receipt_wos
            if linked_only:
                lines.append("WO(s) linked on sampled Stock Entries, not verified as receipts: " +
                             _debt_wo_trace_ids(linked_only) + ".")
            candidates_only = candidate_wos - work_orders
            if candidates_only:
                lines.append("WO(s) from upstream manufacturing candidates only: " +
                             _debt_wo_trace_ids(candidates_only) + ".")
            if not work_orders and not candidate_wos:
                lines.append("WO(s): unknown; no explicit Work Order found in sampled evidence.")
        if len(work_orders) > 1:
            lines.append("Multiple Work Orders appear in sampled history: mixed/ambiguous provenance; no per-WO reconciliation allocation is supported.")
    if len(pairs) > 20:
        lines.append("Trace query budget reached: {} additional item/warehouse pairs were not queried; their trace is unknown. Proposed quantities are in the reconciliation item rows; explanation may be bounded.".format(len(pairs) - 20))
    return lines


def _debt_wo_trace_ids(work_orders):
    """Keep the per-item audit callout readable within the existing comment cap."""
    ordered = sorted(work_orders)
    summary = ", ".join(_reconciliation_short(name, 45) for name in ordered[:3])
    if len(ordered) > 3:
        summary += " (+{} more in sampled history)".format(len(ordered) - 3)
    return summary


def _reconciliation_short(value, limit=160):
    """One-line fields, visibly shortened; never render arbitrary nested JSON."""
    text = "unknown" if value is None else str(value)
    text = " ".join(text.split())
    return text if len(text) <= limit else text[:limit] + " [shortened]"


def _reconciliation_bounded_comment(marker, lines):
    """Cap the actual escaped UTF-8 content, preserving whole lines and notice."""
    import html
    prefix, suffix = marker + "<pre>", "</pre>"
    kept = []
    used = len((prefix + suffix).encode("utf-8"))
    # Reserve notice space even for hostile multibyte identifiers.
    for index, line in enumerate(lines):
        encoded = html.escape(str(line), quote=True)
        size = len(encoded.encode("utf-8")) + (1 if kept else 0)
        if used + size > RECONCILIATION_COMMENT_MAX_BYTES - 512:
            kept.append("SIZE LIMIT: {} remaining lines omitted; details unknown here. Source: reconciliation item rows and linked ERP documents; omitted caller evidence may not be retained. Prepared/proposed only, not proof of posting.".format(len(lines) - index))
            break
        kept.append(encoded)
        used += size
    content = prefix + "\n".join(kept) + suffix
    if len(content.encode("utf-8")) > RECONCILIATION_COMMENT_MAX_BYTES:
        raise ValueError("Readable reconciliation comment exceeded byte budget")
    return content


def _reconciliation_evidence_fields(value, prefix="", depth=0, remaining=None):
    """Bound traversal and retain explicit omissions, without JSON serialization."""
    import itertools
    if remaining is None:
        remaining = [64]
    if remaining[0] <= 0:
        return [prefix + ": nested evidence omitted (field budget)"]
    remaining[0] -= 1
    if isinstance(value, dict):
        count = len(value)
        entries = list(itertools.islice(value.items(), 16))
    elif isinstance(value, (list, tuple)):
        count = len(value)
        entries = list(itertools.islice(enumerate(value), 16))
    else:
        return [(prefix + "=" if prefix else "") + _reconciliation_short(value, 120)]
    if depth >= 4:
        return [prefix + ": {} nested entries omitted; inspect source".format(count)]
    output = []
    for key, child in entries[:16]:
        path = prefix + ("." if prefix else "") + _reconciliation_short(key, 60)
        if remaining[0] <= 0:
            output.append(prefix + ": remaining nested evidence omitted (field budget); inspect caller source")
            break
        output.extend(_reconciliation_evidence_fields(child, path, depth + 1, remaining))
    if count > 16:
        output.append(prefix + ": {} additional entries omitted; inspect source".format(count - 16))
    return output


def _reconciliation_explanation_lines(document, reason, before, evidence):
    short = _reconciliation_short
    # The document already owns quantities, valuation, batches, warehouse and
    # posting fields. Comments explain decisions rather than copying those rows.
    lines = ["Decision: " + short(reason, 500),
        "Caller observations collected before submission; not independent verification of posting. Quantities and document fields are on the reconciliation, not repeated here."]
    if evidence is None:
        lines.append("Decision evidence not supplied; unknown, not inferred.")
        return lines
    # Exact shared metadata is emitted once, not copied for every affected item.
    shared, item_lines = [], []
    def add_fields(value, label, budget=1000):
        fields = _reconciliation_evidence_fields(value)
        kept, used = [], 0
        import html
        for index, field in enumerate(fields):
            size = len(html.escape(field, quote=True).encode("utf-8")) + 2
            if used + size > budget:
                kept.append("{} evidence fields omitted; inspect source".format(len(fields) - index))
                break
            kept.append(field); used += size
        return short(label) + ": " + "; ".join(kept)
    if isinstance(evidence, dict):
        context = evidence.get("item_context")
        for key, value in evidence.items():
            if key != "item_context":
                shared.append(add_fields(value, key, 1200))
        seen = set()
        if isinstance(context, dict):
            modes = set()
            for raw in context.values():
                if isinstance(raw, dict):
                    nested = raw.get("amazon_decision_evidence")
                    modes.add(str(nested.get("mode") if isinstance(nested, dict) and "mode" in nested else raw.get("mode")))
            report_refs = {}
            for item, raw in context.items():
                if not isinstance(raw, dict):
                    item_lines.append(add_fields(raw, item)); continue
                data = dict(raw)
                nested = data.pop("amazon_decision_evidence", None)
                if isinstance(nested, dict):
                    data.update(nested)
                for key in ("mode", "snapshot_units", "live_observation_time", "fc_protection_hours", "transition_window_days", "live_global_error"):
                    if key == "mode" and len(modes) > 1:
                        continue
                    if key in data:
                        rendered = add_fields(data.pop(key), key)
                        if rendered not in seen:
                            shared.append(rendered); seen.add(rendered)
                sources = data.pop("report_sources", None)
                if isinstance(sources, (list, tuple)):
                    for src in sources[:4]:
                        if not isinstance(src, dict): continue
                        label = short(src.get("label"))
                        metadata = {k: v for k, v in src.items() if k != "snapshot"}
                        rendered = add_fields(metadata, "Report " + label)
                        if rendered not in report_refs:
                            report_refs[rendered] = "R" + str(len(report_refs) + 1)
                            shared.append(report_refs[rendered] + " " + rendered)
                        data[label + " " + report_refs[rendered] + " snapshot"] = src.get("snapshot")
                    if len(sources) > 4:
                        data["reports omitted"] = len(sources) - 4
                for duplicate in ("main_target", "inbound_target", "effective_main_target",
                                  "effective_inbound_target", "reconciliation_qty", "final_inbound_qty"):
                    data.pop(duplicate, None)
                item_lines.append(add_fields(data, item, max(100, min(700, 23000 // max(len(context), 1)))))
        elif context is not None:
            shared.append(add_fields(context, "item_context"))
    else:
        shared.append(add_fields(evidence, "evidence"))
    lines.append("Decision evidence: caller observations, not independently verified here; bounded per item.")
    lines.extend(shared)
    lines.extend(item_lines)
    return lines


def _reconciliation_compact_trace(lines):
    """Budget each queried item separately, prioritizing explicit relationships."""
    header = ["Trace collected before submission, not verification of this reconciliation.",
        "FIFO dates estimate residence, not physical identity. Candidate manufacture/WO matches do not allocate quantities; WO totals are not reconciled quantities.",
        "Sample only: up to 20 item/warehouse pairs, 10 ledger rows and 5 manufacture candidates per item; unknown/omitted is not absence."]
    sections, current = [], None
    for line in lines:
        if line.startswith("Item "):
            current = [line]; sections.append(current)
        elif current is not None:
            current.append(line)
        elif line.startswith("Explicit debt-source"):
            header.append(_reconciliation_short(line, 250))
    import html
    for section in sections:
        heading, details = section[0], section[1:]
        # Stable priority, with lookup/error/ambiguity warnings ahead of samples.
        priority = lambda text: (-1 if text.startswith("WO(s)") else
                                 0 if "Explicit Stock Entry.work_order" in text or text.startswith("Linked Stock Entry child:") else
                                 1 if any(word in text for word in ("unavailable", "ambiguous", "mismatch", "budget reached")) else
                                 2 if "Candidate manufacturing SE=" in text else 3 if text.startswith("SLE ") else 4)
        selected, used = [], 0
        for line in sorted(details, key=priority):
            # Shorten fields/verbosity but preserve an explicit shortening notice.
            text = _reconciliation_short(line, 330)
            size = len(html.escape(text, quote=True).encode("utf-8")) + 1
            if used + size <= 1000:
                selected.append(text); used += size
        header.append(_reconciliation_short(heading, 240))
        header.extend(selected)
        if len(selected) < len(details):
            header.append("{} trace lines omitted; source: this item's ERP ledger, Stock Entries and Work Orders. Allocation remains unknown.".format(len(details) - len(selected)))
    return header


def _orphan_readable_comment_contents(reason, evidence_rows):
    """Render two complete comments for the cleanup batch, without querying samples.

    These lines use already-verified ERP FIFO inputs, not candidate same-item
    manufacturing links. Refuse a batch that cannot fit complete evidence.
    """
    import html

    def field(value):
        return " ".join(str(value if value is not None else "unknown").split())

    explanation = [
        "Decision: " + field(reason),
        "Aged Prep and eligible Finished Goods only. Normal transfers and debt correction run first.",
        "Prepared before posting. Counts are ERP/FIFO estimates, not physical verification.",
        "Rows: {} | Total qty planned for removal: {:.12g}".format(
            len(evidence_rows), sum(row["removed"] for row in evidence_rows)),
    ]
    trace = [
        "Source receipts for every proposed cleanup row, from the ERP Stock Ledger.",
        "FIFO residence is an estimate; these links do not prove where the physical stock went.",
        "Receipts strictly older than 21 elapsed days only. Newer receipts are not removed.",
    ]
    warehouse = None
    for row in sorted(evidence_rows, key=lambda x: (x["warehouse"], x["item_code"])):
        if row["warehouse"] != warehouse:
            warehouse = row["warehouse"]
            heading = "Warehouse: " + field(warehouse)
            explanation.extend(("", heading))
            trace.extend(("", heading))
        item = field(row["item_code"])
        explanation.append("{}: before {} | remove {} | keep {} | aged receipts {}".format(
            item, field(row["before"]), field(row["removed"]), field(row["after"]), len(row["lots"])))
        trace.append("{} | evaluated {}".format(item, field(row["observed_at"])))
        for lot in row["lots"]:
            trace.append("  Qty {} | received {} | {} {} | ledger {}".format(
                field(lot["qty"]), field(lot["received_at"]), field(lot["voucher_type"]),
                field(lot["voucher_no"]), field(lot["ledger_entry"])))

    contents = {}
    for marker, lines in ((RECONCILIATION_EXPLANATION_MARKER, explanation),
                          (RECONCILIATION_TRACE_MARKER, trace)):
        content = marker + "<pre>" + "\n".join(html.escape(line, quote=True) for line in lines) + "</pre>"
        if len(content.encode("utf-8")) > RECONCILIATION_COMMENT_MAX_BYTES:
            raise ValueError("Complete orphan cleanup comment exceeds the 50,000-byte budget")
        contents[marker] = content
    return contents


def _attach_reconciliation_comments(document, reason, before=None, evidence=None):
    """Atomically attach two immutable readable comments; never commit or claim posting.

    Retry identity is the reconciliation plus each exact marker prefix. Existing
    readable comments are retained, and all older machine-readable comments remain
    untouched. Ordinary readable-comment failures roll back this whole attempt
    and warn without blocking inventory. Savepoint establishment, missing source
    documents, and rollback failures remain fatal; callers own stock recovery.
    Frappe savepoint rollback does not retract queued hooks. Standard Desk
    updates for this failed attempt are removed best-effort; custom hooks or
    unsupported notification formats may still emit a cosmetic refresh. Global
    callbacks are not cleared because they may also belong to inventory work.
    """
    import uuid as _audit_uuid
    if document.get("doctype") != "Stock Reconciliation" or not document.get("name"):
        raise ValueError("Audit comments require an inserted Stock Reconciliation")
    point = "amazon_audit_comments_" + _audit_uuid.uuid4().hex
    frappe.db.savepoint(point)
    attempted_comments = []
    try:
        # Serialize retries on this document, without introducing a commit.
        locked = frappe.db.sql("SELECT name FROM `tabStock Reconciliation` WHERE name=%s FOR UPDATE", (document.name,))
        if not locked:
            raise _ReconciliationAuditRecoveryError("Reconciliation disappeared before comment insertion")
        existing = frappe.get_all("Comment", filters={"reference_doctype": "Stock Reconciliation",
            "reference_name": document.name, "comment_type": "Comment"}, fields=["name", "content"], limit_page_length=0)
        markers = (RECONCILIATION_EXPLANATION_MARKER, RECONCILIATION_TRACE_MARKER)
        counts = {marker: sum(str(c.get("content") or "").startswith(marker) for c in existing) for marker in markers}
        if any(count > 1 for count in counts.values()):
            raise ValueError("Duplicate readable audit markers require review; no comments overwritten")
        present = {marker for marker, count in counts.items() if count == 1}
        if len(present) == 2:
            return
        orphan_rows = evidence.get("orphan_cleanup_rows") if isinstance(evidence, dict) else None
        orphan_comments = (_orphan_readable_comment_contents(reason, orphan_rows)
                           if orphan_rows is not None else None)
        explanation = (None if orphan_comments is not None else
                       _reconciliation_explanation_lines(document, reason, before or {}, evidence))
        for marker, lines in ((markers[0], explanation), (markers[1], None)):
            if marker in present:
                continue
            if orphan_comments is not None:
                content = orphan_comments[marker]
            else:
                if lines is None:
                    lines = _reconciliation_compact_trace(_reconciliation_trace_lines(document))
                content = _reconciliation_bounded_comment(marker, lines)
            comment = frappe.get_doc({"doctype": "Comment", "comment_type": "Comment",
                "reference_doctype": "Stock Reconciliation", "reference_name": document.name, "content": content})
            attempted_comments.append(comment)
            comment.insert(ignore_permissions=True)
            saved = frappe.get_doc("Comment", comment.name)
            if (saved.get("content") != content or saved.get("reference_name") != document.name
                    or saved.get("reference_doctype") != "Stock Reconciliation" or saved.get("comment_type") != "Comment"):
                raise ValueError("Readable reconciliation comment could not be verified")
    except Exception as exc:
        # No commit, full rollback, or stock mutation here. If rollback fails,
        # propagate it: continuing could post inventory in an unknown transaction.
        frappe.db.rollback(save_point=point)
        if _reconciliation_audit_transaction_fatal(exc):
            raise
        _reconciliation_discard_comment_notifications(document.name, attempted_comments)
        _reconciliation_comment_warning(document.name, exc)
        return


def _reconciliation_item_context(rows, states):
    """Only existing run evidence for affected items; no inferred provenance."""
    fields = ("asin", "target_inbound_qty", "main_target", "inbound_target",
              "eligible_draft_names", "draft_outcome", "draft_expected_qty",
              "submitted_prep_qty", "submitted_finished_qty",
              "aggregated_entry_name", "aggregated_outcome", "final_inbound_qty",
              "initial_inbound_qty", "fresh_inbound_qty", "reconciliation_qty",
              "amazon_decision_evidence")
    return {item: {key: states[item].get(key) for key in fields if key in states[item]}
            for item in sorted({row.get("item_code") for row in rows})
            if item in states}


def _reconciliation_quantity_metrics(items, current_quantities):
    """Summarize per-row proposed quantity changes without netting rows first."""
    deltas = []
    for row in items:
        key = (row["item_code"], row["warehouse"])
        current_qty = float(current_quantities[key])
        deltas.append(float(row.get("qty") or 0) - current_qty)
    changed_deltas = [delta for delta in deltas if abs(delta) > 1e-9]
    total_increase = sum(delta for delta in changed_deltas if delta > 0)
    total_decrease = sum(-delta for delta in changed_deltas if delta < 0)
    return {
        "changed_row_count": len(changed_deltas),
        "total_increase_qty": total_increase,
        "total_decrease_qty": total_decrease,
        "net_quantity_delta": sum(changed_deltas),
        "quantity_changed": bool(changed_deltas),
    }


def _record_inbound_flow_event(
    diagnostics,
    outcome,
    item_state=None,
    reason=None,
    document_name=None,
    quantity=0,
):
    """Record complete totals in memory; the logger truncates examples only."""
    if diagnostics is None:
        return
    try:
        diagnostics["active"] = True
        event = {
            "outcome": outcome,
            "reason": reason or "<none>",
            "document_name": document_name,
            "event_quantity": quantity or 0,
        }
        if item_state:
            for key in (
                "asin",
                "item_code",
                "target_inbound_qty",
                "initial_inbound_qty",
                "initial_prep_qty",
                "initial_finished_goods_qty",
                "initial_positive_shortage",
                "eligible_draft_names",
                "draft_outcome",
                "draft_expected_qty",
                "fresh_inbound_qty",
                "fresh_prep_qty",
                "fresh_finished_goods_qty",
                "requested_prep_qty",
                "valid_prep_row_qty",
                "submitted_prep_qty",
                "requested_finished_qty",
                "valid_finished_row_qty",
                "submitted_finished_qty",
                "aggregated_entry_name",
                "aggregated_outcome",
                "final_inbound_qty",
                "reconciliation_qty",
                "skipped",
            ):
                event[key] = item_state.get(key)
        diagnostics["events"].append(event)
    except Exception:
        # This collector is temporary diagnostics and must never affect stock.
        return


def _record_inbound_flow_global_error(diagnostics, message):
    if diagnostics is None:
        return
    try:
        diagnostics["active"] = True
        diagnostics["global_errors"].append(str(message))
    except Exception:
        return


def _log_temporary_consolidated_fallbacks_and_failures(
    today_source,
    yesterday_source,
    report_candidates,
    live_snapshots,
    live_invalid_asins,
    live_global_error,
    current_main_by_asin,
    current_inbound_by_asin,
    main_targets,
    inbound_targets,
    mode_by_asin,
    inbound_flow_diagnostics=None,
):
    """Temporarily consolidate source failures and non-normal per-ASIN modes."""
    try:
        MAX_ASIN_EXAMPLES_PER_GROUP = 10
        MAX_ASIN_EXAMPLES_TOTAL = 50
        normal_mode = "YESTERDAY -> PROTECTED TODAY -> LIVE API"
        known_modes = {
            normal_mode,
            "TODAY REPORT -> LIVE API",
            "YESTERDAY REPORT -> LIVE API",
            "NORMAL TWO-REPORT",
            "PROBLEM-CATEGORY INCREASE-ONLY SAFETY MODE",
            "YESTERDAY -> PARTIAL TODAY (C/S/R) -> LIVE API",
            "PARTIAL YESTERDAY (C/S/R) -> TODAY -> LIVE API",
            "PARTIAL YESTERDAY (C/S/R) -> LIVE API",
            "PARTIAL TODAY (C/S/R) -> LIVE API",
            "PARTIAL YESTERDAY + PARTIAL TODAY (C/S/R) -> LIVE API",
        }

        relevant_asins = sorted(
            set(mode_by_asin)
            | set(today_source["snapshots"])
            | set(yesterday_source["snapshots"])
            | set(today_source["invalid_asins"])
            | set(yesterday_source["invalid_asins"])
            | set(live_snapshots)
            | set(live_invalid_asins)
            | set(current_main_by_asin)
            | set(current_inbound_by_asin)
        )
        expected_live_only_asins = [
            asin
            for asin in relevant_asins
            if _is_expected_live_only_asin(
                asin,
                today_source,
                yesterday_source,
                live_snapshots,
                live_invalid_asins,
                live_global_error,
            )
        ]
        expected_live_only_set = set(expected_live_only_asins)

        def report_reason_and_category(source, asin):
            reason = _source_asin_reason(source, asin)
            if source["available"]:
                if asin in source["invalid_asins"]:
                    return reason, "ASIN invalid or malformed"
                if asin in source["snapshots"]:
                    return None, "valid source"
                if reason:
                    return reason, "ASIN absent"
                return None, "other recorded failure"

            error_text = str(source.get("error") or "")
            if error_text.startswith("Reports API discovery failed"):
                return reason, "source globally unavailable"
            return reason, "source report unavailable"

        def live_reason_and_category(asin):
            if live_global_error:
                return live_global_error, "source globally unavailable"
            if asin in live_invalid_asins:
                return live_invalid_asins[asin], "ASIN invalid or malformed"
            if asin not in live_snapshots:
                return "ASIN ABSENT from LIVE API", "ASIN absent"
            if live_snapshots.get(asin) is not None:
                return None, "valid source"
            return None, "other recorded failure"

        trigger_reasons = {}

        def add_trigger(code, text):
            trigger_reasons.setdefault(code, text)

        source_trigger_codes = {
            "TODAY": ("01", "03", "05", "07"),
            "YESTERDAY": ("02", "04", "06", "08"),
        }
        for source in (today_source, yesterday_source):
            unavailable_code, processing_code, partial_code, invalid_code = (
                source_trigger_codes[source["label"]]
            )
            report = source.get("report") or {}
            report_id = report.get("reportId", "<none>")
            if not source["available"]:
                add_trigger(
                    unavailable_code,
                    f"{source['label']} report unavailable: "
                    f"{source.get('error') or 'no usable report'}",
                )
                if source.get("report") and source.get("error"):
                    add_trigger(
                        processing_code,
                        f"{source['label']} report {report_id} failed during "
                        f"download, decryption, decoding, or parsing: "
                        f"{source['error']}",
                    )
            if source.get("partial"):
                add_trigger(
                    partial_code,
                    f"{source['label']} report {report_id} has a partial schema "
                    f"or unavailable inventory components: "
                    f"missing_headers={source.get('missing_headers') or []}; "
                    f"unavailable_components="
                    f"{source.get('unavailable_components') or []}",
                )
            if source["invalid_asins"]:
                add_trigger(
                    invalid_code,
                    f"{source['label']} report {report_id} contains "
                    f"{len(source['invalid_asins'])} invalid ASIN row(s)",
                )

        if live_global_error:
            add_trigger(
                "09",
                "LIVE inventory source is globally unavailable or incomplete: "
                + str(live_global_error),
            )
        if live_invalid_asins:
            add_trigger(
                "10",
                f"LIVE inventory source contains {len(live_invalid_asins)} "
                "invalid ASIN row(s)",
            )

        non_expected_asins = [
            asin for asin in relevant_asins if asin not in expected_live_only_set
        ]
        for source, code in ((today_source, "11"), (yesterday_source, "12")):
            absent = [
                asin
                for asin in non_expected_asins
                if source["available"]
                and asin not in source["snapshots"]
                and asin not in source["invalid_asins"]
            ]
            if absent:
                add_trigger(
                    code,
                    f"{len(absent)} non-expected ASIN(s) are absent from "
                    f"{source['label']} even though that source is available",
                )
        live_missing_or_invalid = [
            asin
            for asin in non_expected_asins
            if not live_global_error
            and (
                asin in live_invalid_asins
                or asin not in live_snapshots
                or not _snapshot_is_complete(live_snapshots.get(asin))
            )
        ]
        if live_missing_or_invalid:
            add_trigger(
                "13",
                f"{len(live_missing_or_invalid)} ASIN(s) required by the run "
                "are absent or invalid in LIVE",
            )

        mode_trigger_codes = {
            "TODAY REPORT -> LIVE API": "14",
            "YESTERDAY REPORT -> LIVE API": "15",
            "NORMAL TWO-REPORT": "16",
            "PARTIAL TODAY (C/S/R) -> LIVE API": "17",
            "PARTIAL YESTERDAY (C/S/R) -> LIVE API": "18",
            "YESTERDAY -> PARTIAL TODAY (C/S/R) -> LIVE API": "19",
            "PARTIAL YESTERDAY (C/S/R) -> TODAY -> LIVE API": "20",
            "PARTIAL YESTERDAY + PARTIAL TODAY (C/S/R) -> LIVE API": "21",
            "PROBLEM-CATEGORY INCREASE-ONLY SAFETY MODE": "22",
        }
        non_expected_mode_counts = defaultdict(int)
        for asin, mode in mode_by_asin.items():
            if asin not in expected_live_only_set:
                non_expected_mode_counts[mode] += 1
        for mode, code in mode_trigger_codes.items():
            count = non_expected_mode_counts.get(mode, 0)
            if count:
                explanation = (
                    " because LIVE was unavailable"
                    if mode == "NORMAL TWO-REPORT"
                    else ""
                )
                add_trigger(
                    code,
                    f"Mode {mode} was used for {count} non-expected ASIN(s)"
                    f"{explanation}",
                )

        flow = inbound_flow_diagnostics or {}
        full_report = _SYNC_FULL_REPORT.get()
        for code, trigger in sorted((flow.get("trigger_reasons") or {}).items()):
            if not full_report:
                trigger = trigger.get("error")
                if not trigger:
                    continue
            identifiers = sorted(trigger.get("identifiers") or [])
            detail = f"; occurrences={trigger.get('count', 0)}"
            if identifiers:
                detail += "; identifiers=" + ", ".join(identifiers)
            add_trigger(code, trigger.get("summary", code) + detail)

        if not full_report:
            lines = [f"[{code}] {detail}" for code, detail in sorted(trigger_reasons.items())]
            lines.extend(flow.get("global_errors") or [])
            lines.extend(flow.get("unverified_draft_scope_errors") or [])
            failure_outcomes = {
                "Item deliberately skipped to prevent double counting",
                "Submitted draft could not be verified",
                "Eligible draft failed submission",
                "Source valuation correction failed",
                "Transfer row construction failed",
                "Aggregated Stock Entry submission failed",
            }
            failure_examples = list(dict.fromkeys(
                f"{event['outcome']} ({event.get('document_name') or event.get('item_code') or '<run>'}): "
                f"{event.get('reason')}"
                for event in flow.get("events", []) if event.get("outcome") in failure_outcomes
            ))
            lines.extend(failure_examples[:MAX_INBOUND_FLOW_EXAMPLES_TOTAL])
            if len(failure_examples) > MAX_INBOUND_FLOW_EXAMPLES_TOTAL:
                lines.append(f"{len(failure_examples) - MAX_INBOUND_FLOW_EXAMPLES_TOTAL} more failure examples; trigger counts above include them.")
            lines.extend((flow.get("historical_debt") or {}).get("failure_examples") or [])
            lines.extend("FC-transfer error: " + value
                         for value in (flow.get("fc_transfer_window") or {}).get("errors", []))
            transition = flow.get("transition_window") or {}
            lines.extend("Transition error: " + value for value in transition.get("errors", []))
            for example in transition.get("outcome_recovery_failure_examples", []):
                lines.append("Outcome recovery failure evidence: "
                             + json.dumps(example, sort_keys=True, default=str))
            if lines:
                _sync_error_section("\n".join(dict.fromkeys(lines)), "FBA Inventory Failures")
            return

        mode_counts = defaultdict(int)
        for mode in mode_by_asin.values():
            mode_counts[mode] += 1
        all_modes = sorted(known_modes | set(mode_counts))
        genuine_non_normal_count = sum(
            count
            for mode, count in non_expected_mode_counts.items()
            if mode != normal_mode
        )

        def append_report_source_summary(lines, source):
            report = source.get("report") or {}
            label = source["label"]
            schema_status = (
                "partial"
                if source.get("partial")
                else "complete"
                if source["available"]
                else "unavailable"
            )
            full_snapshot_count = (
                len(source["snapshots"])
                if source["available"] and not source.get("partial")
                else 0
            )
            partial_snapshot_count = (
                len(source["snapshots"])
                if source.get("partial")
                else 0
            )
            lines.extend(
                [
                    f"{label} expected date: {source['expected_date']}",
                    f"{label} availability: {bool(source['available'])}",
                    f"{label} schema status: {schema_status}",
                    f"{label} selected report ID: {report.get('reportId', '<none>')}",
                    f"{label} createdTime: {report.get('createdTime', '<none>')}",
                    f"{label} processingStatus: {report.get('processingStatus', '<none>')}",
                    f"{label} has reportDocumentId: {bool(report.get('reportDocumentId'))}",
                    f"{label} parsed snapshot count: {len(source['snapshots'])}",
                    f"{label} full snapshot count: {full_snapshot_count}",
                    f"{label} partial snapshot count: {partial_snapshot_count}",
                    f"{label} missing headers: "
                    f"{source.get('missing_headers') or '<none>'}",
                    f"{label} unavailable components: "
                    f"{source.get('unavailable_components') or '<none>'}",
                    f"{label} invalid-ASIN count: {len(source['invalid_asins'])}",
                    f"{label} source error: {source.get('error') or '<none>'}",
                ]
            )

        lines = [
            "TEMPORARY CONSOLIDATED INVENTORY FALLBACK/FAILURE DIAGNOSTIC",
            f"Run timestamp (America/Los_Angeles): "
            f"{datetime.now(ZoneInfo('America/Los_Angeles')).isoformat()}",
            "",
            "REPORT TRIGGER REASONS",
        ]
        for number, code in enumerate(sorted(trigger_reasons), start=1):
            lines.append(f"{number}. {trigger_reasons[code]}")

        lines.extend(
            [
                "",
                "STOCK ENTRIES AND STOCK RECONCILIATIONS",
            ]
        )
        document_records = sorted(
            (flow.get("inventory_documents") or {}).values(),
            key=lambda record: (
                record.get("doctype", ""),
                record.get("document_id", ""),
                record.get("purpose", ""),
            ),
        )
        if not document_records:
            lines.append("- <none>")
        for record in document_records:
            source_warehouses = sorted(record.get("source_warehouses") or [])
            lines.extend(
                [
                    f"- DocType: {record['doctype']}",
                    f"  Document ID: {record['document_id']}",
                    f"  Purpose: {record['purpose']}",
                    f"  Origin: {record['origin']}",
                    f"  Final known status/outcome: {record['status']}",
                    *(["  Draft posting verification: " + json.dumps(
                        record["draft_posting_verification"], sort_keys=True, default=str)]
                      if record.get("draft_posting_verification") else []),
                    "  Source warehouse(s): "
                    + (", ".join(source_warehouses) or "<none>"),
                    f"  Target warehouse: "
                    f"{record.get('target_warehouse') or '<none>'}",
                    f"  Total relevant movement quantity: "
                    f"{record.get('movement_quantity', 0)}",
                    f"  Affected-item count: "
                    f"{record.get('affected_item_count', 0)}",
                ]
            )
            if record["doctype"] == "Stock Reconciliation":
                lines.extend(
                    [
                        f"  Changed-row count: "
                        f"{record.get('changed_row_count', 0)}",
                        f"  Total increase quantity: "
                        f"{record.get('total_increase_qty', 0)}",
                        f"  Total decrease quantity: "
                        f"{record.get('total_decrease_qty', 0)}",
                        f"  Net quantity delta: "
                        f"{record.get('net_quantity_delta', 0)}",
                        f"  Any quantity changed: "
                        f"{bool(record.get('quantity_changed'))}",
                    ]
                )
            if record.get("debt_source_reconciliation_id"):
                lines.extend(
                    [
                        f"  Historical Inbound debt source ID: "
                        f"{record['debt_source_reconciliation_id']}",
                        f"  Historical debt quantity removed from Prep: "
                        f"{record.get('debt_prep_qty', 0)}",
                        f"  Historical debt quantity removed from Finished Goods: "
                        f"{record.get('debt_finished_qty', 0)}",
                        f"  Total verified historical debt repayment: "
                        f"{record.get('debt_verified_qty', 0)}",
                        f"  Remaining debt for referenced reconciliation: "
                        f"{record.get('debt_remaining_qty', 0)}",
                        "  Relevant submitted Main/Finished Goods-source Stock Entries: "
                        + (
                            ", ".join(record.get("debt_relevant_draft_ids") or [])
                            or "<none>"
                        ),
                        "  Credited manual blank-ID reconciliations: "
                        + (
                            ", ".join(record.get("debt_manual_offsets") or [])
                            or "<none>"
                        ),
                    ]
                )
            if record.get("debt_source_reconciliation_ids"):
                lines.append(
                    "  Related historical Inbound debt source IDs: "
                    + ", ".join(record["debt_source_reconciliation_ids"])
                )

        lines.extend(
            [
            "",
            "COMPLETE RUN SUMMARY (totals and global errors are not truncated)",
            ]
        )
        append_report_source_summary(lines, today_source)
        lines.append("")
        append_report_source_summary(lines, yesterday_source)
        lines.extend(
            [
                "",
                f"LIVE valid snapshot count: {len(live_snapshots)}",
                f"LIVE invalid-ASIN count: {len(live_invalid_asins)}",
                f"LIVE global error: {live_global_error or '<none>'}",
                "",
            ]
        )
        lines.extend(["", *flow.get("reserved_future_supply_lines", []), "",
            "All discovered report candidates (complete; formatted with _report_candidate_summary()):"])
        sorted_candidates = sorted(
            report_candidates,
            key=lambda report: (
                str(report.get("createdTime") or ""),
                str(report.get("reportId") or ""),
                str(report.get("processingStatus") or ""),
            ),
        )
        if sorted_candidates:
            lines.extend(
                f"- {_report_candidate_summary([report])}"
                for report in sorted_candidates
            )
        else:
            lines.append("- <none>")

        lines.extend(["", "Complete per-ASIN operating-mode counts:"])
        lines.extend(f"- {mode}: {mode_counts.get(mode, 0)}" for mode in all_modes)
        expected_examples = expected_live_only_asins[:2]
        expected_examples_text = ", ".join(expected_examples) or "<none>"
        lines.extend(
            [
                f"Total ASINs using any genuine non-normal fallback/failure mode: "
                f"{genuine_non_normal_count}",
                f"Expected/non-failing LIVE-only ASIN coverage: "
                f"{len(expected_live_only_asins)} ASINs absent from both usable "
                f"reports but valid in LIVE; representative examples: "
                f"{expected_examples_text}",
                "",
                "GROUPED NON-NORMAL FALLBACKS/FAILURES",
                "Expected LIVE-only coverage is excluded from these groups and totals.",
                "Group totals are complete; representative examples alone are truncated.",
            ]
        )

        grouped_asins = defaultdict(list)
        reason_details = {}
        for asin in relevant_asins:
            if asin in expected_live_only_set:
                continue
            mode = mode_by_asin.get(asin, "<missing operating mode>")
            if mode == normal_mode:
                continue
            today_reason, today_category = report_reason_and_category(
                today_source, asin
            )
            yesterday_reason, yesterday_category = report_reason_and_category(
                yesterday_source, asin
            )
            live_reason, live_category = live_reason_and_category(asin)
            group_key = (
                mode,
                today_category,
                yesterday_category,
                live_category,
            )
            grouped_asins[group_key].append(asin)
            reason_details[asin] = (
                today_reason,
                yesterday_reason,
                live_reason,
            )

        examples_shown = 0
        if not grouped_asins:
            lines.append("- <none>")
        for group_number, group_key in enumerate(sorted(grouped_asins), start=1):
            mode, today_category, yesterday_category, live_category = group_key
            group_asins = sorted(grouped_asins[group_key])
            remaining_example_capacity = max(
                MAX_ASIN_EXAMPLES_TOTAL - examples_shown, 0
            )
            example_count = min(
                len(group_asins),
                MAX_ASIN_EXAMPLES_PER_GROUP,
                remaining_example_capacity,
            )
            example_asins = group_asins[:example_count]

            lines.extend(
                [
                    "",
                    f"Fallback/failure group {group_number}",
                    f"Mode: {mode}",
                    f"TODAY reason category: {today_category}",
                    f"YESTERDAY reason category: {yesterday_category}",
                    f"LIVE reason category: {live_category}",
                    f"Total ASINs in group: {len(group_asins)}",
                ]
            )

            for asin in example_asins:
                today_reason, yesterday_reason, live_reason = reason_details[asin]
                lines.extend(
                    [
                        f"  Representative ASIN: {asin}",
                        f"    Exact selected mode: {mode}",
                    ]
                )
                if today_reason:
                    lines.append(f"    Exact TODAY reason: {today_reason}")
                if yesterday_reason:
                    lines.append(
                        f"    Exact YESTERDAY reason: {yesterday_reason}"
                    )
                if live_reason:
                    lines.append(f"    Exact LIVE reason: {live_reason}")
                today_snapshot = today_source["snapshots"].get(asin)
                yesterday_snapshot = yesterday_source["snapshots"].get(asin)
                live_snapshot = live_snapshots.get(asin)
                if today_snapshot is not None:
                    lines.append(
                        "    TODAY snapshot: "
                        + json.dumps(today_snapshot, sort_keys=True)
                    )
                if yesterday_snapshot is not None:
                    lines.append(
                        "    YESTERDAY snapshot: "
                        + json.dumps(yesterday_snapshot, sort_keys=True)
                    )
                if live_snapshot is not None:
                    lines.append(
                        "    LIVE snapshot: "
                        + json.dumps(live_snapshot, sort_keys=True)
                    )
                lines.extend(
                    [
                        f"    Current ERP Main FBA quantity: "
                        f"{int(current_main_by_asin.get(asin, 0) or 0)}",
                        f"    Current ERP Inbound quantity: "
                        f"{int(current_inbound_by_asin.get(asin, 0) or 0)}",
                        f"    Final calculated Main FBA target: "
                        f"{main_targets.get(asin, '<missing>')}",
                        f"    Final calculated Inbound target: "
                        f"{inbound_targets.get(asin, '<missing>')}",
                    ]
                )

            examples_shown += example_count
            omitted_count = len(group_asins) - example_count
            if omitted_count:
                if example_count == 0:
                    lines.append(
                        "TRUNCATED: no ASIN examples shown for this group because "
                        "the overall 50-ASIN diagnostic limit was reached."
                    )
                elif example_count < min(
                    len(group_asins), MAX_ASIN_EXAMPLES_PER_GROUP
                ):
                    lines.append(
                        f"TRUNCATED: showing {example_count} of {len(group_asins)} "
                        f"ASINs in this fallback group; {omitted_count} additional "
                        "ASINs omitted because the overall 50-ASIN diagnostic limit "
                        "was reached."
                    )
                else:
                    lines.append(
                        f"TRUNCATED: showing {example_count} of {len(group_asins)} "
                        f"ASINs in this fallback group; {omitted_count} additional "
                        "ASINs omitted."
                    )

        lines.extend(
            [
                "",
                f"Detailed representative ASIN examples shown: {examples_shown}",
                f"Per-group example limit: {MAX_ASIN_EXAMPLES_PER_GROUP}",
                f"Overall example limit: {MAX_ASIN_EXAMPLES_TOTAL}",
            ]
        )

        flow = inbound_flow_diagnostics or {}
        lines.extend(
            [
                "",
                "FINISHED GOODS / PREP / INBOUND FLOW SUMMARY",
                "Summary totals are complete and are not truncated.",
                f"Configured Prep warehouse: {flow.get('prep_warehouse', '<unavailable>')}",
                f"Exact Finished Goods warehouse: "
                f"{flow.get('finished_goods_warehouse', FINISHED_GOODS_WAREHOUSE)}",
                f"Configured Inbound warehouse: "
                f"{flow.get('inbound_warehouse', '<unavailable>')}",
                f"Number of valid Inbound targets: {flow.get('valid_target_count', 0)}",
                f"Number of positive Inbound shortages: "
                f"{flow.get('positive_shortage_count', 0)}",
                f"Number of shortages initially exceeding available Prep: "
                f"{flow.get('shortages_exceeding_prep_count', 0)}",
                f"Total quantity initially short after available Prep: "
                f"{flow.get('initial_short_after_prep_qty', 0)}",
                f"Draft Stock Entries inspected: {flow.get('drafts_inspected', 0)}",
                f"Draft Stock Entries found eligible: {flow.get('drafts_eligible', 0)}",
                f"Drafts becoming ineligible during pre-submit revalidation: "
                f"{flow.get('drafts_revalidation_ineligible', 0)}",
                f"Drafts that would be submitted in DEBUG mode: "
                f"{flow.get('drafts_debug_would_submit', 0)}",
                f"Draft submissions actually attempted: {flow.get('drafts_attempted', 0)}",
                f"Drafts successfully submitted and verified: "
                f"{flow.get('drafts_submitted_verified', 0)}",
                f"Drafts failing submission: {flow.get('drafts_failed_submission', 0)}",
                f"Committed drafts whose submitted state could not be verified: "
                f"{flow.get('drafts_committed_unverified', 0)}",
                f"Items held from both passes after uncertain whole-draft movement: "
                f"{len(flow.get('unverified_draft_item_codes') or [])}; examples: "
                + ", ".join((flow.get('unverified_draft_item_codes') or [])[:10]),
                f"All further stock processing stopped for unknown draft impact: "
                f"{bool(flow.get('unverified_draft_scope_unknown'))}",
                "Draft impact evidence errors: " + "; ".join(
                    (flow.get("unverified_draft_scope_errors") or [])[:10]),
                "Draft impact holds are run-local; after an unverified outcome, "
                "review the named Stock Entry and ledger before the next sync run.",
                f"Total submitted Finished Goods to Prep quantity: "
                f"{flow.get('submitted_finished_to_prep_qty', 0)}",
                f"Total submitted Main Warehouse to Prep quantity: {flow.get('submitted_main_to_prep_qty', 0)}",
                f"Total verified draft net Prep change: {flow.get('submitted_draft_net_prep_qty', 0)}",
                f"Valid Prep to Inbound rows: {flow.get('prep_valid_row_count', 0)}; "
                f"quantity: {flow.get('prep_valid_row_qty', 0)}",
                f"Valid Finished Goods to Inbound rows: "
                f"{flow.get('finished_valid_row_count', 0)}; "
                f"quantity: {flow.get('finished_valid_row_qty', 0)}",
                f"Aggregated Inbound Stock Entry name: "
                f"{flow.get('aggregated_entry_name', '<none>')}",
                f"Aggregated Inbound Stock Entry final status: "
                f"{flow.get('aggregated_entry_status', 'not created')}",
                f"Aggregated Inbound Stock Entry item count: "
                f"{flow.get('aggregated_item_count', 0)}",
                f"Aggregated Inbound Stock Entry child-row count: "
                f"{flow.get('aggregated_child_row_count', 0)}",
                "Aggregated source warehouses: "
                + (", ".join(flow.get("aggregated_sources") or []) or "<none>"),
                "Aggregated source mode: "
                + (
                    "both Prep and Finished Goods"
                    if len(flow.get("aggregated_sources") or []) == 2
                    else "one source warehouse"
                    if len(flow.get("aggregated_sources") or []) == 1
                    else "no source rows"
                ),
                f"Prep quantity successfully submitted: "
                f"{flow.get('prep_submitted_qty', 0)}",
                f"Finished Goods quantity successfully submitted: "
                f"{flow.get('finished_submitted_qty', 0)}",
                f"Shortages handed to final Inbound Stock Reconciliation: "
                f"{flow.get('reconciliation_shortage_count', 0)}; "
                f"quantity: {flow.get('reconciliation_shortage_qty', 0)}",
                f"Items deliberately skipped because quantities could not be verified: "
                f"{flow.get('skipped_item_count', 0)}",
                f"Valuation corrections attempted: {flow.get('valuation_attempted', 0)}",
                f"Valuation corrections successful: {flow.get('valuation_successful', 0)}",
                f"Valuation corrections failed: {flow.get('valuation_failed', 0)}",
                f"Valuation corrections left as DEBUG drafts: "
                f"{flow.get('valuation_debug_drafts', 0)}",
                "Concise global errors:",
            ]
        )
        global_errors = flow.get("global_errors") or []
        if global_errors:
            lines.extend(f"- {error}" for error in global_errors)
        else:
            lines.append("- <none>")

        debt = flow.get("historical_debt") or {}
        lines.extend(
            [
                "",
                "HISTORICAL SYNTHETIC INBOUND DEBT REPAYMENT SUMMARY",
                "Summary totals are complete and are not truncated.",
                f"Actionable original ages: 1-{INBOUND_DEBT_LOOKBACK_DAYS} prior calendar days; "
                "attribution: complete verified history for relevant items; "
                f"manual-credit event age limit: {INBOUND_DEBT_LOOKBACK_DAYS} days.",
                f"Phase status: {debt.get('status', 'not run')}",
                f"Distributed lock status: "
                f"{debt.get('lock_status', 'not attempted')}",
                f"Original reconciliations inspected as attribution context: "
                f"{debt.get('context_original_count', 0)}",
                f"Actionable original reconciliation count: "
                f"{debt.get('actionable_original_count', 0)}",
                f"Actionable debt bucket count: "
                f"{debt.get('actionable_bucket_count', 0)}",
                f"Original actionable positive Inbound debt quantity: "
                f"{debt.get('original_debt_qty', 0)}",
                f"Previously verified linked repayment quantity: "
                f"{debt.get('linked_repayment_qty', 0)}",
                f"Credited manual blank-ID source reduction quantity: "
                f"{debt.get('manual_reduction_credit_qty', 0)}",
                f"Remaining actionable debt before this run's repayment: "
                f"{debt.get('remaining_before_new_repayment_qty', 0)}",
                f"Second-pass draft Stock Entries inspected: "
                f"{debt.get('second_pass_drafts_inspected', 0)}",
                f"Second-pass draft Stock Entries found eligible: "
                f"{debt.get('second_pass_drafts_eligible', 0)}",
                f"Second-pass draft Stock Entries submitted and verified: "
                f"{debt.get('second_pass_drafts_submitted', 0)}",
                f"Second-pass whole-draft stock quantity submitted (all destinations): "
                f"{debt.get('second_pass_draft_qty', 0)}",
                f"Second-pass verified net Prep increase: {debt.get('second_pass_net_prep_qty', 0)}",
                "Second-pass submitted draft IDs: "
                + (
                    ", ".join(debt.get("second_pass_draft_ids") or [])
                    or "<none>"
                ),
                f"Historical debt repayment reconciliations created: "
                f"{debt.get('repayment_documents_created', 0)}",
                "Historical debt repayment reconciliation IDs: "
                + (
                    ", ".join(debt.get("repayment_document_ids") or [])
                    or "<none>"
                ),
                f"Verified historical debt removed from Prep: "
                f"{debt.get('prep_repayment_qty', 0)}",
                f"Verified historical debt removed from Finished Goods: "
                f"{debt.get('finished_goods_repayment_qty', 0)}",
                f"Total verified historical debt repayment: "
                f"{debt.get('verified_repayment_qty', 0)}",
                f"Remaining actionable debt after this run's repayment: "
                f"{debt.get('remaining_after_new_repayment_qty', 0)}",
                "Actionable original reconciliation IDs: "
                + (
                    ", ".join(debt.get("actionable_original_ids") or [])
                    or "<none>"
                ),
                "Manual blank-ID reconciliation IDs credited: "
                + (
                    ", ".join(debt.get("manual_reconciliation_ids") or [])
                    or "<none>"
                ),
                "Bounded failure examples:",
            ]
        )
        debt_failure_examples = debt.get("failure_examples") or []
        if debt_failure_examples:
            lines.extend(f"- {example}" for example in debt_failure_examples)
        else:
            lines.append("- <none>")

        lines.extend(_older_context_debt_report_lines(debt.get("older_context_review")))

        lines.extend(
            [
                "",
                "GROUPED FINISHED GOODS / PREP / INBOUND FLOW DETAILS",
                "Group totals are complete; representative examples and document names are truncated.",
            ]
        )
        grouped_flow_events = defaultdict(list)
        for event in flow.get("events") or []:
            grouped_flow_events[(event["outcome"], event["reason"])].append(event)

        flow_examples_shown = 0
        if not grouped_flow_events:
            lines.append("- <none>")
        for group_number, group_key in enumerate(sorted(grouped_flow_events), start=1):
            outcome, reason = group_key
            group_events = grouped_flow_events[group_key]
            document_names = sorted({
                event["document_name"]
                for event in group_events
                if event.get("document_name")
            })
            shown_document_names = document_names[:MAX_DOCUMENT_NAMES_PER_GROUP]
            remaining_capacity = max(
                MAX_INBOUND_FLOW_EXAMPLES_TOTAL - flow_examples_shown, 0
            )
            item_events = [event for event in group_events if event.get("item_code")]
            example_count = min(
                len(item_events),
                MAX_INBOUND_FLOW_EXAMPLES_PER_GROUP,
                remaining_capacity,
            )
            example_events = item_events[:example_count]
            group_quantity = sum(
                event.get("event_quantity", 0) or 0 for event in group_events
            )
            lines.extend(
                [
                    "",
                    f"Inbound-flow group {group_number}",
                    f"Outcome: {outcome}",
                    f"Reason: {reason}",
                    f"Total recorded outcomes in group: {len(group_events)}",
                    f"Total affected item count in group: "
                    f"{len({event.get('item_code') for event in item_events})}",
                    f"Total outcome quantity in group: {group_quantity}",
                    "Representative document names: "
                    + (", ".join(shown_document_names) or "<none>"),
                ]
            )
            omitted_documents = len(document_names) - len(shown_document_names)
            if omitted_documents:
                lines.append(
                    f"TRUNCATED: showing {len(shown_document_names)} of "
                    f"{len(document_names)} document names in this group; "
                    f"{omitted_documents} additional document names omitted."
                )

            for event in example_events:
                final_item_state = (flow.get("items") or {}).get(
                    event.get("item_code"), {}
                )
                event = dict(event)
                event.update(final_item_state)
                eligible_names = event.get("eligible_draft_names") or []
                eligible_name_text = (
                    ", ".join(eligible_names[:MAX_DOCUMENT_NAMES_PER_GROUP])
                    or "<none>"
                )
                if len(eligible_names) > MAX_DOCUMENT_NAMES_PER_GROUP:
                    eligible_name_text += (
                        f"; TRUNCATED: {len(eligible_names) - MAX_DOCUMENT_NAMES_PER_GROUP} "
                        "additional eligible draft names omitted"
                    )
                lines.extend(
                    [
                        f"  Representative ASIN: {event.get('asin') or '<none>'}",
                        f"    ERP item code: {event.get('item_code')}",
                        f"    Target Inbound quantity: {event.get('target_inbound_qty')}",
                        f"    Initial Inbound quantity: {event.get('initial_inbound_qty')}",
                        f"    Initial Prep quantity: {event.get('initial_prep_qty')}",
                        f"    Initial Finished Goods quantity: "
                        f"{event.get('initial_finished_goods_qty')}",
                        f"    Initial positive shortage: "
                        f"{event.get('initial_positive_shortage')}",
                        f"    Eligible draft Stock Entries: {eligible_name_text}",
                        f"    Draft status/outcome: {event.get('draft_outcome') or '<none>'}",
                        f"    Draft verified net Prep change: "
                        f"{event.get('draft_expected_qty') or 0}",
                        f"    Fresh post-draft Inbound quantity: {event.get('fresh_inbound_qty')}",
                        f"    Fresh post-draft Prep quantity: {event.get('fresh_prep_qty')}",
                        f"    Fresh post-draft Finished Goods quantity: "
                        f"{event.get('fresh_finished_goods_qty')}",
                        f"    Requested Prep transfer quantity: "
                        f"{event.get('requested_prep_qty') or 0}",
                        f"    Quantity represented by valid Prep rows: "
                        f"{event.get('valid_prep_row_qty') or 0}",
                        f"    Successfully submitted Prep quantity: "
                        f"{event.get('submitted_prep_qty') or 0}",
                        f"    Requested Finished Goods transfer quantity: "
                        f"{event.get('requested_finished_qty') or 0}",
                        f"    Quantity represented by valid Finished Goods rows: "
                        f"{event.get('valid_finished_row_qty') or 0}",
                        f"    Successfully submitted Finished Goods quantity: "
                        f"{event.get('submitted_finished_qty') or 0}",
                        f"    Aggregated Stock Entry: "
                        f"{event.get('aggregated_entry_name') or '<none>'}",
                        f"    Aggregated outcome: "
                        f"{event.get('aggregated_outcome') or '<none>'}",
                        f"    Final freshly read Inbound quantity: "
                        f"{event.get('final_inbound_qty')}",
                        f"    Quantity handed to Inbound Stock Reconciliation: "
                        f"{event.get('reconciliation_qty') or 0}",
                        f"    Deliberately skipped: {bool(event.get('skipped'))}",
                        f"    Exact concise reason: {event.get('reason')}",
                    ]
                )

            flow_examples_shown += example_count
            omitted_items = len(item_events) - example_count
            if omitted_items:
                lines.append(
                    f"TRUNCATED: showing {example_count} of {len(item_events)} "
                    f"items in this group; {omitted_items} additional items omitted."
                )

        lines.extend(_fc_transfer_report_lines(inbound_flow_diagnostics))
        lines.extend(_transition_report_lines(inbound_flow_diagnostics))
        lines.extend(
            [
                "",
                f"Detailed inbound-flow examples shown: {flow_examples_shown}",
                f"Inbound-flow per-group example limit: "
                f"{MAX_INBOUND_FLOW_EXAMPLES_PER_GROUP}",
                f"Inbound-flow overall example limit: "
                f"{MAX_INBOUND_FLOW_EXAMPLES_TOTAL}",
                f"Document-name per-group limit: {MAX_DOCUMENT_NAMES_PER_GROUP}",
            ]
        )
        _sync_error_section(
            "\n".join(lines),
            "amazon sync temporary consolidated fallback and failure log",
        )
    except Exception:
        # Temporary diagnostics must never change or abort the inventory sync.
        return


# ──────────────────────────────────────────
# Inbound Processing
# ──────────────────────────────────────────
def _read_bin_actual_qty(item_code, warehouse):
    return float(
        frappe.db.get_value(
            "Bin",
            {"item_code": item_code, "warehouse": warehouse},
            "actual_qty",
        )
        or 0
    )


def _stock_entry_item_quantities(stock_entry):
    quantities = defaultdict(float)
    for row in stock_entry.items or []:
        quantities[row.item_code] += float(row.qty or 0)
    return dict(quantities)


def _prep_draft_posting_mode(value):
    """Read ERP's Edit Posting Date and Time checkbox without truthy strings."""
    if value in (None, False, 0, "", "0"):
        return 0
    if value in (True, 1, "1"):
        return 1
    raise ValueError(f"Invalid transfer set_posting_time value: {value!r}")


def _prep_draft_posting_datetime(posting_date, posting_time, label):
    """Normalize SQL date/time values to ERP's site-local naive datetime."""
    if posting_date in (None, "") or posting_time in (None, ""):
        raise ValueError(f"{label}: missing posting date/time")
    date_value = frappe.utils.getdate(posting_date)
    time_value = frappe.utils.get_timedelta(posting_time)
    if not isinstance(time_value, timedelta) or not timedelta(0) <= time_value < timedelta(days=1):
        raise ValueError(f"{label}: invalid posting time {posting_time!r}")
    return datetime.combine(date_value, datetime.min.time()) + time_value


def _prep_draft_movement_plan(stock_entry, prep_wh):
    """Read the whole draft in stock units; relevance is separate from effects."""
    effects, item_totals, qualifying, prep_sources = (defaultdict(float) for _ in range(4))
    signature, sources, targets = [], set(), set()
    if not stock_entry.items:
        raise ValueError("Transfer draft has no child rows")
    for row in stock_entry.items:
        if not row.item_code or not row.s_warehouse or not row.t_warehouse:
            raise ValueError("Transfer child is missing item/source/destination")
        if row.s_warehouse == row.t_warehouse:
            raise ValueError("Transfer child source equals destination")
        def positive(value, field):
            if value is None or isinstance(value, bool):
                raise ValueError("Missing/invalid transfer " + field)
            number = float(value)
            if not math.isfinite(number) or number <= 0:
                raise ValueError("Nonpositive/nonfinite transfer " + field)
            return number
        qty = positive(row.qty, "qty")
        factor = positive(row.conversion_factor, "conversion_factor")
        calculated = qty * factor
        if not math.isfinite(calculated):
            raise ValueError("Nonfinite transfer stock quantity")
        stock_qty = (calculated if row.transfer_qty is None
                     else positive(row.transfer_qty, "transfer_qty"))
        if abs(stock_qty - calculated) > INBOUND_DEBT_QTY_TOLERANCE:
            raise ValueError("Transfer stock quantity disagrees with qty/conversion factor")
        source, target, item = row.s_warehouse, row.t_warehouse, row.item_code
        signature.append((item, source, target, stock_qty))
        sources.add(source)
        targets.add(target)
        effects[(item, source)] -= stock_qty
        effects[(item, target)] += stock_qty
        item_totals[item] += stock_qty
        if target == prep_wh:
            prep_sources[source] += stock_qty
            if source in (FINISHED_GOODS_WAREHOUSE, MAIN_TO_PREP_SOURCE_WAREHOUSE):
                qualifying[item] += stock_qty
    if any(not math.isfinite(value) for value in list(effects.values()) + list(item_totals.values())):
        raise ValueError("Nonfinite aggregate transfer stock quantity")
    if not math.isfinite(sum(item_totals.values())):
        raise ValueError("Nonfinite total transfer stock quantity")
    if len(sources) != 1 or not sources <= {FINISHED_GOODS_WAREHOUSE, MAIN_TO_PREP_SOURCE_WAREHOUSE}:
        raise ValueError("Transfer draft must have one homogeneous Main or Finished Goods source")
    posting_mode = _prep_draft_posting_mode(getattr(stock_entry, "set_posting_time", None))
    posting_time = getattr(stock_entry, "posting_time", None)
    if posting_mode:
        # An explicit backdate must be complete before we attempt submission.
        _prep_draft_posting_datetime(stock_entry.posting_date, posting_time, "Draft")
    return {"effects": dict(effects), "signature": sorted(signature),
        "company": stock_entry.company, "posting_date": str(stock_entry.posting_date),
        "posting_time": posting_time, "set_posting_time": posting_mode,
        "voucher_name": getattr(stock_entry, "name", None),
        "item_quantities": dict(item_totals), "qualifying_prep_quantities": dict(qualifying),
        "prep_net": {item: effects.get((item, prep_wh), 0) for item in item_totals},
        "prep_by_source": dict(prep_sources), "total_stock_qty": sum(item_totals.values()),
        "sources": sorted(sources), "targets": sorted(targets), "prep_warehouse": prep_wh}


def _read_prep_draft_balances(plan):
    balances = {key: _read_bin_actual_qty(*key) for key in plan["effects"]}
    if any(not math.isfinite(value) for value in balances.values()):
        raise RuntimeError("Nonfinite whole-draft warehouse balance")
    return balances


def _verify_prep_draft_movement(stock_entry, plan, before):
    """Verify the entire posted transfer, including ERP's normal timestamp reset."""
    affected_items = set(plan["item_quantities"])
    details = {"original_posting_date": plan["posting_date"],
               "original_posting_time": str(plan.get("posting_time")),
               "original_set_posting_time": plan["set_posting_time"],
               "submit_started_at": str(plan.get("submit_started_at")),
               "submit_finished_at": str(plan.get("submit_finished_at"))}
    plan["posting_verification"] = details
    try:
        affected_items.update(row.item_code for row in stock_entry.items if row.item_code)
        stock_entry.reload()
        affected_items.update(row.item_code for row in stock_entry.items if row.item_code)
        details.update({"committed_posting_date": str(stock_entry.posting_date),
                        "committed_posting_time": str(getattr(stock_entry, "posting_time", None)),
                        "committed_set_posting_time": getattr(stock_entry, "set_posting_time", None)})
        if stock_entry.docstatus != 1:
            raise RuntimeError(f"Transfer docstatus mismatch: expected 1, found {stock_entry.docstatus!r}")
        if stock_entry.company != plan["company"]:
            raise RuntimeError(f"Transfer company mismatch: expected {plan['company']!r}, found {stock_entry.company!r}")
        if stock_entry.name != plan["voucher_name"]:
            raise RuntimeError(f"Transfer voucher identity mismatch: expected {plan['voucher_name']!r}, found {stock_entry.name!r}")
        if stock_entry.stock_entry_type != "Material Transfer":
            raise RuntimeError(f"Transfer type mismatch: expected 'Material Transfer', found {stock_entry.stock_entry_type!r}")
        current_plan = _prep_draft_movement_plan(stock_entry, plan["prep_warehouse"])
        if current_plan["signature"] != plan["signature"]:
            raise RuntimeError("Transfer route/stock-quantity mismatch: "
                f"expected {plan['signature'][:5]!r} ({len(plan['signature'])} rows); "
                f"found {current_plan['signature'][:5]!r} ({len(current_plan['signature'])} rows)")
        if current_plan["set_posting_time"] != plan["set_posting_time"]:
            raise RuntimeError("Transfer posting-mode mismatch: "
                f"set_posting_time {plan['set_posting_time']} -> {current_plan['set_posting_time']}")
        committed_at = _prep_draft_posting_datetime(
            stock_entry.posting_date, stock_entry.posting_time, "Committed transfer")
        started, finished = plan.get("submit_started_at"), plan.get("submit_finished_at")
        if (not isinstance(started, datetime) or not isinstance(finished, datetime)
                or started.tzinfo is not None or finished.tzinfo is not None
                or finished < started):
            raise RuntimeError("Missing/invalid site-local transfer submission time bounds")
        if plan["set_posting_time"]:
            if committed_at > started:
                raise RuntimeError(f"Explicit transfer posting timestamp is in the future: {committed_at}; submit start={started}")
            original_at = _prep_draft_posting_datetime(
                plan["posting_date"], plan["posting_time"], "Original draft")
            if committed_at != original_at:
                raise RuntimeError(f"Explicit transfer posting timestamp changed: {original_at} -> {committed_at}")
            details["posting_policy"] = "explicit posting date/time preserved"
        else:
            # ERPNext validate_posting_time sets both fields to site now when
            # set_posting_time is false. Require the actual submit interval,
            # not merely the same day, and do not backdate the document ourselves.
            if not started <= committed_at <= finished:
                raise RuntimeError("Automatic transfer posting timestamp outside submission interval: "
                    f"posted={committed_at}; expected between {started} and {finished}")
            details["posting_policy"] = "ERP automatic posting timestamp verified within submit interval"

        # A deliberately backdated entry can need later ledger/valuation replay.
        # Do not treat a pending replay or a masked Bin delta as usable supply.
        reposts = frappe.get_all("Repost Item Valuation", filters={
            "voucher_type": "Stock Entry", "voucher_no": plan["voucher_name"],
            "docstatus": ["!=", 2]}, fields=["name", "status"])
        pending = [row for row in reposts if row.status != "Completed"]
        if pending:
            raise RuntimeError("Transfer repost pending/failed: " + ", ".join(
                f"{row.name} ({row.status})" for row in pending[:5]))
        ledger = frappe.get_all("Stock Ledger Entry", filters={
            "voucher_type": "Stock Entry", "voucher_no": plan["voucher_name"], "is_cancelled": 0},
            fields=["item_code", "warehouse", "actual_qty", "company", "posting_date", "posting_time"])
        affected_items.update(row.item_code for row in ledger if row.item_code)
        if not ledger:
            raise RuntimeError("Committed transfer has no uncancelled Stock Ledger evidence")
        posted = defaultdict(float)
        for row in ledger:
            if row.company != plan["company"] or row.actual_qty is None:
                raise RuntimeError("Missing/foreign transfer Stock Ledger evidence")
            ledger_at = _prep_draft_posting_datetime(
                row.posting_date, row.posting_time, "Transfer Stock Ledger")
            if ledger_at != committed_at:
                raise RuntimeError(f"Transfer ledger posting timestamp mismatch for {(row.item_code, row.warehouse)!r}: "
                    f"document={committed_at}; ledger={ledger_at}")
            delta = float(row.actual_qty)
            if not math.isfinite(delta):
                raise RuntimeError("Nonfinite transfer Stock Ledger movement")
            posted[(row.item_code, row.warehouse)] += delta
        if set(posted) != set(plan["effects"]):
            raise RuntimeError("Transfer Stock Ledger item/warehouse coverage differs from full draft")
        for key, expected in plan["effects"].items():
            if abs(posted[key] - expected) > INBOUND_DEBT_QTY_TOLERANCE:
                raise RuntimeError(f"Transfer Stock Ledger net movement differs: {key}; expected={expected}; posted={posted[key]}")
        after = _read_prep_draft_balances(plan)
        for key, expected in plan["effects"].items():
            if abs(after[key] - before[key] - expected) > INBOUND_DEBT_QTY_TOLERANCE:
                raise RuntimeError(f"Fresh whole-draft warehouse net movement differs: {key}; "
                    f"before={before[key]}; after={after[key]}; expected_delta={expected}; "
                    f"posting_timestamp={committed_at}. Backdated resets/reposts or concurrent stock activity require review.")
        details["ledger_and_bin_verification"] = "all routes verified"
    except Exception as exc:
        details["verification_failure"] = str(exc)
        # Retain every observed item for the independent uncertainty collector.
        try:
            exc._fba_draft_affected_item_codes = sorted(affected_items)
        except Exception:
            pass
        raise


def _hold_unverified_prep_draft(draft_name, stock_entry, plan, diagnostics, exception):
    """Read both evidence channels independently; never mutate or replay stock.

    A failed reload must not hide an unexpected ledger item, and a failed
    commit response must receive the same scope checks as failed verification.
    If either channel is unavailable, no finite item list is safe: stop the
    remaining run, including debt repayment and zero-out reconciliation.
    These holds are deliberately run-local, not a new persistent debt journal.
    """
    affected = set(plan["item_quantities"])
    affected.update(getattr(exception, "_fba_draft_affected_item_codes", ()))
    errors = []

    def collect(rows, label):
        if not rows:
            raise RuntimeError(label + " has no item evidence")
        malformed = False
        for row in rows:
            item = getattr(row, "item_code", None)
            if not isinstance(item, str) or not item.strip():
                malformed = True
            else:
                affected.add(item)
        if malformed:
            raise RuntimeError(label + " contains an unidentified item")

    # Preserve hook-added rows already present in memory, even if refresh fails.
    try:
        collect(stock_entry.items, "In-memory draft")
    except Exception as exc:
        errors.append("cached document: " + _concise_inventory_exception(exc))
    try:
        fresh = frappe.get_doc("Stock Entry", draft_name)
        fresh.reload()
        collect(fresh.items, "Reloaded draft")
        if fresh.name != draft_name:
            raise RuntimeError("Reloaded draft identity differs from submitted voucher")
    except Exception as exc:
        errors.append("document reread: " + _concise_inventory_exception(exc))
    # Use the original voucher name, not a possibly changed document attribute.
    # Always try this even if document collection/reload already failed.
    try:
        ledger = frappe.get_all("Stock Ledger Entry", filters={
            "voucher_type": "Stock Entry", "voucher_no": draft_name, "is_cancelled": 0},
            fields=["item_code", "warehouse", "actual_qty", "company"])
        collect(ledger, "Voucher ledger")
    except Exception as exc:
        errors.append("ledger reread: " + _concise_inventory_exception(exc))

    diagnostics["unverified_draft_item_codes"] = sorted(
        set(diagnostics.get("unverified_draft_item_codes") or []) | affected)
    if errors:
        diagnostics["unverified_draft_scope_unknown"] = True
        diagnostics.setdefault("unverified_draft_scope_errors", []).extend(
            draft_name + ": " + reason for reason in errors)
    window = diagnostics.get("_transition_window")
    if window is not None:
        # finish() must not shrink pending CSV obligations from uncertain Bins.
        window.blocked_items.update(affected)
        if diagnostics.get("unverified_draft_scope_unknown"):
            window.blocked_items.update(window.items)
            window.blocked_items.update(row["item_code"] for row in window.lots)
    return affected


def _eligible_finished_to_prep_draft(
    stock_entry,
    needed_item_codes,
    company,
    prep_wh,
):
    if (
        stock_entry.docstatus != 0
        or stock_entry.stock_entry_type != "Material Transfer"
        or stock_entry.company != company
        or frappe.utils.getdate(stock_entry.posting_date)
        > frappe.utils.getdate(frappe.utils.today())
        or not stock_entry.items
    ):
        return False
    try:
        plan = _prep_draft_movement_plan(stock_entry, prep_wh)
    except (AttributeError, TypeError, ValueError, OverflowError):
        return False
    return bool(set(plan["qualifying_prep_quantities"]) & set(needed_item_codes))


# Main Warehouse draft authorization is independent of ERP shortages, synthetic
# debt, protected targets, and the transition-window CSV. Only raw LIVE S+R is
# observed here. A durable high-water mark prevents overlapping/replayed gains.
class _MainToPrepEvidence:
    def __init__(self, settings, diagnostics, path=None):
        self.settings = settings
        self.diagnostics = diagnostics
        self.available = {}
        self.ready = False
        self.state = None
        self.scope = {
            "site": str(getattr(getattr(frappe, "local", None), "site", "") or ""),
            "settings": str(getattr(settings, "name", "") or ""),
            "company": settings.company,
            "marketplaces": sorted(set(parse_marketplaces(settings.custom_marketplace))),
            "source": MAIN_TO_PREP_SOURCE_WAREHOUSE,
            "prep": settings.custom_amazon_fba_staging_area,
        }
        # Scheduled MYI reports are explicitly US-scoped. When the account
        # fetches several marketplaces, authorize from the US LIVE slice only,
        # never from a merged/summed observation. A sole marketplace retains its
        # existing behavior. Multiple non-US markets remain deliberately held.
        configured = self.scope["marketplaces"]
        self.evidence_marketplace = (MYI_US_MARKETPLACE_ID if MYI_US_MARKETPLACE_ID in configured
                                     else configured[0] if len(configured) == 1 else None)
        if self.evidence_marketplace:
            self.scope["marketplaces"] = [self.evidence_marketplace]
        scope_id = hashlib.sha256(json.dumps(self.scope, sort_keys=True).encode()).hexdigest()[:24]
        self.path = (Path(path) if path is not None else Path(__file__).resolve().parent /
                     ("amazon_main_to_prep_evidence_" + scope_id + ".json"))
        diagnostics["_main_to_prep_evidence"] = self

    def hold(self, draft_name, reason):
        _upsert_inventory_document(self.diagnostics, "Stock Entry", draft_name,
            "Authorize existing Main Warehouse to Prep draft from independent Amazon S+R increase",
            "pre-existing draft", "held; not submitted", extra_details={"main_to_prep_hold": reason})
        _record_inbound_flow_event(self.diagnostics, "Main Warehouse to Prep draft held",
                                  reason=reason, document_name=draft_name)
        return False

    def observe(self, summaries, global_error, summaries_by_marketplace=None):
        """Observe independent LIVE gains, never ERP debt or protected targets.

        Unallocated credit expires after 14 days; decreases never lower the
        high-water mark because shipment identities are unavailable. Durable
        reservations before submit prevent retry/commit-uncertainty reuse.
        """
        try:
            window = self.diagnostics.get("_transition_window")
            if not window or window.lock is None or not window.readable:
                raise ValueError("Existing inventory-run lock/state is unavailable")
            if global_error or not summaries:
                raise ValueError("Complete LIVE Amazon observation is unavailable")
            if not self.scope["site"]:
                raise ValueError("Main-to-Prep evidence requires the current ERP site identity")
            if not self.scope["settings"]:
                raise ValueError("Main-to-Prep evidence requires the Amazon settings/account identity")
            if not self.evidence_marketplace:
                raise ValueError("Main-to-Prep evidence requires one marketplace or the US marketplace used by MYI reports")
            configured = sorted(set(parse_marketplaces(self.settings.custom_marketplace)))
            if summaries_by_marketplace is not None:
                if not isinstance(summaries_by_marketplace, dict):
                    raise ValueError("Invalid per-marketplace LIVE evidence provenance")
                summaries = summaries_by_marketplace.get(self.evidence_marketplace)
                if not isinstance(summaries, list) or not summaries:
                    raise ValueError("Complete selected-marketplace LIVE evidence is unavailable")
            elif len(configured) != 1:
                raise ValueError("Per-marketplace LIVE evidence provenance is required for multi-marketplace accounts")
            if self.path.is_symlink():
                raise ValueError("Refusing symlink Main-to-Prep evidence state")
            observed_at = datetime.now(timezone.utc)
            state = {"schema": 1, "scope": self.scope, "observations": {},
                     "observed_at": observed_at.isoformat(), "source": "LIVE Inventory Summaries S+R"}
            if self.path.exists():
                with self.path.open(encoding="utf-8") as handle:
                    state = json.load(handle)
                if state.get("schema") != 1 or state.get("scope") != self.scope or not isinstance(state.get("observations"), dict):
                    raise ValueError("Invalid Main-to-Prep evidence state/scope")
                previous_at = datetime.fromisoformat(state["observed_at"])
                if (previous_at.tzinfo is None or previous_at >= observed_at
                        or state.get("source") != "LIVE Inventory Summaries S+R"):
                    raise ValueError("Nonmonotonic or untrusted Amazon observation provenance")
                for old in state["observations"].values():
                    if (not isinstance(old, dict) or not isinstance(old.get("sku"), str)
                            or not isinstance(old.get("item"), str)):
                        raise ValueError("Invalid stored Main-to-Prep observation")
                    high_water = self.quantity(old.get("high_water"))
                    if self.quantity(old.get("available")) > high_water:
                        raise ValueError("Stored available evidence exceeds observed high-water quantity")
                    since = datetime.fromisoformat(old["credit_since"])
                    if since.tzinfo is None or since > previous_at:
                        raise ValueError("Invalid stored evidence credit timestamp")
            observations, ambiguous = {}, set()
            for row in summaries:
                if not isinstance(row, dict) or row.get("condition") != "NewItem":
                    continue
                asin = row.get("asin")
                if not asin:
                    continue
                try:
                    sku = row.get("sellerSku")
                    if not isinstance(sku, str) or not sku:
                        raise ValueError("Missing seller SKU")
                    details = row.get("inventoryDetails") or {}
                    shipped = self.quantity(details.get("inboundShippedQuantity"))
                    receiving = self.quantity(details.get("inboundReceivingQuantity"))
                    candidate = (sku, shipped, receiving)
                    if asin in observations and observations[asin] != candidate:
                        raise ValueError("Conflicting ASIN/SKU observations")
                    observations[asin] = candidate
                except (TypeError, ValueError, OverflowError):
                    ambiguous.add(asin)
            credits = {}
            for asin, (sku, shipped, receiving) in observations.items():
                if asin in ambiguous:
                    continue
                matches = frappe.get_all("Item", filters={"custom_asin": asin, "disabled": 0},
                                         fields=["name", "is_stock_item"])
                if len(matches) != 1 or not matches[0].is_stock_item:
                    continue
                item = matches[0].name
                total = shipped + receiving
                old = state["observations"].get(asin)
                high_water = self.quantity(old["high_water"]) if old else total
                available = 0
                since = observed_at
                if old and old["sku"] == sku and old["item"] == item:
                    since = datetime.fromisoformat(old["credit_since"])
                    if (observed_at - since).total_seconds() <= 14 * 86400:
                        available = self.quantity(old["available"])
                    if not available:
                        since = observed_at
                    available += max(total - high_water, 0)
                    if available:
                        credits[item] = available
                state["observations"][asin] = {"sku": sku, "item": item,
                    "high_water": max(high_water, total), "available": available,
                    "credit_since": since.isoformat()}
            state["observed_at"] = observed_at.isoformat()
            if DEBUG:
                # Debug must not establish/spend production evidence.
                raise ValueError("DEBUG mode does not authorize Main Warehouse submissions")
            self.persist(state)
            self.state = state
            self.available = credits
            self.ready = True
            _record_inbound_flow_event(self.diagnostics, "Main Warehouse evidence observed",
                reason=("Durable raw LIVE S+R high-water observation; first observations grant no credit; "
                        "unspent credit expires after 14 days; rebounds below previous peaks are not new evidence"),
                quantity=sum(credits.values()))
        except Exception as exc:
            self.available = {}
            self.ready = False
            _record_inbound_flow_global_error(self.diagnostics,
                "Main Warehouse to Prep automation held: " + _concise_inventory_exception(exc))
    def persist(self, state):
        """Atomic fsynced state write, always under the inventory-run lock."""
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=str(self.path.parent),
                                             prefix=self.path.name + ".", delete=False) as handle:
                temporary = handle.name
                json.dump(state, handle, sort_keys=True, allow_nan=False)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self.path)
            temporary = None
            directory_fd = os.open(str(self.path.parent), os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        finally:
            if temporary is not None:
                try:
                    os.unlink(temporary)
                except OSError:
                    pass

    @staticmethod
    def quantity(value):
        if value is None or isinstance(value, bool):
            raise ValueError("Missing/invalid Amazon unit quantity")
        number = float(value)
        if not math.isfinite(number) or number < 0 or not number.is_integer():
            raise ValueError("Amazon unit quantity must be a nonnegative integer")
        return int(number)

    def authorize(self, draft, plan, consume=False):
        if MAIN_TO_PREP_SOURCE_WAREHOUSE not in plan["sources"]:
            return True  # Preserve existing Finished Goods behavior exactly.
        if plan["sources"] != [MAIN_TO_PREP_SOURCE_WAREHOUSE] or plan["targets"] != [plan["prep_warehouse"]]:
            return self.hold(draft.name, "Main-source whole draft contains an unsupported/mixed route")
        if not self.ready:
            return self.hold(draft.name, "Independent durable Amazon S+R increase evidence is unavailable")
        allocation = {}
        for item, quantity in plan["item_quantities"].items():
            try:
                units = self.quantity(quantity)
            except (TypeError, ValueError, OverflowError):
                return self.hold(draft.name, "Nonintegral/ambiguous draft units for " + item)
            # Exact integer ceiling: a 522-unit draft requires 470 observed units.
            required = (9 * units + 9) // 10
            available = self.available.get(item, 0)
            if not units or available < required:
                return self.hold(draft.name,
                    f"{item}: independent unspent S+R increase {available}; required {required} of {units}")
            allocation[item] = min(units, available)
        if consume:
            if DEBUG:
                return self.hold(draft.name, "DEBUG must not reserve production evidence")
            # Reserve the entire allocation in one durable write BEFORE submit.
            # Never refund, even after a failed submit or uncertain DB commit.
            try:
                reserved = json.loads(json.dumps(self.state))
                for item, quantity in allocation.items():
                    matching = [row for row in reserved["observations"].values() if row["item"] == item]
                    if len(matching) != 1 or matching[0]["available"] < quantity:
                        raise ValueError("Ambiguous or insufficient durable item evidence")
                    matching[0]["available"] -= quantity
                self.persist(reserved)
                self.state = reserved
                for item, quantity in allocation.items():
                    self.available[item] -= quantity
            except Exception as exc:
                self.ready = False
                self.available = {}
                return self.hold(draft.name, "Evidence reservation failed/uncertain: " + str(exc))
        return True


def _authorize_main_to_prep_draft(draft, plan, diagnostics, consume=False):
    if MAIN_TO_PREP_SOURCE_WAREHOUSE not in plan["sources"]:
        return True
    evidence = diagnostics.get("_main_to_prep_evidence")
    if evidence is None:
        _record_inbound_flow_event(diagnostics, "Main Warehouse to Prep draft held",
            reason="Independent Amazon S+R evidence gate was not initialized; synthetic debt is not authorization",
            document_name=draft.name)
        return False
    return evidence.authorize(draft, plan, consume=consume)


def _historical_debt_details(diagnostics):
    return diagnostics.setdefault("historical_debt", {})


def _record_historical_debt_failure(
    diagnostics,
    code,
    summary,
    identifier=None,
    detail=None,
):
    """Record a grouped trigger plus only a bounded set of useful examples."""
    _record_inventory_trigger(diagnostics, code, summary)
    if diagnostics is None:
        return
    try:
        debt = _historical_debt_details(diagnostics)
        examples = debt.setdefault("failure_examples", [])
        if len(examples) >= MAX_INBOUND_DEBT_FAILURE_EXAMPLES:
            return
        text = str(identifier or summary)
        if detail:
            text += ": " + str(detail)
        if text not in examples:
            examples.append(text)
    except Exception:
        return


def _inbound_debt_local_datetime(value):
    """Interpret Frappe's naive creation value in the site timezone."""
    value = frappe.utils.get_datetime(value)
    if value.tzinfo is None:
        value = value.replace(
            tzinfo=ZoneInfo(frappe.utils.get_system_timezone())
        )
    return value.astimezone(ZoneInfo(INBOUND_DEBT_TIMEZONE))


def _inbound_debt_system_naive(local_value):
    system_tz = ZoneInfo(frappe.utils.get_system_timezone())
    return local_value.astimezone(system_tz).replace(tzinfo=None)


def _inbound_debt_creation_in_window(local_creation, today, days, *, verified_sync_origin=False):
    age_days = (today - local_creation.date()).days
    seconds = (
        local_creation.hour * 60 * 60
        + local_creation.minute * 60
        + local_creation.second
    )
    return (
        1 <= age_days <= days
        and (verified_sync_origin or
             INBOUND_DEBT_WINDOW_START_SECONDS <= seconds < INBOUND_DEBT_WINDOW_END_SECONDS)
    )


def _stock_ledger_rows(
    voucher_names,
    warehouses,
    quantity_operator,
    quantity_value,
):
    if not voucher_names:
        return []
    return frappe.get_all(
        "Stock Ledger Entry",
        filters=[
            ["voucher_type", "=", "Stock Reconciliation"],
            ["voucher_no", "in", sorted(set(voucher_names))],
            ["warehouse", "in", sorted(set(warehouses))],
            ["is_cancelled", "=", 0],
            ["actual_qty", quantity_operator, quantity_value],
        ],
        fields=[
            "name",
            "voucher_no",
            "item_code",
            "warehouse",
            "actual_qty",
            "creation",
        ],
        order_by="creation asc, name asc",
    )


def _verified_reconciliation_movements(voucher_names, warehouses, company):
    """Return verified signed deltas, once per ordinary reconciliation child.

    Ordinary v15 SLEs can store actual_qty=0 for a balance reset. Its movement
    is the persisted child's qty-current_qty, never its full target balance.
    This same evidence rule serves original debt, both kinds of repayment,
    and newly posted repayments. No current Bin is used for historical proof.
    Ambiguous evidence raises before discovery can authorize any stock write.
    """
    result = []
    warehouses = set(warehouses)
    for name in sorted(set(voucher_names)):
        def invalid(reason):
            raise RuntimeError(f"Stock Reconciliation {name}: {reason}")

        def number(value, label):
            if value is None or isinstance(value, bool):
                invalid("missing/invalid " + label)
            try:
                quantity = float(value)
            except (TypeError, ValueError, OverflowError):
                invalid("invalid " + label)
            if not math.isfinite(quantity):
                invalid("nonfinite " + label)
            return quantity

        document = frappe.get_doc("Stock Reconciliation", name)
        document.reload()
        if document.docstatus != 1 or document.company != company:
            invalid("not submitted in the required company")
        children = [row for row in document.items if row.warehouse in warehouses]
        if not children:
            continue
        reposts = frappe.get_all("Repost Item Valuation", filters={
            "voucher_type": "Stock Reconciliation", "voucher_no": name,
            "docstatus": ["!=", 2]}, fields=["name", "status"])
        if any(row.status != "Completed" for row in reposts):
            invalid("repost pending/failed: " + ", ".join(
                f"{row.name} ({row.status})" for row in reposts if row.status != "Completed"))
        ledger = frappe.get_all("Stock Ledger Entry", filters={
            "voucher_type": "Stock Reconciliation", "voucher_no": name,
            "warehouse": ["in", sorted(warehouses)], "is_cancelled": 0},
            fields=["name", "voucher_type", "voucher_no", "voucher_detail_no",
                    "item_code", "warehouse", "company", "is_cancelled", "actual_qty",
                    "qty_after_transaction", "creation", "posting_date", "posting_time",
                    "serial_no", "batch_no", "serial_and_batch_bundle"],
            order_by="creation asc, name asc")
        by_child = defaultdict(list)
        for sle in ledger:
            if (sle.voucher_type != "Stock Reconciliation" or sle.voucher_no != name
                    or sle.company != company or sle.is_cancelled != 0
                    or sle.warehouse not in warehouses or not sle.name or not sle.voucher_detail_no):
                invalid("foreign, cancelled, or unlinked Stock Ledger evidence")
            by_child[sle.voucher_detail_no].append(sle)
        child_ids, child_keys = set(), set()
        for row in children:
            key = (row.item_code, row.warehouse)
            if not row.name or not row.item_code or row.name in child_ids or key in child_keys:
                invalid("duplicate/missing child identity or item/warehouse")
            child_ids.add(row.name)
            child_keys.add(key)
            if any(row.get(field) for field in ("serial_no", "current_serial_no", "batch_no",
                    "serial_and_batch_bundle", "current_serial_and_batch_bundle")):
                invalid(f"{row.name}: serial/batch reconciliation requires review")
            before = number(row.current_qty, f"{row.name} current_qty")
            target = number(row.qty, f"{row.name} qty")
            if min(before, target) < -INBOUND_DEBT_QTY_TOLERANCE:
                invalid(f"{row.name}: negative baseline/target requires review")
            delta = target - before
            matches = by_child.get(row.name, [])
            # A genuinely unchanged child may have no SLE. It contributes no
            # movement, never debt or repayment; every changed child needs proof.
            if not matches and abs(delta) <= INBOUND_DEBT_QTY_TOLERANCE:
                continue
            if len(matches) != 1:
                invalid(f"{row.name}: expected one uncancelled SLE, found {len(matches)}")
            sle = matches[0]
            if (sle.item_code, sle.warehouse) != key:
                invalid(f"{row.name}: SLE item/warehouse linkage mismatch")
            if any(sle.get(field) for field in ("serial_no", "batch_no", "serial_and_batch_bundle")):
                invalid(f"{sle.name}: serial/batch SLE requires review")
            if any(v is None or v == "" for v in (
                    document.posting_date, document.posting_time, sle.posting_date,
                    sle.posting_time, sle.creation)):
                invalid(f"{sle.name}: missing posting/creation timestamp")
            if (str(sle.posting_date) != str(document.posting_date)
                    or frappe.utils.get_timedelta(sle.posting_time)
                    != frappe.utils.get_timedelta(document.posting_time)):
                invalid(f"{sle.name}: posting timestamp mismatch")
            actual = number(sle.actual_qty, f"{sle.name} actual_qty")
            after = number(sle.qty_after_transaction, f"{sle.name} qty_after_transaction")
            if abs(after - target) > INBOUND_DEBT_QTY_TOLERANCE:
                invalid(f"{sle.name}: posted balance {after} != child target {target}")
            if (abs(actual) > INBOUND_DEBT_QTY_TOLERANCE
                    and abs(actual - delta) > INBOUND_DEBT_QTY_TOLERANCE):
                invalid(f"{sle.name}: actual_qty {actual} conflicts with child delta {delta}")
            result.append(frappe._dict({
                "name": sle.name, "voucher_no": name, "voucher_detail_no": row.name,
                "item_code": row.item_code, "warehouse": row.warehouse,
                "actual_qty": delta, "creation": sle.creation,
            }))
        if set(by_child) - child_ids:
            invalid("Stock Ledger row has no matching reconciliation child")
    return result


def _reconstruct_historical_debt_credits(original_buckets, events, manual_credit_days):
    """Replay verified credits on fresh bucket copies; never mutate the inputs.

    The real phase uses fourteen days. Discovery includes the complete
    relevant item history so earlier FIFO credits cannot move to newer debt.
    """
    buckets = {}
    for key, source in original_buckets.items():
        bucket = dict(source)
        bucket.update({"linked_repayment_qty": 0.0, "manual_reduction_qty": 0.0,
            "remaining_qty": 0.0, "linked_documents": defaultdict(float),
            "manual_documents": defaultdict(float), "overpaid": False})
        buckets[key] = bucket
    inconsistencies = []
    buckets_by_item = defaultdict(list)
    for bucket in buckets.values():
        bucket["remaining_qty"] = bucket["original_qty"]
        buckets_by_item[bucket["item_code"]].append(bucket)
    for item_buckets in buckets_by_item.values():
        item_buckets.sort(
            key=lambda bucket: (bucket["created_at"], bucket["source_id"])
        )

    for event in events:
        quantity = event["quantity"]
        if event["kind"] == "linked":
            key = (event["source_id"], event["item_code"])
            bucket = buckets.get(key)
            if bucket is None:
                inconsistencies.append(
                    (
                        event["document_id"],
                        f"linked repayment references {event['source_id']} for "
                        f"item {event['item_code']} with no positive original debt",
                    )
                )
                continue
            if event["event_at"] <= bucket["created_at"]:
                bucket["overpaid"] = True
                inconsistencies.append(
                    (
                        event["document_id"],
                        "linked repayment event is not later than its original debt",
                    )
                )
            available = max(
                bucket["original_qty"]
                - bucket["linked_repayment_qty"]
                - bucket["manual_reduction_qty"],
                0,
            )
            bucket["linked_repayment_qty"] += quantity
            bucket["linked_documents"][event["document_id"]] += quantity
            if quantity > available + INBOUND_DEBT_QTY_TOLERANCE:
                bucket["overpaid"] = True
                inconsistencies.append(
                    (
                        event["document_id"],
                        f"verified linked repayment for {event['item_code']} "
                        f"exceeded the then-remaining debt by {quantity - available}",
                    )
                )
            bucket["remaining_qty"] = max(available - quantity, 0)
            continue

        remaining_manual = quantity
        for bucket in buckets_by_item.get(event["item_code"], []):
            if remaining_manual <= INBOUND_DEBT_QTY_TOLERANCE:
                break
            age_at_event = (
                event["event_at"].date() - bucket["created_at"].date()
            ).days
            if (
                event["event_at"] <= bucket["created_at"]
                or age_at_event < 1
                or age_at_event > manual_credit_days
            ):
                continue
            available = max(
                bucket["original_qty"]
                - bucket["linked_repayment_qty"]
                - bucket["manual_reduction_qty"],
                0,
            )
            allocated = min(available, remaining_manual)
            if allocated <= INBOUND_DEBT_QTY_TOLERANCE:
                continue
            bucket["manual_reduction_qty"] += allocated
            bucket["manual_documents"][event["document_id"]] += allocated
            bucket["remaining_qty"] = available - allocated
            remaining_manual -= allocated

    for bucket in buckets.values():
        calculated_remaining = (
            bucket["original_qty"]
            - bucket["linked_repayment_qty"]
            - bucket["manual_reduction_qty"]
        )
        if calculated_remaining < -INBOUND_DEBT_QTY_TOLERANCE:
            bucket["overpaid"] = True
        bucket["remaining_qty"] = (
            0.0
            if abs(calculated_remaining) <= INBOUND_DEBT_QTY_TOLERANCE
            else max(calculated_remaining, 0.0)
        )

    return buckets, inconsistencies


def _inbound_debt_chunks(values, size=500):
    for offset in range(0, len(values), size):
        yield values[offset:offset + size]


def _inbound_debt_history_rows(doctype, **kwargs):
    """Never authorize repayment using a silently truncated historical query."""
    rows = frappe.get_all(doctype, limit_page_length=INBOUND_DEBT_HISTORY_ROW_LIMIT + 1, **kwargs)
    if len(rows) > INBOUND_DEBT_HISTORY_ROW_LIMIT:
        raise RuntimeError("Historical debt evidence exceeds safe query limit; cleanup requires review")
    return rows


def _historical_inbound_origin_comments():
    # The existing sync explanation starts with this exact machine marker and
    # decision. This also picks up prior evening runs without migrating ERP
    # schema or treating arbitrary evening Stock Reconciliations as debt.
    prefix = RECONCILIATION_EXPLANATION_MARKER + "<pre>Decision: " + INBOUND_DEBT_ORIGIN_DECISION
    comments = _inbound_debt_history_rows("Comment", filters={
        "reference_doctype": "Stock Reconciliation", "comment_type": "Comment",
        "content": ["like", prefix + "%"],
    }, fields=["reference_name", "content"])
    matches = defaultdict(int)
    for comment in comments:
        if str(comment.get("content") or "").startswith(prefix + "\n") and comment.get("reference_name"):
            matches[comment["reference_name"]] += 1
    return {source for source, count in matches.items() if count == 1}


def _discover_historical_inbound_debt(company, inbound_wh, prep_wh):
    """Reconstruct original debt, linked repayments, and manual FIFO credits."""
    debt_tz = ZoneInfo(INBOUND_DEBT_TIMEZONE)
    now_local = datetime.now(debt_tz)
    today = now_local.date()
    today_start_local = datetime.combine(today, datetime.min.time(), tzinfo=debt_tz)
    today_start = _inbound_debt_system_naive(today_start_local)
    now_system = _inbound_debt_system_naive(now_local)

    # A fixed lookback can move old manual FIFO credits onto newer debt when
    # the original they paid ages out. Fetch the complete original chronology,
    # then restrict expensive ledger verification to items with recent origins.
    original_rows = _inbound_debt_history_rows(
        "Stock Reconciliation",
        filters=[["docstatus", "=", 1], ["company", "=", company],
                 ["creation", "<", today_start]],
        fields=["name", "creation"], order_by="creation asc, name asc")
    verified_sync_origins = _historical_inbound_origin_comments()
    originals = {}
    for row in original_rows:
        local_creation = _inbound_debt_local_datetime(row.creation)
        if not _inbound_debt_creation_in_window(
            local_creation,
            today,
            max((today - local_creation.date()).days, INBOUND_DEBT_LOOKBACK_DAYS),
            verified_sync_origin=row.name in verified_sync_origins,
        ):
            continue
        originals[row.name] = {
            "name": row.name,
            "created_at": local_creation,
        }

    # Child metadata only selects relevant vouchers; all selected movements
    # still require the established document + uncancelled SLE proof below.
    recent_ids = {name for name, info in originals.items()
                  if _inbound_debt_creation_in_window(
                      info["created_at"], today, INBOUND_DEBT_LOOKBACK_DAYS,
                      verified_sync_origin=name in verified_sync_origins)}
    relevant_items = set()
    for names in _inbound_debt_chunks(sorted(recent_ids)):
        rows = _inbound_debt_history_rows("Stock Reconciliation Item",
            filters=[["parent", "in", names], ["warehouse", "=", inbound_wh]],
            fields=["parent", "item_code"])
        relevant_items.update(row.item_code for row in rows if row.item_code)
    selected_ids = set()
    if relevant_items:
        for names in _inbound_debt_chunks(sorted(originals)):
            rows = _inbound_debt_history_rows("Stock Reconciliation Item",
                filters=[["parent", "in", names], ["warehouse", "=", inbound_wh],
                         ["item_code", "in", sorted(relevant_items)]],
                fields=["parent", "item_code"])
            selected_ids.update(row.parent for row in rows)
    originals = {name: info for name, info in originals.items() if name in selected_ids}
    original_sles = _verified_reconciliation_movements(originals, [inbound_wh], company)
    original_sles = [row for row in original_sles if row.item_code in relevant_items]
    buckets = {}
    for sle in original_sles:
        if sle.actual_qty <= INBOUND_DEBT_QTY_TOLERANCE:
            continue
        key = (sle.voucher_no, sle.item_code)
        bucket = buckets.setdefault(
            key,
            {
                "source_id": sle.voucher_no,
                "item_code": sle.item_code,
                "created_at": originals[sle.voucher_no]["created_at"],
                "original_qty": 0.0,
                "linked_repayment_qty": 0.0,
                "manual_reduction_qty": 0.0,
                "remaining_qty": 0.0,
                "linked_documents": defaultdict(float),
                "manual_documents": defaultdict(float),
                "overpaid": False,
                "actionable": False,
            },
        )
        bucket["original_qty"] += float(sle.actual_qty or 0)

    source_ids = sorted({key[0] for key in buckets})
    submitted_linked_rows = []
    draft_linked_rows = []
    if source_ids:
        linked_fields = ["name", "creation", INBOUND_DEBT_SOURCE_FIELD]
        linked_filters = [
            [INBOUND_DEBT_SOURCE_FIELD, "in", source_ids],
            ["company", "=", company],
        ]
        submitted_linked_rows = frappe.get_all(
            "Stock Reconciliation",
            filters=linked_filters + [["docstatus", "=", 1]],
            fields=linked_fields,
            order_by="creation asc, name asc",
        )
        draft_linked_rows = frappe.get_all(
            "Stock Reconciliation",
            filters=linked_filters + [["docstatus", "=", 0]],
            fields=linked_fields,
            order_by="creation asc, name asc",
        )

    linked_by_name = {row.name: row for row in submitted_linked_rows}
    linked_sles = _verified_reconciliation_movements(
        linked_by_name, [prep_wh, FINISHED_GOODS_WAREHOUSE], company)
    linked_events = {}
    for sle in linked_sles:
        if sle.item_code not in relevant_items:
            continue
        if sle.actual_qty >= -INBOUND_DEBT_QTY_TOLERANCE:
            continue
        linked_doc = linked_by_name[sle.voucher_no]
        source_id = linked_doc.get(INBOUND_DEBT_SOURCE_FIELD)
        key = (sle.voucher_no, source_id, sle.item_code)
        event = linked_events.setdefault(
            key,
            {
                "kind": "linked",
                "document_id": sle.voucher_no,
                "source_id": source_id,
                "item_code": sle.item_code,
                "quantity": 0.0,
                "event_at": _inbound_debt_local_datetime(
                    sle.creation or linked_doc.creation
                ),
            },
        )
        # Preserve the existing negative-source-row credit policy; only the
        # evidence-derived signed movement replaces raw SLE actual_qty.
        event["quantity"] += abs(sle.actual_qty)
        event["event_at"] = min(
            event["event_at"],
            _inbound_debt_local_datetime(sle.creation or linked_doc.creation),
        )

    manual_sles = _inbound_debt_history_rows(
        "Stock Ledger Entry",
        filters=[
            ["voucher_type", "=", "Stock Reconciliation"],
            ["warehouse", "in", [prep_wh, FINISHED_GOODS_WAREHOUSE]],
            ["is_cancelled", "=", 0],
            # Discover resets too: ordinary SR actual_qty may be zero.
            ["item_code", "in", sorted(relevant_items) or ["__no_actionable_debt__"]],
            ["creation", "<=", now_system],
        ],
        fields=[
            "name",
            "voucher_no",
            "item_code",
            "warehouse",
            "actual_qty",
            "creation",
        ],
        order_by="creation asc, name asc",
    )
    manual_voucher_names = sorted({row.voucher_no for row in manual_sles})
    manual_docs = {}
    if manual_voucher_names:
        candidate_manual_docs = frappe.get_all(
            "Stock Reconciliation",
            filters=[
                ["name", "in", manual_voucher_names],
                ["docstatus", "=", 1],
                ["company", "=", company],
            ],
            fields=["name", "creation", INBOUND_DEBT_SOURCE_FIELD, "owner"],
        )
        manual_docs = {
            row.name: row
            for row in candidate_manual_docs
            if not str(row.get(INBOUND_DEBT_SOURCE_FIELD) or "").strip()
            # Age-policy cleanup is not evidence of repayment of recent debt.
            and not _orphan_cleanup_document(frappe.get_doc("Stock Reconciliation", row.name))
        }

    # Reconstruct signed movement from the same evidence used for originals
    # and linked repayments; each voucher child is counted only once.
    manual_sles = _verified_reconciliation_movements(
        manual_docs, [prep_wh, FINISHED_GOODS_WAREHOUSE], company)
    manual_events = {}
    for sle in manual_sles:
        if sle.actual_qty >= -INBOUND_DEBT_QTY_TOLERANCE:
            continue
        if _inbound_debt_local_datetime(sle.creation) > now_local:
            continue
        if sle.item_code not in relevant_items:
            continue
        if sle.voucher_no not in manual_docs:
            continue
        key = (sle.voucher_no, sle.item_code)
        event = manual_events.setdefault(
            key,
            {
                "kind": "manual",
                "document_id": sle.voucher_no,
                "item_code": sle.item_code,
                "quantity": 0.0,
                "event_at": _inbound_debt_local_datetime(sle.creation),
            },
        )
        # Preserve the existing negative-source-row credit policy; only the
        # evidence-derived signed movement replaces raw SLE actual_qty.
        event["quantity"] += abs(sle.actual_qty)
        event["event_at"] = min(
            event["event_at"],
            _inbound_debt_local_datetime(sle.creation),
        )

    events = list(linked_events.values()) + list(manual_events.values())
    events.sort(
        key=lambda event: (
            event["event_at"],
            0 if event["kind"] == "linked" else 1,
            event["document_id"],
            event["item_code"],
        )
    )
    buckets, inconsistencies = _reconstruct_historical_debt_credits(
        buckets, events, INBOUND_DEBT_LOOKBACK_DAYS)
    for bucket in buckets.values():
        bucket["actionable"] = _inbound_debt_creation_in_window(
            bucket["created_at"],
            today,
            INBOUND_DEBT_LOOKBACK_DAYS,
            verified_sync_origin=bucket["source_id"] in verified_sync_origins,
        )

    draft_repayments_by_source = defaultdict(list)
    for row in draft_linked_rows:
        draft_repayments_by_source[
            row.get(INBOUND_DEBT_SOURCE_FIELD)
        ].append(row.name)

    return {
        "now_local": now_local,
        "credit_events": events,
        "initial_remaining_by_bucket": {key: bucket["remaining_qty"] for key, bucket in buckets.items()},
        "buckets": buckets,
        "inconsistencies": inconsistencies,
        "draft_repayments_by_source": dict(draft_repayments_by_source),
        "context_original_ids": sorted({bucket["source_id"] for bucket in buckets.values()}),
    }


def _source_valuation_reconciliation_rows(
    item_code,
    source_wh,
    current_qty,
    valuation_rate,
    has_batch,
    has_serial,
):
    rows = []
    if has_serial:
        serial_nos = frappe.db.sql_list(
            """
            SELECT name FROM `tabSerial No`
            WHERE item_code = %s AND warehouse = %s
            """,
            (item_code, source_wh),
        )
        if len(serial_nos) == current_qty:
            rows.append({
                "item_code": item_code,
                "warehouse": source_wh,
                "qty": current_qty,
                "valuation_rate": valuation_rate,
                "serial_no": "\n".join(serial_nos),
            })
    elif has_batch:
        batches = frappe.get_all(
            "Batch", filters={"item": item_code}, fields=["name"]
        )
        for batch in batches:
            batch_qty = float(
                get_batch_qty(batch.name, source_wh, item_code) or 0
            )
            if batch_qty > 0:
                rows.append({
                    "item_code": item_code,
                    "warehouse": source_wh,
                    "qty": batch_qty,
                    "valuation_rate": valuation_rate,
                    "batch_no": batch.name,
                })
    else:
        rows.append({
            "item_code": item_code,
            "warehouse": source_wh,
            "qty": current_qty,
            "valuation_rate": valuation_rate,
        })
    return rows


def _valid_source_transfer_rows(
    item_code,
    source_wh,
    inbound_wh,
    requested_qty,
    valuation_rate,
    has_batch,
    has_serial,
):
    rows = []
    if requested_qty <= 0:
        return rows, 0
    if has_serial:
        whole_requested_qty = int(requested_qty)
        serial_nos = frappe.db.sql_list(
            """
            SELECT name FROM `tabSerial No`
            WHERE item_code = %s AND warehouse = %s
            LIMIT %s
            """,
            (item_code, source_wh, whole_requested_qty),
        )
        represented_qty = min(len(serial_nos), whole_requested_qty)
        if represented_qty > 0:
            rows.append({
                "item_code": item_code,
                "s_warehouse": source_wh,
                "t_warehouse": inbound_wh,
                "qty": represented_qty,
                "basic_rate": valuation_rate,
                "serial_no": "\n".join(serial_nos[:represented_qty]),
            })
        return rows, represented_qty
    if has_batch:
        remaining = requested_qty
        batches = frappe.get_all(
            "Batch",
            filters={"item": item_code},
            fields=["name"],
            order_by="creation asc",
        )
        for batch in batches:
            if remaining <= 0:
                break
            batch_qty = float(
                get_batch_qty(batch.name, source_wh, item_code) or 0
            )
            if batch_qty > 0:
                move_qty = min(batch_qty, remaining)
                rows.append({
                    "item_code": item_code,
                    "s_warehouse": source_wh,
                    "t_warehouse": inbound_wh,
                    "qty": move_qty,
                    "basic_rate": valuation_rate,
                    "batch_no": batch.name,
                })
                remaining -= move_qty
        return rows, requested_qty - remaining
    rows.append({
        "item_code": item_code,
        "s_warehouse": source_wh,
        "t_warehouse": inbound_wh,
        "qty": requested_qty,
        "basic_rate": valuation_rate,
    })
    return rows, requested_qty


def _submit_historical_debt_drafts(
    company,
    prep_wh,
    need_map,
    debt_ids_by_item,
    diagnostics,
    debt_lock=None,
):
    """Submit whole relevant Main/Finished Goods transfer drafts before repayment."""
    debt = _historical_debt_details(diagnostics)
    blocked_items = set(diagnostics.get("unverified_draft_item_codes") or [])
    submitted_by_item = defaultdict(list)
    if diagnostics.get("unverified_draft_scope_unknown"):
        return blocked_items | set(need_map), submitted_by_item
    if not need_map:
        return blocked_items, submitted_by_item

    try:
        draft_rows = frappe.get_all(
            "Stock Entry",
            filters={
                "docstatus": 0,
                "stock_entry_type": "Material Transfer",
                "company": company,
                "posting_date": ["<=", frappe.utils.today()],
            },
            fields=["name", "posting_date", "posting_time", "creation"],
            order_by="posting_date asc, posting_time asc, creation asc, name asc",
        )
        debt["second_pass_drafts_inspected"] = len(draft_rows)
        diagnostics["drafts_inspected"] += len(draft_rows)
    except Exception as exc:
        _record_historical_debt_failure(
            diagnostics,
            "52",
            "Historical-debt Main/Finished Goods transfer draft discovery or inspection failed",
            detail=_concise_inventory_exception(exc),
        )
        _record_inbound_flow_global_error(
            diagnostics,
            "Historical-debt draft search failed: "
            + _concise_inventory_exception(exc),
        )
        return set(need_map), submitted_by_item

    eligible_drafts = []
    inspection_failed = False
    needed_item_codes = {
        item_code
        for item_code, quantity in need_map.items()
        if quantity > INBOUND_DEBT_QTY_TOLERANCE and item_code not in blocked_items
    }
    for draft_row in draft_rows:
        try:
            draft = frappe.get_doc("Stock Entry", draft_row.name)
            if not _eligible_finished_to_prep_draft(
                draft,
                needed_item_codes,
                company,
                prep_wh,
            ):
                continue
            draft_plan = _prep_draft_movement_plan(draft, prep_wh)
            quantities = draft_plan["item_quantities"]
            if set(quantities) & blocked_items:
                blocked_items.update(quantities)
                continue
            relevant_codes = sorted(set(draft_plan["qualifying_prep_quantities"]) & needed_item_codes)
            eligible_drafts.append((draft.name, relevant_codes))
            debt["second_pass_drafts_eligible"] += 1
            diagnostics["drafts_eligible"] += 1
            related_source_ids = sorted({
                source_id
                for item_code in relevant_codes
                for source_id in debt_ids_by_item.get(item_code, [])
            })
            _upsert_inventory_document(
                diagnostics,
                "Stock Entry",
                draft.name,
                "Complete an existing Main/Finished Goods transfer draft before "
                "historical synthetic Inbound debt repayment",
                "pre-existing draft acted upon by the historical-debt phase",
                "selected; pending immediate revalidation",
                source_warehouses=draft_plan["sources"],
                target_warehouse=", ".join(draft_plan["targets"]),
                movement_quantity=sum(quantities.values()),
                affected_item_count=len(quantities),
                extra_details={
                    "debt_source_reconciliation_ids": related_source_ids,
                },
            )
        except Exception as exc:
            inspection_failed = True
            _record_historical_debt_failure(
                diagnostics,
                "52",
                "Historical-debt Main/Finished Goods transfer draft discovery or inspection failed",
                draft_row.name,
                _concise_inventory_exception(exc),
            )

    # An unread candidate could itself be relevant. Do not make reductions when
    # the required second-pass search cannot be proven complete.
    if inspection_failed:
        return set(need_map), submitted_by_item

    for draft_name, initially_relevant_codes in eligible_drafts:
        if diagnostics.get("unverified_draft_scope_unknown"):
            blocked_items.update(need_map)
            break
        try:
            draft = frappe.get_doc("Stock Entry", draft_name)
            draft.reload()
            currently_needed = {
                item_code
                for item_code, quantity in need_map.items()
                if quantity > INBOUND_DEBT_QTY_TOLERANCE
                and item_code not in blocked_items
            }
            if not _eligible_finished_to_prep_draft(
                draft,
                currently_needed,
                company,
                prep_wh,
            ):
                raise RuntimeError(
                    "draft no longer satisfies the existing whole-document "
                    "Main/Finished Goods-source draft eligibility rules"
                )
            draft_plan = _prep_draft_movement_plan(draft, prep_wh)
            draft_quantities = draft_plan["item_quantities"]
            if set(draft_quantities) & blocked_items:
                blocked_items.update(draft_quantities)
                raise RuntimeError("Whole draft touches an item held after an unverified transfer")
            relevant_codes = sorted(set(draft_plan["qualifying_prep_quantities"]) & currently_needed)
            before_quantities = _read_prep_draft_balances(draft_plan)
        except Exception as exc:
            diagnostics["drafts_revalidation_ineligible"] += 1
            blocked_items.update(initially_relevant_codes)
            _record_historical_debt_failure(
                diagnostics,
                "52",
                "A historical-debt draft failed immediate whole-document revalidation",
                draft_name,
                _concise_inventory_exception(exc),
            )
            _upsert_inventory_document(
                diagnostics,
                "Stock Entry",
                draft_name,
                "Complete an existing Main/Finished Goods transfer draft before "
                "historical synthetic Inbound debt repayment",
                "pre-existing draft acted upon by the historical-debt phase",
                "revalidation failed; not submitted",
            )
            continue

        _upsert_inventory_document(diagnostics, "Stock Entry", draft_name,
            "Complete an existing Main/Finished Goods source draft before historical debt repayment",
            "pre-existing draft acted upon by the historical-debt phase", "revalidated; pending submission",
            source_warehouses=draft_plan["sources"], target_warehouse=", ".join(draft_plan["targets"]))
        if not _authorize_main_to_prep_draft(draft, draft_plan, diagnostics):
            continue
        if DEBUG:
            diagnostics["drafts_debug_would_submit"] += 1
            blocked_items.update(relevant_codes)
            _upsert_inventory_document(
                diagnostics,
                "Stock Entry",
                draft_name,
                "Complete an existing Main/Finished Goods transfer draft before "
                "historical synthetic Inbound debt repayment",
                "pre-existing draft acted upon by the historical-debt phase",
                "DEBUG: remained draft; submission not attempted",
            )
            _record_inbound_flow_event(
                diagnostics,
                "DEBUG-only historical-debt draft submission",
                reason="Whole existing draft would be submitted before debt repayment",
                document_name=draft_name,
                quantity=sum(draft_quantities.values()),
            )
            continue

        diagnostics["drafts_attempted"] += 1
        savepoint_name = "amazon_debt_finished_to_prep_" + re.sub(
            r"[^A-Za-z0-9_]", "_", draft_name
        )
        committed = False
        commit_attempted = False
        try:
            frappe.db.savepoint(savepoint_name)
            draft_plan["submit_started_at"] = frappe.utils.now_datetime()
            if (draft_plan["set_posting_time"] and _prep_draft_posting_datetime(
                    draft_plan["posting_date"], draft_plan["posting_time"], "Explicit draft")
                    > draft_plan["submit_started_at"]):
                raise RuntimeError("Explicit transfer posting timestamp is in the future; draft not submitted")
            if not _authorize_main_to_prep_draft(draft, draft_plan, diagnostics, consume=True):
                continue
            if debt_lock is not None and (not hasattr(debt_lock, "owned") or not debt_lock.owned()):
                raise RuntimeError("Debt lock ownership lost before draft submission")
            draft.submit()
            draft_plan["submit_finished_at"] = frappe.utils.now_datetime()
            commit_attempted = True
            frappe.db.commit()
            committed = True
            _verify_prep_draft_movement(draft, draft_plan, before_quantities)

            moved_total = sum(draft_quantities.values())
            diagnostics["drafts_submitted_verified"] += 1
            diagnostics["submitted_finished_to_prep_qty"] += draft_plan["prep_by_source"].get(FINISHED_GOODS_WAREHOUSE, 0)
            diagnostics["submitted_main_to_prep_qty"] = diagnostics.get("submitted_main_to_prep_qty", 0) + draft_plan["prep_by_source"].get(MAIN_TO_PREP_SOURCE_WAREHOUSE, 0)
            net_prep = sum(draft_plan["prep_net"].values())
            diagnostics["submitted_draft_net_prep_qty"] = diagnostics.get("submitted_draft_net_prep_qty", 0) + net_prep
            debt["second_pass_net_prep_qty"] = debt.get("second_pass_net_prep_qty", 0) + net_prep
            debt["second_pass_drafts_submitted"] += 1
            debt["second_pass_draft_qty"] += moved_total
            if draft_name not in debt["second_pass_draft_ids"]:
                debt["second_pass_draft_ids"].append(draft_name)
            for item_code in relevant_codes:
                submitted_by_item[item_code].append(draft_name)
            _upsert_inventory_document(
                diagnostics,
                "Stock Entry",
                draft_name,
                "Complete an existing Main/Finished Goods transfer draft before "
                "historical synthetic Inbound debt repayment",
                "pre-existing draft acted upon by the historical-debt phase",
                "submitted, committed, and movement verified",
                extra_details={"draft_posting_verification": draft_plan.get("posting_verification", {})},
            )
            _record_inbound_flow_event(
                diagnostics,
                "Historical-debt Main/Finished Goods transfer draft submitted and verified",
                reason=(
                    "The entire eligible existing draft was submitted before "
                    "historical debt repayment"
                ),
                document_name=draft_name,
                quantity=moved_total,
            )
        except Exception as exc:
            # Whole-document uncertainty includes debt items routed somewhere
            # other than Prep, not merely the rows that triggered eligibility.
            affected_items = set(draft_quantities) | set(getattr(exc, "_fba_draft_affected_item_codes", ()))
            blocked_items.update(affected_items)
            reason = _concise_inventory_exception(exc)
            if committed or commit_attempted:
                affected_items = _hold_unverified_prep_draft(
                    draft_name, draft, draft_plan, diagnostics, exc)
                blocked_items.update(affected_items)
                if diagnostics.get("unverified_draft_scope_unknown"):
                    blocked_items.update(need_map)
                diagnostics["drafts_committed_unverified"] += 1
                status = ("submitted and committed; movement verification failed" if committed
                          else "commit attempted; transfer outcome unverified; held for review")
            else:
                diagnostics["drafts_failed_submission"] += 1
                status = "submission failed"
                try:
                    frappe.db.rollback(save_point=savepoint_name)
                except Exception as rollback_exc:
                    affected_items = _hold_unverified_prep_draft(
                        draft_name, draft, draft_plan, diagnostics, exc)
                    blocked_items.update(affected_items)
                    if diagnostics.get("unverified_draft_scope_unknown"):
                        blocked_items.update(need_map)
                    reason += "; savepoint rollback failed: " + _concise_inventory_exception(
                        rollback_exc
                    )
            _record_historical_debt_failure(
                diagnostics,
                "53",
                "A historical-debt draft submission or movement verification failed",
                draft_name,
                reason,
            )
            _upsert_inventory_document(
                diagnostics,
                "Stock Entry",
                draft_name,
                "Complete an existing Main/Finished Goods transfer draft before "
                "historical synthetic Inbound debt repayment",
                "pre-existing draft acted upon by the historical-debt phase",
                status,
                extra_details={"draft_posting_verification": draft_plan.get("posting_verification", {})},
            )
            _record_inbound_flow_event(
                diagnostics,
                "Historical-debt draft submission or verification failed",
                reason=reason,
                document_name=draft_name,
                quantity=sum(draft_quantities.values()),
            )

    return blocked_items, submitted_by_item


def _historical_debt_bin_data(item_code, warehouse):
    data = frappe.db.get_value(
        "Bin",
        {"item_code": item_code, "warehouse": warehouse},
        ["actual_qty", "valuation_rate"],
        as_dict=True,
    ) or {}
    return {
        "actual_qty": float(data.get("actual_qty") or 0),
        "valuation_rate": float(data.get("valuation_rate") or 0),
    }


def _older_context_debt_report_lines(review):
    if not review:
        return []
    return ["", "Historical credit attribution: complete relevant ERP history; "
            "only original debt ages 1-14 days may be repaid.",
            "Status: " + str(review.get("status", "unavailable"))]


def _older_context_debt_diagnostic(discovery, settings, debt, blocked_items=()):
    # Former 8-14-day what-if is now the real policy. Older origins are retained
    # only to keep manual FIFO credits attached to the obligations they paid.
    return {"status": "days 1-14 actionable; older evidence is attribution only",
            "historical_attribution_only": True}


def _process_historical_inbound_debt(settings, diagnostics):
    """Repay recent synthetic Inbound stock after the regular run is complete.

    Known new warehouse movements use the existing Material Transfer paths.
    Here the destination was already credited synthetically, without a proven
    physical destination for the duplicate source balance. A source-only
    reconciliation repairs that duplicate; a transfer would add Inbound twice.
    """
    if diagnostics is None:
        return
    debt = _historical_debt_details(diagnostics)
    if diagnostics.get("unverified_draft_scope_unknown"):
        debt["status"] = "stopped: unverified draft impact could not be bounded"
        return
    debt["status"] = "starting"
    debt["older_context_review"] = {"status": "not assessed; real debt phase not completed"}
    lock = None
    lock_acquired = False
    try:
        cache = getattr(frappe, "cache", None)
        if callable(cache) and not hasattr(cache, "lock"):
            cache = cache()
        if cache is None or not hasattr(cache, "lock"):
            raise RuntimeError("Frappe cache does not expose a distributed lock")
        lock = cache.lock(
            INBOUND_DEBT_LOCK_KEY,
            timeout=INBOUND_DEBT_LOCK_TIMEOUT_SECONDS,
            blocking_timeout=0,
        )
        lock_acquired = bool(lock.acquire(blocking=False))
        if not lock_acquired:
            debt["lock_status"] = "already held; cleanup safely skipped"
            debt["status"] = "skipped because another cleanup run owns the lock"
            return
        debt["lock_status"] = "acquired"

        stock_reconciliation_meta = frappe.get_meta("Stock Reconciliation")
        if not stock_reconciliation_meta.has_field(INBOUND_DEBT_SOURCE_FIELD):
            _record_historical_debt_failure(
                diagnostics,
                "48",
                "The required historical Inbound debt source field is absent",
                INBOUND_DEBT_SOURCE_FIELD,
            )
            debt["status"] = "stopped because the required custom field is absent"
            return

        company = settings.company
        prep_wh = settings.custom_amazon_fba_staging_area
        inbound_wh = settings.custom_amazon_inbound_warehouse
        adjustment_account = settings.custom_amazon_inventory_adjustment_account
        discovery = _discover_historical_inbound_debt(
            company,
            inbound_wh,
            prep_wh,
        )
        buckets = discovery["buckets"]
        debt["context_original_count"] = len(
            discovery["context_original_ids"]
        )
        actionable_buckets = [
            bucket for bucket in buckets.values() if bucket["actionable"]
        ]
        actionable_source_ids = sorted({
            bucket["source_id"] for bucket in actionable_buckets
        })
        debt["actionable_original_count"] = len(actionable_source_ids)
        debt["actionable_bucket_count"] = len(actionable_buckets)
        debt["actionable_original_ids"] = actionable_source_ids
        debt["original_debt_qty"] = sum(
            bucket["original_qty"] for bucket in actionable_buckets
        )
        debt["linked_repayment_qty"] = sum(
            bucket["linked_repayment_qty"] for bucket in actionable_buckets
        )
        debt["manual_reduction_credit_qty"] = sum(
            bucket["manual_reduction_qty"] for bucket in actionable_buckets
        )
        debt["remaining_before_new_repayment_qty"] = sum(
            bucket["remaining_qty"] for bucket in actionable_buckets
        )
        debt["manual_reconciliation_ids"] = sorted({
            document_id
            for bucket in actionable_buckets
            for document_id in bucket["manual_documents"]
        })

        for identifier, detail in discovery["inconsistencies"]:
            source_id = None
            for bucket in actionable_buckets:
                if identifier in bucket["linked_documents"]:
                    source_id = bucket["source_id"]
                    break
            if source_id is None and not any(
                source in detail for source in actionable_source_ids
            ):
                continue
            _record_historical_debt_failure(
                diagnostics,
                "50",
                "Historical debt repayment data is materially inconsistent or overpaid",
                identifier,
                detail,
            )

        blocked_source_ids = set()
        for source_id, draft_names in sorted(
            discovery["draft_repayments_by_source"].items()
        ):
            if source_id not in actionable_source_ids:
                continue
            blocked_source_ids.add(source_id)
            for draft_name in sorted(draft_names):
                _record_historical_debt_failure(
                    diagnostics,
                    "54",
                    "An existing draft historical-debt repayment reconciliation requires review",
                    draft_name,
                    f"references original reconciliation {source_id}",
                )
                _upsert_inventory_document(
                    diagnostics,
                    "Stock Reconciliation",
                    draft_name,
                    "Draft repayment of historical synthetic Amazon FBA Inbound inventory",
                    "pre-existing draft discovered by the historical-debt phase",
                    "draft; not counted as repayment and original source blocked",
                    source_warehouses=[prep_wh, FINISHED_GOODS_WAREHOUSE],
                    movement_quantity=0,
                    extra_details={
                        "debt_source_reconciliation_id": source_id,
                    },
                )

        repayable_buckets = [
            bucket
            for bucket in actionable_buckets
            if bucket["remaining_qty"] > INBOUND_DEBT_QTY_TOLERANCE
            and not bucket["overpaid"]
            and bucket["source_id"] not in blocked_source_ids
        ]
        need_map = defaultdict(float)
        debt_ids_by_item = defaultdict(list)
        for bucket in repayable_buckets:
            need_map[bucket["item_code"]] += bucket["remaining_qty"]
            if bucket["source_id"] not in debt_ids_by_item[bucket["item_code"]]:
                debt_ids_by_item[bucket["item_code"]].append(bucket["source_id"])

        if not hasattr(lock, "owned") or not lock.owned():
            raise RuntimeError("Debt lock ownership lost during history scan; no new repayment authorized")
        blocked_items, submitted_drafts_by_item = (
            _submit_historical_debt_drafts(
                company,
                prep_wh,
                need_map,
                debt_ids_by_item,
                diagnostics,
                debt_lock=lock,
            )
        )

        if diagnostics.get("unverified_draft_scope_unknown"):
            debt["status"] = "stopped: unverified draft impact could not be bounded"
            return

        buckets_by_source = defaultdict(list)
        for bucket in repayable_buckets:
            buckets_by_source[bucket["source_id"]].append(bucket)
        source_order = sorted(
            buckets_by_source,
            key=lambda source_id: (
                min(
                    bucket["created_at"]
                    for bucket in buckets_by_source[source_id]
                ),
                source_id,
            ),
        )
        batch_serial_reported = set()
        source_read_reported = set()

        for source_id in source_order:
            if not hasattr(lock, "owned") or not lock.owned():
                raise RuntimeError("Debt lock ownership lost; remaining repayments stopped")
            source_buckets = sorted(
                buckets_by_source[source_id],
                key=lambda bucket: bucket["item_code"],
            )
            rows = []
            current_quantities = {}
            allocations = {}
            bucket_by_item = {}

            # These reads occur after every required draft has been committed and
            # verified. Re-read again for each original document, oldest first.
            for bucket in source_buckets:
                item_code = bucket["item_code"]
                if item_code in blocked_items:
                    continue
                try:
                    item_flags = frappe.db.get_value(
                        "Item",
                        item_code,
                        ["has_batch_no", "has_serial_no", "valuation_rate"],
                        as_dict=True,
                    ) or {}
                    if item_flags.get("has_batch_no") or item_flags.get("has_serial_no"):
                        if item_code not in batch_serial_reported:
                            batch_serial_reported.add(item_code)
                            _record_historical_debt_failure(
                                diagnostics,
                                "55",
                                "Batch or serial requirements prevent a safe historical-debt repayment row",
                                item_code,
                            )
                        continue
                    prep_data = _historical_debt_bin_data(item_code, prep_wh)
                    finished_data = _historical_debt_bin_data(
                        item_code, FINISHED_GOODS_WAREHOUSE
                    )
                except Exception as exc:
                    if item_code not in source_read_reported:
                        source_read_reported.add(item_code)
                        _record_historical_debt_failure(
                            diagnostics,
                            "51",
                            "A historical-debt source quantity could not be read or verified",
                            item_code,
                            _concise_inventory_exception(exc),
                        )
                    continue

                remaining = bucket["remaining_qty"]
                prep_repayment = min(
                    max(prep_data["actual_qty"], 0), remaining
                )
                finished_repayment = min(
                    max(finished_data["actual_qty"], 0),
                    remaining - prep_repayment,
                )
                if (
                    prep_repayment + finished_repayment
                    <= INBOUND_DEBT_QTY_TOLERANCE
                ):
                    continue

                item_valuation_rate = float(
                    item_flags.get("valuation_rate") or 0
                )
                bucket_by_item[item_code] = bucket
                for warehouse, warehouse_data, repayment in (
                    (prep_wh, prep_data, prep_repayment),
                    (
                        FINISHED_GOODS_WAREHOUSE,
                        finished_data,
                        finished_repayment,
                    ),
                ):
                    if repayment <= INBOUND_DEBT_QTY_TOLERANCE:
                        continue
                    target_qty = warehouse_data["actual_qty"] - repayment
                    if target_qty < -INBOUND_DEBT_QTY_TOLERANCE:
                        _record_historical_debt_failure(
                            diagnostics,
                            "51",
                            "A historical-debt source quantity could not be read or verified",
                            item_code,
                            f"planned {warehouse} target would be {target_qty}",
                        )
                        continue
                    valuation_rate = warehouse_data["valuation_rate"]
                    if valuation_rate <= 0:
                        valuation_rate = (
                            item_valuation_rate
                            if item_valuation_rate > 0
                            else 0.01
                        )
                    key = (item_code, warehouse)
                    current_quantities[key] = warehouse_data["actual_qty"]
                    allocations[key] = repayment
                    rows.append({
                        "item_code": item_code,
                        "warehouse": warehouse,
                        "qty": max(target_qty, 0),
                        "valuation_rate": valuation_rate,
                    })

            if not rows:
                continue

            # There is exactly one row per item/warehouse, and the combined
            # allocation for an item is capped at that original bucket's debt.
            repayment_metrics = _reconciliation_quantity_metrics(
                rows,
                current_quantities,
            )
            relevant_draft_ids = sorted({
                draft_name
                for item_code in bucket_by_item
                for draft_name in submitted_drafts_by_item.get(item_code, [])
            })
            manual_offsets = defaultdict(float)
            for bucket in source_buckets:
                for document_id, quantity in bucket["manual_documents"].items():
                    manual_offsets[document_id] += quantity
            manual_offset_details = [
                f"{document_id}: {quantity}"
                for document_id, quantity in sorted(manual_offsets.items())
            ]
            remaining_before = sum(
                bucket["remaining_qty"] for bucket in source_buckets
            )
            planned_prep = sum(
                quantity
                for (item_code, warehouse), quantity in allocations.items()
                if warehouse == prep_wh
            )
            planned_finished = sum(
                quantity
                for (item_code, warehouse), quantity in allocations.items()
                if warehouse == FINISHED_GOODS_WAREHOUSE
            )
            repayment_purpose = (
                "Amazon FBA Inbound debt repayment | "
                f"Original Inbound reconciliation: {source_id}"
            )
            stale_source_keys = []
            try:
                for key, planned_current_quantity in current_quantities.items():
                    immediate_quantity = _read_bin_actual_qty(key[0], key[1])
                    if (
                        abs(immediate_quantity - planned_current_quantity)
                        > INBOUND_DEBT_QTY_TOLERANCE
                    ):
                        stale_source_keys.append(
                            f"{key[0]}@{key[1]} changed from "
                            f"{planned_current_quantity} to {immediate_quantity}"
                        )
            except Exception as exc:
                stale_source_keys.append(_concise_inventory_exception(exc))
            if stale_source_keys:
                _record_historical_debt_failure(
                    diagnostics,
                    "51",
                    "A historical-debt source quantity could not be read or verified",
                    source_id,
                    "; ".join(stale_source_keys),
                )
                continue

            repayment_sr = None
            inserted = False
            submitted = False
            committed = False
            savepoint_name = "amazon_inbound_debt_repayment_" + re.sub(
                r"[^A-Za-z0-9_]", "_", source_id
            )
            try:
                frappe.db.savepoint(savepoint_name)
                repayment_sr = frappe.get_doc({
                    "doctype": "Stock Reconciliation",
                    "company": company,
                    "posting_date": frappe.utils.today(),
                    "purpose": "Stock Reconciliation",
                    "expense_account": adjustment_account,
                    INBOUND_DEBT_SOURCE_FIELD: source_id,
                    "items": rows,
                })
                if not lock.owned():
                    raise RuntimeError("Debt lock ownership lost before repayment insertion")
                repayment_sr.insert(ignore_permissions=True)
                inserted = True
                _attach_reconciliation_comments(repayment_sr, repayment_purpose, current_quantities,
                    {"debt_source_reconciliation": source_id, "remaining_debt_before": remaining_before,
                     "planned_prep_deduction": planned_prep, "planned_finished_deduction": planned_finished,
                     "manual_offsets": manual_offset_details, "relevant_drafts": relevant_draft_ids,
                     "matching_window_days": INBOUND_DEBT_LOOKBACK_DAYS})
                debt["repayment_documents_created"] += 1
                if repayment_sr.name not in debt["repayment_document_ids"]:
                    debt["repayment_document_ids"].append(repayment_sr.name)
                _upsert_inventory_document(
                    diagnostics,
                    "Stock Reconciliation",
                    repayment_sr.name,
                    repayment_purpose,
                    "newly created by the historical-debt phase",
                    "inserted as draft",
                    source_warehouses=sorted({key[1] for key in allocations}),
                    movement_quantity=planned_prep + planned_finished,
                    affected_item_count=len(bucket_by_item),
                    reconciliation_metrics=repayment_metrics,
                    extra_details={
                        "debt_source_reconciliation_id": source_id,
                        "debt_prep_qty": planned_prep,
                        "debt_finished_qty": planned_finished,
                        "debt_verified_qty": 0,
                        "debt_remaining_qty": remaining_before,
                        "debt_relevant_draft_ids": relevant_draft_ids,
                        "debt_manual_offsets": manual_offset_details,
                    },
                )
                if DEBUG:
                    frappe.db.commit()
                    committed = True
                    _upsert_inventory_document(
                        diagnostics,
                        "Stock Reconciliation",
                        repayment_sr.name,
                        repayment_purpose,
                        "newly created by the historical-debt phase",
                        "DEBUG draft; not submitted",
                    )
                    _record_inbound_flow_event(
                        diagnostics,
                        "DEBUG-only historical-debt repayment draft",
                        reason="No source quantity was reduced in DEBUG mode",
                        document_name=repayment_sr.name,
                        quantity=planned_prep + planned_finished,
                    )
                    continue

                if not lock.owned():
                    raise RuntimeError("Debt lock ownership lost before repayment submission")
                repayment_sr.submit()
                submitted = True
                frappe.db.commit()
                committed = True
                repayment_sr.reload()
                if repayment_sr.docstatus != 1:
                    raise RuntimeError(
                        "committed repayment reconciliation reloaded with "
                        f"docstatus={repayment_sr.docstatus}"
                    )

                posted_sles = _verified_reconciliation_movements(
                    [repayment_sr.name], [prep_wh, FINISHED_GOODS_WAREHOUSE], company)
                posted_reductions = defaultdict(float)
                for sle in posted_sles:
                    # A positive delta is an unexpected increase, not a repayment.
                    posted_reductions[(sle.item_code, sle.warehouse)] += -sle.actual_qty

                verification_failures = []
                unexpected_keys = set(posted_reductions) - set(allocations)
                if unexpected_keys:
                    verification_failures.append(
                        "unexpected negative ledger rows: "
                        + ", ".join(
                            f"{item_code}@{warehouse}"
                            for item_code, warehouse in sorted(unexpected_keys)
                        )
                    )
                for key, planned_quantity in allocations.items():
                    actual_reduction = posted_reductions.get(key, 0)
                    if abs(actual_reduction - planned_quantity) > INBOUND_DEBT_QTY_TOLERANCE:
                        verification_failures.append(
                            f"{key[0]}@{key[1]} ledger reduction "
                            f"{actual_reduction} != planned {planned_quantity}"
                        )
                    fresh_quantity = _read_bin_actual_qty(key[0], key[1])
                    observed_reduction = current_quantities[key] - fresh_quantity
                    if abs(observed_reduction - planned_quantity) > INBOUND_DEBT_QTY_TOLERANCE:
                        verification_failures.append(
                            f"{key[0]}@{key[1]} Bin reduction "
                            f"{observed_reduction} != planned {planned_quantity}"
                        )
                if verification_failures:
                    raise RuntimeError("; ".join(verification_failures))

                verified_prep = sum(
                    quantity
                    for (item_code, warehouse), quantity in posted_reductions.items()
                    if warehouse == prep_wh
                )
                verified_finished = sum(
                    quantity
                    for (item_code, warehouse), quantity in posted_reductions.items()
                    if warehouse == FINISHED_GOODS_WAREHOUSE
                )
                for item_code, bucket in bucket_by_item.items():
                    verified_for_item = sum(
                        posted_reductions.get((item_code, warehouse), 0)
                        for warehouse in (prep_wh, FINISHED_GOODS_WAREHOUSE)
                    )
                    bucket["remaining_qty"] = max(
                        bucket["remaining_qty"] - verified_for_item,
                        0,
                    )
                remaining_after = sum(
                    bucket["remaining_qty"] for bucket in source_buckets
                )
                debt["prep_repayment_qty"] += verified_prep
                debt["finished_goods_repayment_qty"] += verified_finished
                debt["verified_repayment_qty"] += (
                    verified_prep + verified_finished
                )
                _upsert_inventory_document(
                    diagnostics,
                    "Stock Reconciliation",
                    repayment_sr.name,
                    repayment_purpose,
                    "newly created by the historical-debt phase",
                    "submitted, committed, and ledger/Bin movement verified",
                    movement_quantity=verified_prep + verified_finished,
                    extra_details={
                        "debt_source_reconciliation_id": source_id,
                        "debt_prep_qty": verified_prep,
                        "debt_finished_qty": verified_finished,
                        "debt_verified_qty": verified_prep + verified_finished,
                        "debt_remaining_qty": remaining_after,
                        "debt_relevant_draft_ids": relevant_draft_ids,
                        "debt_manual_offsets": manual_offset_details,
                    },
                )
                _record_inbound_flow_event(
                    diagnostics,
                    "Historical synthetic Inbound debt repayment submitted and verified",
                    reason=f"Repayment references original reconciliation {source_id}",
                    document_name=repayment_sr.name,
                    quantity=verified_prep + verified_finished,
                )
            except Exception as exc:
                reason = _concise_inventory_exception(exc)
                repayment_name = getattr(repayment_sr, "name", None)
                if committed or submitted:
                    code = "57"
                    summary = (
                        "A submitted historical-debt repayment state or source "
                        "reduction could not be verified"
                    )
                    status = "submitted state or source movement unverified"
                else:
                    code = "56"
                    summary = (
                        "Historical-debt repayment reconciliation insertion or "
                        "submission failed"
                    )
                    status = "submission failed" if inserted else "insertion failed"
                    try:
                        frappe.db.rollback(save_point=savepoint_name)
                    except Exception as rollback_exc:
                        reason += "; savepoint rollback failed: " + _concise_inventory_exception(
                            rollback_exc
                        )
                _record_historical_debt_failure(
                    diagnostics,
                    code,
                    summary,
                    repayment_name or source_id,
                    reason,
                )
                _upsert_inventory_document(
                    diagnostics,
                    "Stock Reconciliation",
                    repayment_name,
                    repayment_purpose,
                    "newly created by the historical-debt phase",
                    status,
                    source_warehouses=sorted({key[1] for key in allocations}),
                    movement_quantity=planned_prep + planned_finished,
                    affected_item_count=len(bucket_by_item),
                    reconciliation_metrics=repayment_metrics,
                    extra_details={
                        "debt_source_reconciliation_id": source_id,
                        "debt_prep_qty": 0,
                        "debt_finished_qty": 0,
                        "debt_verified_qty": 0,
                        "debt_remaining_qty": remaining_before,
                        "debt_relevant_draft_ids": relevant_draft_ids,
                        "debt_manual_offsets": manual_offset_details,
                    },
                )
                _record_inbound_flow_event(
                    diagnostics,
                    "Historical synthetic Inbound debt repayment failed or was unverified",
                    reason=reason,
                    document_name=repayment_name,
                    quantity=planned_prep + planned_finished,
                )

        debt["remaining_after_new_repayment_qty"] = sum(
            bucket["remaining_qty"] for bucket in actionable_buckets
        )
        debt["status"] = (
            "completed with recorded failures"
            if debt.get("failure_examples")
            else "completed"
        )
        try:
            debt["older_context_review"] = _older_context_debt_diagnostic(
                discovery, settings, debt, blocked_items)
        except Exception as diagnostic_exc:
            # An informational estimate must never change stock, repayment
            # status, failure triggers, or the actual remaining debt.
            debt["older_context_review"] = {"status": "diagnostic unavailable",
                "reason": _concise_inventory_exception(diagnostic_exc)[:500]}

    except Exception as exc:
        debt["status"] = "stopped by historical-debt phase failure"
        _record_historical_debt_failure(
            diagnostics,
            "49",
            "Historical Inbound debt discovery or cleanup failed",
            detail=_concise_inventory_exception(exc),
        )
        _record_inbound_flow_global_error(
            diagnostics,
            "Historical Inbound debt cleanup failed: "
            + _concise_inventory_exception(exc),
        )
    finally:
        if lock_acquired and lock is not None:
            try:
                if hasattr(lock, "owned") and not lock.owned():
                    raise RuntimeError(
                        "distributed lock ownership was lost before cleanup ended"
                    )
                lock.release()
                debt["lock_status"] = "released"
            except Exception as exc:
                debt["lock_status"] = "release failed"
                _record_historical_debt_failure(
                    diagnostics,
                    "58",
                    "The historical-debt distributed lock could not be safely released",
                    detail=_concise_inventory_exception(exc),
                )


# Persistent FC-transfer protection is separate from the 14-day Inbound/Main
# transition ledger. Four days means 96 elapsed UTC hours, not calendar dates.
FC_TRANSFER_HOLD_DAYS = 4
FC_TRANSFER_STATE_NAME = "amazon_fba_fc_transfer_hold.json"
FC_TRANSFER_MAX_STATE_BYTES = 32 * 1024 * 1024
FC_TRANSFER_MAX_ASINS = 50000
FC_TRANSFER_MAX_LOTS_PER_ASIN = 1000
FC_TRANSFER_IDLE_RETENTION_DAYS = 30


def _fc_transfer_time(value):
    if not isinstance(value, str):
        raise ValueError("FC-transfer timestamp must be a string")
    # Python 3.10 does not accept Amazon's trailing Z directly.
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    result = datetime.fromisoformat(normalized)
    if result.tzinfo is None or result.utcoffset() is None:
        raise ValueError("FC-transfer timestamp must have a UTC offset")
    return result.astimezone(timezone.utc)


def _fc_transfer_int(value):
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= 10 ** 12:
        raise ValueError("FC-transfer quantity must be a bounded nonnegative integer")
    return value


def _fc_transfer_json_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate FC-transfer state key")
        result[key] = value
    return result


class _FbaFcTransferWindow:
    """Durable raw observations and independently expiring missing-FC lots.

    First observations only establish baselines: no past-report backfill. The
    old one-cycle inbound matcher keeps its behavior. Any reduction in its
    protected inbound target has first claim on fresh C/F gains on the same
    saved-observation edge (F first, then Core).
    Only the unused fresh gains retire FC lots FIFO. This deliberately retains
    ambiguous FC stock until its original deadline rather than spending one
    arrival twice across different report/LIVE time horizons.

    The state is observation evidence, not an ERP write queue. Saving it before
    any ERP mutations makes retries/crashes idempotent, even when a later stock
    document fails. Corrupt/unwritable state stops the run before stock writes.
    """

    def __init__(self, settings, diagnostics, now=None, path=None):
        self.now = now or datetime.now(timezone.utc)
        if self.now.tzinfo is None or self.now.utcoffset() is None:
            raise ValueError("FC-transfer clock must be timezone aware")
        self.now = self.now.astimezone(timezone.utc)
        self.path = Path(path) if path is not None else Path(__file__).resolve().parent / FC_TRANSFER_STATE_NAME
        self.marker = self.path.with_suffix(".initialized")
        self.scope = {
            "site": str(getattr(getattr(frappe, "local", None), "site", "") or ""),
            "account": str(getattr(settings, "name", "") or ""),
            "company": settings.company,
            "main_warehouse": settings.afn_warehouse,
            "inbound_warehouse": settings.custom_amazon_inbound_warehouse,
            "marketplaces": sorted(set(parse_marketplaces(settings.custom_marketplace))),
        }
        self.diagnostics = diagnostics
        self.entries = {}
        self.lock = None
        self.ready = False
        self.stats = {"state_filename": self.path.name, "status": "not opened",
                      "baselines_created": 0, "lots_created": 0,
                      "new_missing_quantity": 0, "reappeared_quantity": 0,
                      "core_matched_quantity": 0, "expired_quantity": 0,
                      "expired_lots": 0, "unknown_observations": 0,
                      "replayed_observations": 0, "blocked_asins": 0,
                      "errors": [], "examples": []}
        diagnostics["fc_transfer_window"] = self.stats

    def error(self, message, asin=None):
        if len(self.stats["errors"]) < 10:
            self.stats["errors"].append(f"{asin or '<run>'}: {message}")
        _record_inventory_trigger(self.diagnostics, "FC_TRANSFER_HOLD",
                                  "FC-transfer protection needs review", asin or "state")

    def block(self, asin, reason, item_codes=()):
        window = self.diagnostics.get("_transition_window")
        if window is not None:
            window.blocked_asins.add(asin)
            window.blocked_items.update(item_codes)
            entry = self.entries.get(asin)
            if entry is not None:
                window.blocked_items.add(entry["item_code"])
        self.stats["blocked_asins"] += 1
        self.error(reason, asin)

    def open(self):
        try:
            fd = os.open(str(self.path.with_suffix(".lock")),
                         os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            self.lock = os.fdopen(fd, "a+")
            fcntl.flock(self.lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            if self.path.is_symlink() or self.marker.is_symlink():
                raise ValueError("Refusing symlink FC-transfer state or marker")
            if not self.path.exists():
                if self.marker.exists():
                    raise ValueError("Initialized FC-transfer state is missing; restore it before syncing")
                self.stats["status"] = "new; first observations are baselines only"
            else:
                if self.path.stat().st_size > FC_TRANSFER_MAX_STATE_BYTES:
                    raise ValueError("FC-transfer state exceeds size limit")
                with self.path.open("r", encoding="utf-8") as handle:
                    data = json.load(handle, object_pairs_hook=_fc_transfer_json_object)
                self.validate(data)
                self.entries = data["asins"]
                self.stats["status"] = "loaded"
            self.ready = True
            return True
        except Exception as exc:
            self.error(_concise_inventory_exception(exc))
            self.stats["status"] = "blocked; original state preserved; no ERP stock writes"
            self.finish()
            return False

    def validate(self, data):
        if (not isinstance(data, dict) or set(data) != {"schema_version", "scope", "updated_at", "asins"}
                or data["schema_version"] != 1 or isinstance(data["schema_version"], bool)
                or data["scope"] != self.scope):
            raise ValueError("Unsupported FC-transfer schema or account/site/warehouse scope")
        updated = _fc_transfer_time(data["updated_at"])
        if updated > self.now:
            raise ValueError("FC-transfer state is newer than the current clock")
        entries = data["asins"]
        if not isinstance(entries, dict) or len(entries) > FC_TRANSFER_MAX_ASINS:
            raise ValueError("Invalid or oversized FC-transfer ASIN state")
        seen_lots = set()
        for asin, entry in entries.items():
            if not isinstance(asin, str) or not asin.strip() or len(asin) > 100:
                raise ValueError("Invalid FC-transfer ASIN key")
            if (not isinstance(entry, dict) or set(entry) != {
                    "item_code", "observed_at", "source_key", "snapshot", "protected_inbound", "lots"}):
                raise ValueError("Invalid FC-transfer entry fields")
            if (not isinstance(entry["item_code"], str) or not entry["item_code"]
                    or len(entry["item_code"]) > 1000
                    or not isinstance(entry["source_key"], str) or not entry["source_key"]
                    or len(entry["source_key"]) > 1000):
                raise ValueError("Invalid FC-transfer item/source identity")
            observed = _fc_transfer_time(entry["observed_at"])
            if observed > updated:
                raise ValueError("FC-transfer observation is after state update")
            snapshot = entry["snapshot"]
            if not isinstance(snapshot, dict) or set(snapshot) != {"C", "S", "R", "F"}:
                raise ValueError("Invalid FC-transfer raw snapshot")
            for value in snapshot.values():
                _fc_transfer_int(value)
            if _fc_transfer_int(entry["protected_inbound"]) < snapshot["S"] + snapshot["R"]:
                raise ValueError("Protected inbound cannot be less than its raw S+R snapshot")
            lots = entry["lots"]
            if not isinstance(lots, list) or len(lots) > FC_TRANSFER_MAX_LOTS_PER_ASIN:
                raise ValueError("Invalid or oversized FC-transfer lot list")
            for lot in lots:
                if not isinstance(lot, dict) or set(lot) != {
                        "lot_id", "first_seen_at", "original_quantity", "remaining_quantity"}:
                    raise ValueError("Invalid FC-transfer lot fields")
                lot_id = lot["lot_id"]
                if not isinstance(lot_id, str) or not lot_id or len(lot_id) > 100 or lot_id in seen_lots:
                    raise ValueError("Missing/duplicate FC-transfer lot identity")
                seen_lots.add(lot_id)
                if _fc_transfer_time(lot["first_seen_at"]) > updated:
                    raise ValueError("FC-transfer lot begins in the future")
                original = _fc_transfer_int(lot["original_quantity"])
                remaining = _fc_transfer_int(lot["remaining_quantity"])
                if not 0 < remaining <= original:
                    raise ValueError("Invalid FC-transfer lot balance")

    def save(self):
        data = {"schema_version": 1, "scope": self.scope,
                "updated_at": self.now.isoformat(), "asins": self.entries}
        self.validate(data)
        payload = json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
        if len(payload.encode("utf-8")) > FC_TRANSFER_MAX_STATE_BYTES:
            raise ValueError("FC-transfer state exceeds size limit; no stock writes permitted")
        if DEBUG:
            self.stats["status"] = "DEBUG preview; production FC state unchanged"
            return
        if self.path.is_symlink() or self.marker.is_symlink():
            raise ValueError("Refusing symlink FC-transfer state or marker")
        # A separate permanent marker distinguishes first installation from a
        # later lost state file. A crash during initial setup fails closed.
        if not self.marker.exists():
            fd = os.open(str(self.marker), os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as marker:
                marker.write("FC-transfer state initialized; retain this marker and its JSON state.\n")
                marker.flush()
                os.fsync(marker.fileno())
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=str(self.path.parent),
                                             prefix=self.path.name + ".", suffix=".tmp", delete=False) as handle:
                temporary = handle.name
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self.path)
            temporary = None
            directory_fd = os.open(str(self.path.parent), os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        finally:
            if temporary is not None:
                os.unlink(temporary)
        self.stats["status"] = "saved before ERP stock writes"

    def consume(self, entry, quantity):
        consumed = 0
        for lot in sorted(entry["lots"], key=lambda row: (_fc_transfer_time(row["first_seen_at"]), row["lot_id"])):
            taken = min(quantity, lot["remaining_quantity"])
            lot["remaining_quantity"] -= taken
            consumed += taken
            quantity -= taken
            if not quantity:
                break
        entry["lots"] = [lot for lot in entry["lots"] if lot["remaining_quantity"]]
        return consumed

    def observe(self, asin, item_code, snapshot, observed_at, source_key,
                protected_inbound, legacy_main, current_main):
        """Return one protected Main target; never uses protected F as raw F."""
        snapshot = {key: _fc_transfer_int(snapshot[key]) for key in ("C", "S", "R", "F")}
        protected_inbound = _fc_transfer_int(protected_inbound)
        if protected_inbound < snapshot["S"] + snapshot["R"]:
            raise ValueError("Protected inbound cannot be less than raw S+R")
        if observed_at.tzinfo is None or observed_at.utcoffset() is None:
            raise ValueError("FC-transfer source clock must be timezone aware")
        observed_at = observed_at.astimezone(timezone.utc)
        if observed_at > self.now:
            raise ValueError("FC-transfer source observation is in the future")
        entry = self.entries.get(asin)
        if entry is not None and entry["item_code"] != item_code:
            self.block(asin, "ERP item mapping changed while FC evidence exists", (item_code,))
            return max(legacy_main, current_main)
        if entry is not None and observed_at <= _fc_transfer_time(entry["observed_at"]):
            self.stats["replayed_observations"] += 1
            # Identical reports may be reused, but cannot age or consume lots.
            if source_key == entry["source_key"] and snapshot == entry["snapshot"]:
                return snapshot["C"] + snapshot["F"] + sum(l["remaining_quantity"] for l in entry["lots"])
            self.block(asin, "Older or conflicting FC observation cannot replace the saved baseline")
            return max(legacy_main, current_main)
        # First installation is forward-only. An established positive raw FC
        # baseline survives outages: a newly observed loss starts its own clock.
        if entry is None:
            self.entries[asin] = {"item_code": item_code, "observed_at": observed_at.isoformat(),
                                  "source_key": source_key, "snapshot": snapshot,
                                  "protected_inbound": _fc_transfer_int(protected_inbound), "lots": []}
            self.stats["baselines_created"] += 1
            # Preserve the pre-existing one-cycle behavior on this initial run,
            # but never turn a past-report difference into a four-day FC lot.
            return legacy_main
        old = entry["snapshot"]
        f_gain = max(snapshot["F"] - old["F"], 0)
        c_gain = max(snapshot["C"] - old["C"], 0)
        inbound_drop = max(entry["protected_inbound"] - protected_inbound, 0)
        # Only the actual protected-Inbound reduction on this saved raw edge
        # claims fresh gains. Replaying an older report's allocations here would
        # incorrectly attribute a new FC reappearance to an already-received
        # inbound shipment. Ambiguous reductions get inbound priority.
        reserved_f = min(f_gain, inbound_drop)
        reserved_c = min(c_gain, max(inbound_drop - reserved_f, 0))
        self.stats["reappeared_quantity"] += self.consume(entry, f_gain - reserved_f)
        missing = max(old["F"] - snapshot["F"], 0)
        if missing:
            entry["lots"].append({"lot_id": uuid.uuid4().hex, "first_seen_at": self.now.isoformat(),
                                  "original_quantity": missing, "remaining_quantity": missing})
            self.stats["lots_created"] += 1
            self.stats["new_missing_quantity"] += missing
        self.stats["core_matched_quantity"] += self.consume(entry, c_gain - reserved_c)
        # Match FIFO before expiry: a return at the old lot's deadline must not
        # consume a newer, still-protected lot after discarding the oldest lot.
        remaining = []
        for lot in entry["lots"]:
            if (self.now - _fc_transfer_time(lot["first_seen_at"])).total_seconds() >= FC_TRANSFER_HOLD_DAYS * 86400:
                self.stats["expired_quantity"] += lot["remaining_quantity"]
                self.stats["expired_lots"] += 1
            else:
                remaining.append(lot)
        entry["lots"] = remaining
        entry.update(observed_at=observed_at.isoformat(), source_key=source_key,
                     snapshot=snapshot, protected_inbound=_fc_transfer_int(protected_inbound))
        held = sum(lot["remaining_quantity"] for lot in entry["lots"])
        if held and len(self.stats["examples"]) < 10:
            self.stats["examples"].append({"asin": asin, "item_code": item_code,
                "raw_fc": snapshot["F"], "held_fc": held,
                "oldest_expires_at": (min(_fc_transfer_time(lot["first_seen_at"]) for lot in entry["lots"])
                    + timedelta(days=FC_TRANSFER_HOLD_DAYS)).isoformat()})
        return snapshot["C"] + snapshot["F"] + held

    def prepare(self, main_targets, inbound_targets, today_source,
                live_snapshots, live_invalid_asins, live_global_error,
                live_observed_at, current_main_by_asin):
        if not self.ready:
            raise RuntimeError("FC-transfer protection is not ready")
        targets = sorted(set(main_targets) | set(self.entries))
        mappings = frappe.get_all("Item", filters={"custom_asin": ["in", targets],
            "disabled": 0, "is_stock_item": 1}, fields=["name", "custom_asin"])
        by_asin = defaultdict(list)
        for row in mappings:
            by_asin[row.custom_asin].append(row.name)
        for asin in targets:
            matches = by_asin.get(asin, [])
            if len(matches) != 1:
                if asin in self.entries:
                    self.block(asin, "Saved FC evidence has no unique enabled ERP item mapping", matches)
                continue
            snapshot = None
            observed_at = None
            source_key = None
            if not live_global_error and asin not in live_invalid_asins:
                candidate = live_snapshots.get(asin)
                if _snapshot_is_complete(candidate):
                    snapshot, observed_at = candidate, live_observed_at
                    source_key = "LIVE:" + live_observed_at.isoformat()
            if snapshot is None and today_source.get("available") and asin not in today_source.get("invalid_asins", {}):
                candidate = today_source.get("snapshots", {}).get(asin)
                report = today_source.get("report") or {}
                if _snapshot_is_complete(candidate) and report.get("reportId") and report.get("createdTime"):
                    try:
                        report_at = _fc_transfer_time(report["createdTime"])
                        if 0 <= (self.now - report_at).total_seconds() <= MYI_REPORT_LOOKBACK_HOURS * 3600:
                            snapshot, observed_at = candidate, report_at
                            source_key = "MYI:" + str(report["reportId"])
                    except (TypeError, ValueError, OverflowError):
                        pass
            legacy_main = main_targets.get(asin, max(current_main_by_asin.get(asin, 0), 0))
            current_main = max(current_main_by_asin.get(asin, 0), 0)
            if snapshot is None:
                self.stats["unknown_observations"] += 1
                # Unknown F/absence is never zero and never expiry evidence.
                if asin in self.entries:
                    self.block(asin, "No complete current FC observation; existing protection retained")
                main_targets[asin] = max(legacy_main, current_main)
                continue
            main_targets[asin] = self.observe(
                asin, matches[0], snapshot, observed_at, source_key,
                int(inbound_targets.get(asin, 0)), legacy_main, current_main)
        # Compact only idle entries with no unresolved protection. No unbounded
        # daily history or processed-ID set is stored. Never evict pending lots
        # or a positive raw-F baseline merely because the source went missing.
        self.entries = {asin: entry for asin, entry in self.entries.items()
            if entry["lots"] or entry["snapshot"]["F"] or (self.now - _fc_transfer_time(entry["observed_at"])).total_seconds()
            <= FC_TRANSFER_IDLE_RETENTION_DAYS * 86400}
        self.stats["pending_lots"] = sum(len(entry["lots"]) for entry in self.entries.values())
        self.stats["pending_quantity"] = sum(lot["remaining_quantity"] for entry in self.entries.values() for lot in entry["lots"])
        try:
            self.save()
        except Exception as exc:
            self.error("FC state could not be durably saved; no ERP stock writes: " + _concise_inventory_exception(exc))
            self.stats["status"] = "save failed; stock sync stopped"
            raise

    def finish(self):
        if self.lock is not None:
            try:
                fcntl.flock(self.lock.fileno(), fcntl.LOCK_UN)
            finally:
                self.lock.close()
                self.lock = None


def _fc_transfer_report_lines(diagnostics):
    stats = (diagnostics or {}).get("fc_transfer_window")
    if not stats:
        return []
    lines = ["", "FOUR-DAY FC-TRANSFER PROTECTION (96 ELAPSED HOURS)",
             "Forward-only raw observations; separate from the 14-day Inbound/Main window."]
    for key, value in stats.items():
        if key not in ("errors", "examples"):
            lines.append(f"{key}: {value}")
    lines.extend("FC-transfer error: " + value for value in stats["errors"])
    lines.extend("FC-transfer hold: " + json.dumps(value, sort_keys=True) for value in stats["examples"])
    return lines


# The transition ledger is deliberately separate from synthetic Inbound debt.
# Schema v1: one unresolved quantity lot per row, keyed by ERP item_code.
# context records company/site/warehouses and protected targets, never report IDs.
TRANSITION_WINDOW_DAYS = 14
TRANSITION_QTY_TOLERANCE = 1e-6
TRANSITION_CSV_NAME = "amazon_fba_transition_window_debt.csv"
TRANSITION_RELEASE = "INBOUND_RELEASE_WAITING_FOR_MAIN"
TRANSITION_NEED = "MAIN_INCREASE_WAITING_FOR_INBOUND"
TRANSITION_FIELDS = (
    "schema_version", "lot_id", "item_code", "asin", "direction",
    "first_seen_at", "last_seen_at", "original_quantity", "remaining_quantity",
    "context",
)


def _transition_quantity(value):
    quantity = float(value)
    if not math.isfinite(quantity) or quantity < 0:
        raise ValueError("Transition quantity must be finite and nonnegative")
    return 0.0 if quantity <= TRANSITION_QTY_TOLERANCE else quantity


def _transition_timestamp(value):
    result = datetime.fromisoformat(value)
    if result.tzinfo is None or result.utcoffset() is None:
        raise ValueError("Transition timestamps must include a UTC offset")
    return result.astimezone(ZoneInfo("America/Los_Angeles"))


def _transition_age_seconds(lot, now):
    # UTC elapsed time avoids expiring an hour early across a DST change.
    return (now.astimezone(timezone.utc) -
            lot["first_seen_at"].astimezone(timezone.utc)).total_seconds()


def _transition_item_blocked(diagnostics, item_code, asin=None):
    diagnostics = diagnostics or {}
    if (diagnostics.get("unverified_draft_scope_unknown")
            or item_code in (diagnostics.get("unverified_draft_item_codes") or [])):
        return True
    window = diagnostics.get("_transition_window")
    return bool(window and (item_code in window.blocked_items or
                            asin in window.blocked_asins))


class _FbaTransitionWindow:
    """Locked, bounded waiting ledger; fresh protected-target gaps own quantity.

    Only verified documents consume lots FIFO. Disappearing gaps trim newest
    lots first. The lock spans the regular inventory and historical debt phases;
    atomic replacement occurs only after their outcomes are known. A committed
    movement followed by a crash is recovered from fresh Bin gaps on the next
    run, rather than replaying the CSV as a command or summing daily snapshots.
    """

    def __init__(self, settings, diagnostics, now=None, path=None):
        self.settings = settings
        self.diagnostics = diagnostics
        self.now = now or datetime.now(ZoneInfo("America/Los_Angeles"))
        self.path = Path(path) if path is not None else Path(__file__).resolve().parent / TRANSITION_CSV_NAME
        self.inbound_wh = settings.custom_amazon_inbound_warehouse
        self.main_wh = settings.afn_warehouse
        self.scope = {
            "company": settings.company,
            "site": str(getattr(getattr(frappe, "local", None), "site", "") or ""),
            "inbound_warehouse": self.inbound_wh, "main_warehouse": self.main_wh,
        }
        self.lots = []
        self.items = {}
        self.blocked_items = set()
        self.blocked_asins = set()
        self.lock = None
        self.readable = False
        self.unsafe_transaction = False
        self.stats = dict.fromkeys((
            "same_day_overlap", "historical_overlap", "transferred_quantity",
            "same_day_matched_quantity", "historical_matched_quantity", "lots_created",
            "lots_updated", "lots_removed_disappeared", "lots_partially_matched",
            "lots_fully_matched", "lots_expired", "expired_reconciled_quantity",
            "rows_retained_after_failure", "csv_read_validation_failures", "csv_write_failures",
        ), 0)
        self.stats.update({"csv_filename": self.path.name, "errors": [], "expired_examples": [],
                           "transfers": [], "status": "not opened"})
        diagnostics["transition_window"] = self.stats
        diagnostics["_transition_window"] = self

    def count(self, name, quantity=1):
        self.stats[name] = self.stats.get(name, 0) + quantity

    def error(self, kind, message, item_code=None):
        self.count(kind + "_failures")
        self.count("error_count")
        if len(self.stats["errors"]) < 10:
            self.stats["errors"].append(f"{kind}: {item_code or '<run>'}: {message}")
        _record_inventory_trigger(self.diagnostics, "TW_" + kind,
                                  "Amazon transition-window " + kind + " failure",
                                  item_code or kind)

    def open(self):
        try:
            # Keep the lock inode; unlinking it permits simultaneous lock owners.
            fd = os.open(str(self.path.with_suffix(".lock")),
                         os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            self.lock = os.fdopen(fd, "a+")
            fcntl.flock(self.lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except Exception as exc:
            self.error("lock", _concise_inventory_exception(exc))
            if self.lock is not None:
                self.lock.close()
                self.lock = None
            return False
        try:
            if self.path.is_symlink():
                raise ValueError("Refusing a symlink transition CSV")
            if not self.path.exists():
                if not DEBUG:
                    self.save()
                self.readable = True
                self.stats["status"] = "new ledger"
                return True
            with self.path.open("r", encoding="utf-8", newline="") as handle:
                reader = csv.DictReader(handle, strict=True)
                if reader.fieldnames is None:  # A zero-byte file is an empty ledger.
                    self.readable = True
                    self.stats["status"] = "empty ledger"
                    return True
                if tuple(reader.fieldnames) != TRANSITION_FIELDS:
                    raise ValueError("Unexpected transition CSV header")
                seen = set()
                loaded = []
                for line, row in enumerate(reader, start=2):
                    if set(row) != set(TRANSITION_FIELDS) or any(v is None for v in row.values()):
                        raise ValueError(f"Wrong field count at CSV line {line}")
                    if row["schema_version"] != "1":
                        raise ValueError(f"Unsupported schema at CSV line {line}")
                    if not row["lot_id"] or row["lot_id"] in seen or not row["item_code"].strip():
                        raise ValueError(f"Missing/duplicate lot or item at CSV line {line}")
                    seen.add(row["lot_id"])
                    if row["direction"] not in (TRANSITION_RELEASE, TRANSITION_NEED):
                        raise ValueError(f"Invalid direction at CSV line {line}")
                    for key in ("first_seen_at", "last_seen_at"):
                        row[key] = _transition_timestamp(row[key])
                    first = row["first_seen_at"].astimezone(timezone.utc)
                    last = row["last_seen_at"].astimezone(timezone.utc)
                    if first > last or last > self.now.astimezone(timezone.utc):
                        raise ValueError(f"Invalid timestamp order at CSV line {line}")
                    for key in ("original_quantity", "remaining_quantity"):
                        row[key] = _transition_quantity(row[key])
                    if (not row["remaining_quantity"] or
                            row["remaining_quantity"] > row["original_quantity"] + TRANSITION_QTY_TOLERANCE):
                        raise ValueError(f"Invalid lot balance at CSV line {line}")
                    context = json.loads(row["context"])
                    if not isinstance(context, dict) or any(context.get(k) != v for k, v in self.scope.items()):
                        raise ValueError(f"Ledger company/site/warehouse mismatch at CSV line {line}")
                    loaded.append(row)
                self.lots = loaded
            self.readable = True
            self.stats["status"] = "loaded"
        except Exception as exc:
            # Never overwrite an unreadable ledger, even with header-only output.
            self.error("csv_read_validation", _concise_inventory_exception(exc))
            self.stats["status"] = "untrusted; eligible legs held; original file preserved"
        return True

    def save(self):
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="",
                                             dir=str(self.path.parent), prefix=self.path.name + ".",
                                             suffix=".tmp", delete=False) as handle:
                temporary = handle.name
                writer = csv.DictWriter(handle, fieldnames=TRANSITION_FIELDS, lineterminator="\n")
                writer.writeheader()
                for lot in sorted(self.lots, key=lambda r: (r["item_code"], r["direction"],
                        r["first_seen_at"].astimezone(timezone.utc), r["lot_id"])):
                    if lot["remaining_quantity"] <= TRANSITION_QTY_TOLERANCE:
                        continue
                    row = dict(lot)
                    for key in ("first_seen_at", "last_seen_at"):
                        row[key] = row[key].isoformat()
                    writer.writerow(row)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self.path)
            temporary = None
            directory_fd = os.open(str(self.path.parent), os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        finally:
            if temporary is not None:
                os.unlink(temporary)

    def item_lots(self, item_code, direction):
        return sorted((r for r in self.lots if r["item_code"] == item_code and
                       r["direction"] == direction),
                      key=lambda r: (r["first_seen_at"].astimezone(timezone.utc), r["lot_id"]))

    def pending(self, item_code, direction):
        return sum(r["remaining_quantity"] for r in self.item_lots(item_code, direction))

    def context(self, state):
        return json.dumps(dict(self.scope, protected_main=state["main_target"],
                               protected_inbound=state["inbound_target"]), sort_keys=True)

    def align(self, state, direction, gap, add=True):
        """Clamp to current gaps; newest-first cancellation preserves old age."""
        gap = _transition_quantity(gap)
        lots = self.item_lots(state["item_code"], direction)
        excess = max(sum(r["remaining_quantity"] for r in lots) - gap, 0)
        for lot in reversed(lots):
            if excess <= TRANSITION_QTY_TOLERANCE:
                break
            reduction = min(lot["remaining_quantity"], excess)
            lot["remaining_quantity"] -= reduction
            excess -= reduction
            if lot["remaining_quantity"] <= TRANSITION_QTY_TOLERANCE:
                self.lots.remove(lot)
                self.count("lots_removed_disappeared")
            else:
                self.count("lots_updated")
        for lot in self.item_lots(state["item_code"], direction):
            lot["last_seen_at"] = self.now
            lot["asin"] = state["asin"]
            lot["context"] = self.context(state)
        increased = gap - self.pending(state["item_code"], direction)
        if add and increased > TRANSITION_QTY_TOLERANCE:
            self.lots.append({"schema_version": "1", "lot_id": uuid.uuid4().hex,
                              "item_code": state["item_code"], "asin": state["asin"],
                              "direction": direction, "first_seen_at": self.now,
                              "last_seen_at": self.now, "original_quantity": increased,
                              "remaining_quantity": increased, "context": self.context(state)})
            self.count("lots_created")

    def consume(self, item_code, direction, quantity, matched=True):
        for lot in self.item_lots(item_code, direction):
            if quantity <= TRANSITION_QTY_TOLERANCE:
                break
            taken = min(quantity, lot["remaining_quantity"])
            lot["remaining_quantity"] -= taken
            quantity -= taken
            if lot["remaining_quantity"] <= TRANSITION_QTY_TOLERANCE:
                self.lots.remove(lot)
                self.count("lots_fully_matched" if matched else "lots_expired")
            else:
                self.count("lots_partially_matched" if matched else "lots_updated")

    def fresh(self, state):
        inbound = _read_bin_actual_qty(state["item_code"], self.inbound_wh)
        main = _read_bin_actual_qty(state["item_code"], self.main_wh)
        if not math.isfinite(inbound) or not math.isfinite(main):
            raise ValueError("Nonfinite ERP warehouse quantity")
        if inbound < -TRANSITION_QTY_TOLERANCE or main < -TRANSITION_QTY_TOLERANCE:
            raise ValueError("Negative ERP warehouse balance requires review")
        return inbound, main, max(inbound - state["inbound_target"], 0), max(state["main_target"] - main, 0)

    def align_fresh(self, state, add=True):
        values = self.fresh(state)
        if self.readable:
            self.align(state, TRANSITION_RELEASE, values[2], add)
            self.align(state, TRANSITION_NEED, values[3], add)
        return values

    def fail_item(self, state, kind, exc):
        self.blocked_items.add(state["item_code"])
        self.error(kind, _concise_inventory_exception(exc), state["item_code"])

    def outcome_marker(self):
        scope_hash = hashlib.sha256(json.dumps(self.scope, sort_keys=True).encode()).hexdigest()[:24]
        return "Amazon FBA transition outcome v1 " + scope_hash + " "

    def lot_caps(self, allocations, directions):
        # Cumulative remaining balances make replay idempotent even if an old
        # CSV survived more than one committed action or a failed replacement.
        caps = {}
        for item_code, quantity in allocations.items():
            for direction in directions:
                remaining = quantity
                for lot in self.item_lots(item_code, direction):
                    taken = min(remaining, lot["remaining_quantity"])
                    if taken <= TRANSITION_QTY_TOLERANCE:
                        break
                    caps[lot["lot_id"]] = max(lot["remaining_quantity"] - taken, 0)
                    remaining -= taken
        return caps

    def verify_posted(self, doctype, name, expected):
        """Verify voucher evidence, not today's Bin or assumed SLE semantics.

        ERPNext v15 ordinary reconciliations reset qty_after_transaction and
        can legitimately store actual_qty=0. Stock Entries remain delta based.
        Legacy v1 outcome comments are checked against persisted child rows.
        """
        if doctype not in ("Stock Entry", "Stock Reconciliation"):
            raise RuntimeError("Unsupported outcome document type")
        document = frappe.get_doc(doctype, name)
        document.reload()
        if document.docstatus != 1 or document.company != self.settings.company:
            raise RuntimeError("Outcome document is not submitted in this company")
        if not expected or any(not math.isfinite(float(v)) for v in expected.values()):
            raise RuntimeError("Missing or nonfinite expected movement")
        ledger = frappe.get_all("Stock Ledger Entry", filters={
                "voucher_type": doctype, "voucher_no": name, "is_cancelled": 0},
                fields=["item_code", "warehouse", "actual_qty", "qty_after_transaction",
                        "voucher_detail_no", "company", "posting_date", "posting_time",
                        "serial_no", "batch_no", "serial_and_batch_bundle"])
        if not ledger:
            raise RuntimeError("Outcome document has no uncancelled Stock Ledger evidence")
        posted = defaultdict(float)
        for sle in ledger:
            if sle.company != document.company:
                raise RuntimeError("Stock Ledger company does not match outcome document")
            if sle.actual_qty is None:
                raise RuntimeError("Missing posted ledger quantity")
            delta = float(sle.actual_qty)
            if not math.isfinite(delta):
                raise RuntimeError("Nonfinite posted ledger quantity")
            posted[(sle.item_code, sle.warehouse)] += delta
        if set(posted) != set(expected):
            raise RuntimeError("Unexpected Stock Ledger item/warehouse coverage")
        if doctype == "Stock Entry":
            for key in expected:
                if abs(posted[key] - expected[key]) > TRANSITION_QTY_TOLERANCE:
                    raise RuntimeError(f"Unexpected Stock Ledger movement: {key}")
            return

        reposts = frappe.get_all("Repost Item Valuation", filters={
            "voucher_type": doctype, "voucher_no": name, "docstatus": ["!=", 2]},
            fields=["name", "status"])
        if any(row.status != "Completed" for row in reposts):
            raise RuntimeError("Reconciliation repost is not completed; outcome held for retry")

        # Never accept a reconciliation merely because its zero actual_qty
        # happens to match a zero expected delta. Verify every linked reset.
        rows = {}
        for row in document.items:
            key = (row.item_code, row.warehouse)
            if not row.name or key in rows or key not in expected:
                raise RuntimeError("Ambiguous reconciliation child item/warehouse")
            if any(row.get(field) for field in ("serial_no", "current_serial_no", "batch_no",
                    "serial_and_batch_bundle", "current_serial_and_batch_bundle")):
                raise RuntimeError("Serial/batch reconciliation outcome requires manual verification")
            if row.qty is None or row.current_qty is None:
                raise RuntimeError("Missing reconciliation target or original quantity")
            target, baseline = float(row.qty), float(row.current_qty)
            if not math.isfinite(target) or not math.isfinite(baseline):
                raise RuntimeError("Nonfinite reconciliation quantity")
            if abs(target - baseline - expected[key]) > TRANSITION_QTY_TOLERANCE:
                raise RuntimeError(f"Unexpected reconciliation child movement: {key}")
            rows[key] = row
        if set(rows) != set(expected) or len(ledger) != len(rows):
            raise RuntimeError("Incomplete or ambiguous reconciliation ledger evidence")
        seen = set()
        for sle in ledger:
            key = (sle.item_code, sle.warehouse)
            row = rows[key]
            if key in seen or sle.voucher_detail_no != row.name:
                raise RuntimeError("Reconciliation ledger child linkage does not match")
            seen.add(key)
            if any(sle.get(field) for field in ("serial_no", "batch_no", "serial_and_batch_bundle")):
                raise RuntimeError("Serial/batch ledger cannot prove an ordinary balance reset")
            if any(value is None or value == "" for value in (
                    sle.posting_date, sle.posting_time, document.posting_date, document.posting_time)):
                raise RuntimeError("Missing reconciliation posting timestamp")
            if (str(sle.posting_date) != str(document.posting_date) or
                    frappe.utils.get_timedelta(sle.posting_time) !=
                    frappe.utils.get_timedelta(document.posting_time)):
                raise RuntimeError("Reconciliation ledger posting timestamp does not match")
            if sle.qty_after_transaction is None:
                raise RuntimeError("Missing reconciliation ledger balance")
            balance = float(sle.qty_after_transaction)
            if not math.isfinite(balance) or abs(balance - float(row.qty)) > TRANSITION_QTY_TOLERANCE:
                raise RuntimeError(f"Unexpected reconciliation ledger balance: {key}")
            # v15 stores zero for ordinary resets. Also allow a persisted delta
            # only when it independently agrees with the validated child delta.
            if (abs(float(sle.actual_qty)) > TRANSITION_QTY_TOLERANCE and
                    abs(float(sle.actual_qty) - expected[key]) > TRANSITION_QTY_TOLERANCE):
                raise RuntimeError(f"Unexpected reconciliation ledger quantity: {key}")

    def _record_recovery_diagnostics(self, context, failure=None):
        """Best-effort read-only evidence; never controls recovery or stock writes.

        Failed-voucher observations are a fresh read AFTER the failure, not a
        replacement for verification evidence and never used to release debt.
        Every sample is capped at ten; counts and quantity totals cover all rows.
        """
        try:
            def value(row, key):
                try:
                    result = row.get(key) if isinstance(row, dict) else getattr(row, key, None)
                    return "unavailable" if result is None else result
                except Exception:
                    return "unavailable"

            def sample(rows, fields):
                return [{key: value(row, key) for key in fields} for row in rows[:10]]

            counters = {
                "comments_discovered": context.get("comments_discovered", 0),
                "comments_checked": context.get("comments_checked", 0),
                "relevant_outcomes_checked": context.get("outcomes_checked", 0),
                "outcomes_verified": context.get("outcomes_verified", 0),
                "recovery_failures": 1 if failure else 0,
                "comments_unchecked": max(context.get("comments_discovered", 0) - context.get("comments_checked", 0), 0),
                "verified_outcomes_held_not_applied": context.get("outcomes_verified", 0) if failure else 0,
                "lots_recovered": context.get("lots_recovered", 0),
                "recovered_quantity": context.get("recovered_quantity", 0),
                "held_lots": len(self.lots) if failure else 0,
                "held_quantity": sum(r["remaining_quantity"] for r in self.lots) if failure else 0,
            }
            self.stats["outcome_recovery_counts"] = counters
            if failure is None:
                return
            try:
                marker_prefix = self.outcome_marker()
            except Exception:
                marker_prefix = "unavailable"
            record = {"stage": context.get("stage", "unavailable"), "failure": str(failure),
                "debt_disposition": "all current transition lots retained; all their item codes blocked",
                "csv_action": "no recovery caps applied; existing obligations retained",
                "blocked_item_count": len({r["item_code"] for r in self.lots}),
                "blocked_item_examples": sorted({r["item_code"] for r in self.lots})[:10],
                "marker_prefix": marker_prefix,
                "observation_timing": "read-only fresh evidence after failure; not used for acceptance",
                "debt_kind": "transition-window pending lot obligations",
                "quantity_semantics": "child current_qty=before, qty=target; SLE qty_after_transaction=posted balance; "
                    "ordinary v15 reconciliation actual_qty may be zero rather than the delta"}
            comment = context.get("comment")
            record["comment"] = sample([comment], ("name", "creation", "reference_doctype", "reference_name"))[0]
            expected = context.get("expected", {})
            record["expected_movement_count"] = len(expected)
            record["expected_movement_examples"] = [
                {"item_code": k[0], "warehouse": k[1], "expected_delta": v}
                for k, v in list(expected.items())[:10]]
            payload = context.get("payload")
            raw_expected = payload.get("expected") if isinstance(payload, dict) else None
            if isinstance(raw_expected, list):
                record["marker_expected_row_count"] = len(raw_expected)
                record["marker_expected_examples"] = [str(row) for row in raw_expected[:10]]
            else:
                record["marker_expected_evidence"] = "unavailable or invalid"
            caps = context.get("caps")
            record["marker_lot_cap_count"] = len(caps) if isinstance(caps, dict) else "unavailable"
            relevant = context.get("relevant", set())
            affected = [r for r in self.lots if r["lot_id"] in relevant] if relevant else list(self.lots)
            record["lot_selection"] = "marker-related lots" if relevant else "all retained lots; marker association unavailable"
            record["affected_lot_count"] = len(affected)
            record["affected_remaining_quantity"] = sum(r["remaining_quantity"] for r in affected)
            record["lot_examples"] = sample(affected, ("lot_id", "item_code", "asin", "direction",
                "original_quantity", "remaining_quantity", "first_seen_at", "last_seen_at"))
            for row in record["lot_examples"]:
                row["marker_remaining_cap"] = caps.get(row["lot_id"], "unavailable") if isinstance(caps, dict) else "unavailable"
            try:
                overdue = [r for r in self.lots if _transition_age_seconds(r, self.now) >= TRANSITION_WINDOW_DAYS * 86400]
                record["overdue_held_lots"] = len(overdue)
                record["overdue_held_quantity"] = sum(r["remaining_quantity"] for r in overdue)
            except Exception:
                record["overdue_held_lots"] = record["overdue_held_quantity"] = "unavailable"
            doctype, name = value(comment, "reference_doctype"), value(comment, "reference_name")
            if doctype != "unavailable" and name != "unavailable":
                try:
                    document = frappe.get_doc(doctype, name)
                    document.reload()
                    record["voucher"] = sample([document], ("doctype", "name", "docstatus", "company",
                        "posting_date", "posting_time"))[0]
                    children = list(document.items)
                    record["document_child_count"] = len(children)
                    record["document_child_examples"] = sample(children, ("name", "item_code", "warehouse",
                        "s_warehouse", "t_warehouse", "current_qty", "qty", "transfer_qty",
                        "serial_no", "batch_no", "serial_and_batch_bundle"))
                except Exception as exc:
                    record["document_evidence"] = "unavailable: " + str(exc)
                for label, target, filters, fields in (
                    ("stock_ledger", "Stock Ledger Entry", {"voucher_type": doctype, "voucher_no": name},
                     ["name", "voucher_detail_no", "item_code", "warehouse", "company", "is_cancelled",
                      "actual_qty", "qty_after_transaction", "posting_date", "posting_time"]),
                    ("reposts", "Repost Item Valuation", {"voucher_type": doctype, "voucher_no": name},
                     ["name", "status", "docstatus", "based_on", "voucher_type", "voucher_no",
                      "item_code", "warehouse", "posting_date", "posting_time"]),
                ):
                    try:
                        rows = frappe.get_all(target, filters=filters, fields=fields)
                        record[label + "_count"] = len(rows)
                        record[label + "_examples"] = sample(rows, fields)
                    except Exception as exc:
                        record[label + "_evidence"] = "unavailable: " + str(exc)
            examples = self.stats.setdefault("outcome_recovery_failure_examples", [])
            if len(examples) < 10:
                # Round-trip makes report serialization independent of Frappe
                # datetime/Decimal types, and prevents retaining live documents.
                def bounded(value):
                    if isinstance(value, dict):
                        return {key: bounded(item) for key, item in value.items()}
                    if isinstance(value, (list, tuple)):
                        return [bounded(item) for item in value]
                    if value is None or isinstance(value, (bool, int, float)):
                        return value
                    text = str(value)
                    return text if len(text) <= 500 else text[:500] + f" [truncated: {len(text) - 500} characters omitted]"
                examples.append(json.loads(json.dumps(bounded(record), default=str)))
        except Exception:
            # Diagnostics must not replace the original failure, mutate lots,
            # clear the CSV, or make an unverified voucher acceptable.
            return

    def recover_outcomes(self):
        if not self.lots:
            return
        stage = "discover outcome comments"
        comments_discovered = comments_checked = outcomes_checked = outcomes_verified = 0
        lots_recovered = 0
        recovered_quantity = 0
        try:
            oldest = min((r["first_seen_at"] for r in self.lots), key=lambda value: value.astimezone(timezone.utc))
            comments = frappe.get_all("Comment", filters={"comment_type": "Info",
                "reference_doctype": ["in", ["Stock Entry", "Stock Reconciliation"]],
                "content": ["like", self.outcome_marker() + "%"],
                "creation": [">=", _inbound_debt_system_naive(oldest)]},
                fields=["name", "creation", "reference_doctype", "reference_name", "content"],
                order_by="creation asc, name asc")
            comments_discovered = len(comments)
            by_id = {r["lot_id"]: r for r in self.lots}
            staged_caps = {}
            for comment in comments:
                comments_checked += 1
                expected, relevant, caps, payload = {}, set(), None, None
                stage = "decode outcome marker and lot-cap mapping"
                payload = json.loads(base64.b64decode(comment.content[len(self.outcome_marker()):], validate=True).decode("utf-8"))
                caps = payload["lot_remaining_caps"]
                if not isinstance(caps, dict):
                    raise ValueError("Invalid recovered lot-cap mapping")
                relevant = set(caps) & set(by_id)
                if not relevant:
                    continue
                outcomes_checked += 1
                stage = "load outcome voucher and status"
                doc = frappe.get_doc(comment.reference_doctype, comment.reference_name)
                doc.reload()
                if doc.docstatus == 0:
                    # Never submit unrelated or interrupted drafts. Normal
                    # savepoint rollback removes our uncommitted attempts.
                    continue
                if doc.docstatus == 2:
                    continue  # Cancellation is represented by fresh gaps.
                stage = "validate marker expected movements"
                expected = {}
                for row in payload["expected"]:
                    if len(row) != 3 or row[1] not in (self.inbound_wh, self.main_wh):
                        raise ValueError("Invalid recovered warehouse movement")
                    key = (row[0], row[1])
                    delta = float(row[2])
                    if key in expected or not math.isfinite(delta):
                        raise ValueError("Invalid recovered quantity movement")
                    expected[key] = delta
                stage = "verify posted voucher (specific check in failure message)"
                self.verify_posted(comment.reference_doctype, comment.reference_name, expected)
                outcomes_verified += 1
                stage = "validate marker lot caps against retained obligations"
                for lot_id in relevant:
                    lot = by_id[lot_id]
                    if not any(key[0] == lot["item_code"] for key in expected):
                        raise ValueError("Recovered lot has no verified item movement")
                    cap = _transition_quantity(caps[lot_id])
                    if cap > lot["original_quantity"] + TRANSITION_QTY_TOLERANCE:
                        raise ValueError("Invalid recovered lot cap")
                    staged_caps[lot_id] = min(staged_caps.get(lot_id, lot["remaining_quantity"]), cap)
            # Apply only after every relevant outcome and cap has been validated.
            # A malformed later comment must leave the entire CSV obligation intact.
            stage = "apply fully verified recovery caps"
            for lot_id, cap in staged_caps.items():
                if cap < by_id[lot_id]["remaining_quantity"] - TRANSITION_QTY_TOLERANCE:
                    lots_recovered += 1
                    recovered_quantity += by_id[lot_id]["remaining_quantity"] - cap
                    by_id[lot_id]["remaining_quantity"] = cap
                    self.count("lots_recovered_after_interruption")
            self.lots = [r for r in self.lots if r["remaining_quantity"] > TRANSITION_QTY_TOLERANCE]
            try:
                self._record_recovery_diagnostics(locals())
            except Exception:
                pass
        except Exception as exc:
            # Age cannot be inferred from total Bin changes alone: an old FIFO
            # lot may already have been transferred/expired before a CSV crash.
            self.blocked_items.update(r["item_code"] for r in self.lots)
            self.error("outcome_recovery", _concise_inventory_exception(exc))
            try:
                self._record_recovery_diagnostics(locals(), failure=exc)
            except Exception:
                pass

    def post_document(self, values, before, expected, purpose, lot_caps=None):
        """Savepoint before insertion; never cancel a possibly committed movement."""
        document = None
        commit_attempted = False
        savepoint = "fba_transition_" + uuid.uuid4().hex
        doctype = values["doctype"]
        try:
            frappe.db.savepoint(savepoint)
            document = frappe.get_doc(values)
            document.insert(ignore_permissions=True)
            if doctype == "Stock Reconciliation":
                _attach_reconciliation_comments(document, purpose, before,
                    {"transition_window_days": TRANSITION_WINDOW_DAYS,
                     "lot_remaining_caps": lot_caps, "expected_movements":
                         [[k[0], k[1], v] for k, v in sorted(expected.items())],
                     "item_context": _reconciliation_item_context(values["items"], self.items)})
            if lot_caps:
                # Stored in the same ERP transaction as the stock document;
                # no historical rows or second journal are added to the CSV.
                payload = {"lot_remaining_caps": lot_caps,
                           "expected": [[k[0], k[1], v] for k, v in sorted(expected.items())]}
                frappe.get_doc({"doctype": "Comment", "comment_type": "Info",
                    "reference_doctype": doctype, "reference_name": document.name,
                    "content": self.outcome_marker() + base64.b64encode(json.dumps(payload, sort_keys=True).encode("utf-8")).decode("ascii")}).insert(ignore_permissions=True)
            # Revalidate after insertion too; document hooks can change inventory.
            for key, baseline in before.items():
                actual = _read_bin_actual_qty(*key)
                if not math.isfinite(actual) or abs(actual - baseline) > TRANSITION_QTY_TOLERANCE:
                    raise RuntimeError(f"Warehouse changed before submit: {key}")
            document.submit()
            commit_attempted = True
            frappe.db.commit()
            document.reload()
            if document.docstatus != 1:
                raise RuntimeError("Submitted document could not be verified")
            self.verify_posted(doctype, document.name, expected)
            for key, baseline in before.items():
                actual = _read_bin_actual_qty(*key)
                if not math.isfinite(actual) or abs(actual - baseline - expected.get(key, 0)) > TRANSITION_QTY_TOLERANCE:
                    raise RuntimeError(f"Fresh warehouse movement not verified: {key}")
            status = "submitted, committed, and ledger/Bin movement verified"
        except Exception as exc:
            status = "failed; obligation retained"
            if commit_attempted:
                status = "commit attempted; final movement unverified; obligation retained"
            else:
                try:
                    frappe.db.rollback(save_point=savepoint)
                    status += "; uncommitted document rolled back"
                except Exception as rollback_exc:
                    # A lost submit response may already have committed and
                    # invalidated the savepoint. A full rollback clears only
                    # uncommitted work; it never cancels that committed stock.
                    self.error("rollback", _concise_inventory_exception(rollback_exc))
                    try:
                        frappe.db.rollback()
                    except Exception as full_rollback_exc:
                        self.unsafe_transaction = True
                        self.error("rollback", _concise_inventory_exception(full_rollback_exc))
            self.error("document", f"{purpose}: {_concise_inventory_exception(exc)}")
            return None
        finally:
            _upsert_inventory_document(self.diagnostics, doctype, getattr(document, "name", None),
                purpose, "newly created by the transition-window phase", status,
                source_warehouses=([self.inbound_wh] if doctype == "Stock Entry"
                                   else sorted({k[1] for k in before})),
                target_warehouse=self.main_wh if doctype == "Stock Entry" else None,
                movement_quantity=(sum(abs(v) for v in expected.values()) /
                                   (2 if doctype == "Stock Entry" else 1)),
                affected_item_count=len({k[0] for k in before}),
                reconciliation_metrics=(_reconciliation_quantity_metrics([
                    {"item_code": key[0], "warehouse": key[1], "qty": before[key] + delta}
                    for key, delta in expected.items()], before)
                    if doctype == "Stock Reconciliation" else None))
        return document.name

    def transfer_rows(self, state, quantity, before):
        item_code = state["item_code"]
        data = _historical_debt_bin_data(item_code, self.inbound_wh)
        rate = data["valuation_rate"]
        if not math.isfinite(rate):
            raise ValueError("Nonfinite source valuation")
        # Preserve a valid source valuation. Correct only an unusable source rate.
        if rate <= 0:
            rate = float(frappe.get_value("Item", item_code, "valuation_rate") or 0.01)
            if not math.isfinite(rate) or rate <= 0:
                rate = 0.01
            corrections = _source_valuation_reconciliation_rows(item_code, self.inbound_wh,
                before[0], rate, state["has_batch"], state["has_serial"])
            if not corrections or abs(sum(float(r["qty"]) for r in corrections) - before[0]) > TRANSITION_QTY_TOLERANCE:
                raise RuntimeError("Source valuation rows do not represent the current quantity")
            doc_id = self.post_document({"doctype": "Stock Reconciliation", "company": self.settings.company,
                "posting_date": frappe.utils.today(), "purpose": "Stock Reconciliation",
                "expense_account": self.settings.custom_amazon_inventory_adjustment_account,
                "items": corrections}, {(item_code, self.inbound_wh): before[0]},
                {(item_code, self.inbound_wh): 0},
                "Correct Inbound source valuation before transition transfer; no quantity change")
            if not doc_id:
                raise RuntimeError("Source valuation correction not verified")
            before = self.fresh(state)
        rows, represented = _valid_source_transfer_rows(item_code, self.inbound_wh, self.main_wh,
            quantity, rate, state["has_batch"], state["has_serial"])
        if represented <= TRANSITION_QTY_TOLERANCE or represented > quantity + TRANSITION_QTY_TOLERANCE:
            raise RuntimeError("Cannot safely represent transition quantity in batch/serial rows")
        represented = _transition_quantity(represented)
        if abs(sum(_transition_quantity(r["qty"]) for r in rows) - represented) > TRANSITION_QTY_TOLERANCE:
            raise ValueError("Transfer rows do not equal their represented quantity")
        if not state["uom"]:
            raise ValueError("Missing stock UOM")
        for row in rows:
            row.update({"uom": state["uom"], "stock_uom": state["uom"], "conversion_factor": 1})
        return rows, represented

    def match(self):
        rows, allocations, before, expected = [], {}, {}, {}
        for item_code, state in sorted(self.items.items()):
            if item_code in self.blocked_items:
                continue
            try:
                fresh = self.align_fresh(state, add=False)
                overlap = min(fresh[2], fresh[3], max(fresh[0], 0))
                if overlap <= TRANSITION_QTY_TOLERANCE:
                    continue
                historical = min(overlap, max(self.pending(item_code, TRANSITION_RELEASE),
                                               self.pending(item_code, TRANSITION_NEED)))
                self.count("historical_overlap", historical)
                self.count("same_day_overlap", overlap - historical)
                if DEBUG:
                    continue
                item_rows, quantity = self.transfer_rows(state, overlap, fresh)
                latest = self.fresh(state)
                if any(abs(latest[i] - fresh[i]) > TRANSITION_QTY_TOLERANCE for i in (0, 1)):
                    raise RuntimeError("Warehouse quantity changed during transfer preparation")
                allocations[item_code] = (quantity, min(historical, quantity), overlap)
                rows.extend(item_rows)
                before[(item_code, self.inbound_wh)] = fresh[0]
                before[(item_code, self.main_wh)] = fresh[1]
                expected[(item_code, self.inbound_wh)] = -quantity
                expected[(item_code, self.main_wh)] = quantity
            except Exception as exc:
                self.fail_item(state, "transfer_preparation", exc)
        if not rows:
            return
        document_id = self.post_document({"doctype": "Stock Entry", "company": self.settings.company,
            "stock_entry_type": "Material Transfer", "from_warehouse": self.inbound_wh,
            "to_warehouse": self.main_wh, "posting_date": frappe.utils.today(),
            "remarks": "Amazon Inbound-to-Main-FBA transition transfer (fourteen-day matching window)",
            "items": rows}, before, expected, "Amazon Inbound-to-Main-FBA transition transfer",
            self.lot_caps({code: data[0] for code, data in allocations.items()},
                          (TRANSITION_RELEASE, TRANSITION_NEED)))
        for item_code, (quantity, historical, overlap) in allocations.items():
            if not document_id:
                self.blocked_items.add(item_code)
                continue
            self.consume(item_code, TRANSITION_RELEASE, quantity)
            self.consume(item_code, TRANSITION_NEED, quantity)
            self.count("transferred_quantity", quantity)
            self.count("historical_matched_quantity", historical)
            self.count("same_day_matched_quantity", quantity - historical)
            if quantity < overlap - TRANSITION_QTY_TOLERANCE:
                self.fail_item(self.items[item_code], "transfer_partial",
                               RuntimeError("Batch/serial rows covered only part of the overlap"))
        if document_id:
            self.stats["transfers"].append({"document_id": document_id,
                                           "quantity": sum(x[0] for x in allocations.values())})

    def expire(self, direction):
        rows, allocations, before, expected, examples = [], {}, {}, {}, []
        warehouse = self.inbound_wh if direction == TRANSITION_RELEASE else self.main_wh
        for item_code, state in sorted(self.items.items()):
            if item_code in self.blocked_items:
                continue
            try:
                fresh = self.align_fresh(state)
                expired = [r for r in self.item_lots(item_code, direction)
                           if _transition_age_seconds(r, self.now) >= TRANSITION_WINDOW_DAYS * 86400]
                quantity = sum(r["remaining_quantity"] for r in expired)
                if quantity <= TRANSITION_QTY_TOLERANCE or DEBUG:
                    continue
                current = fresh[0] if direction == TRANSITION_RELEASE else fresh[1]
                target = current - quantity if direction == TRANSITION_RELEASE else current + quantity
                if target < -TRANSITION_QTY_TOLERANCE:
                    raise ValueError("Expiration would create negative inventory")
                rate = float(frappe.get_value("Item", item_code, "valuation_rate") or 0.01)
                if not math.isfinite(rate) or rate <= 0:
                    rate = 0.01
                rows.append({"item_code": item_code, "warehouse": warehouse,
                             "qty": max(target, 0), "valuation_rate": rate})
                allocations[item_code] = quantity
                before[(item_code, warehouse)] = current
                expected[(item_code, warehouse)] = target - current
                examples.extend({"item_code": item_code, "asin": state["asin"],
                    "first_seen_at": r["first_seen_at"].isoformat(),
                    "age_days": _transition_age_seconds(r, self.now) / 86400,
                    "direction": direction, "quantity": r["remaining_quantity"]} for r in expired)
            except Exception as exc:
                self.fail_item(state, "expiration_preparation", exc)
        if not rows:
            return
        _record_inventory_trigger(self.diagnostics, "TW_expiration",
                                  "Fourteen-day transition-window expiration reconciliation",
                                  direction, report_only=True)
        purpose = "Reconcile expired fourteen-day Amazon transition remainder: " + direction
        document_id = self.post_document({"doctype": "Stock Reconciliation", "company": self.settings.company,
            "posting_date": frappe.utils.today(), "purpose": "Stock Reconciliation",
            "expense_account": self.settings.custom_amazon_inventory_adjustment_account,
            "items": rows}, before, expected, purpose,
            self.lot_caps(allocations, (direction,)))
        for item_code, quantity in allocations.items():
            if document_id:
                self.consume(item_code, direction, quantity, matched=False)
                self.count("expired_reconciled_quantity", quantity)
            else:
                self.blocked_items.add(item_code)
        for example in examples:
            example["document_id"] = document_id or "<failed or unverified>"
            self.count("expired_example_count")
            if len(self.stats["expired_examples"]) < 10:
                self.stats["expired_examples"].append(example)

    def prepare(self, main_targets, inbound_targets):
        effective_main, effective_inbound = dict(main_targets), dict(inbound_targets)
        targets = sorted(set(main_targets) | set(inbound_targets))
        mappings = frappe.get_all("Item", filters={"custom_asin": ["in", targets],
            "disabled": 0, "is_stock_item": 1},
            fields=["name", "custom_asin", "stock_uom", "has_batch_no", "has_serial_no"])
        by_asin = defaultdict(list)
        for row in mappings:
            by_asin[row.custom_asin].append(row)
        for asin, matches in sorted(by_asin.items()):
            if len(matches) != 1 or asin not in main_targets or asin not in inbound_targets:
                self.blocked_asins.add(asin)
                self.blocked_items.update(r.name for r in matches)
                self.error("mapping", "Ambiguous item mapping or missing paired protected target", asin)
                continue
            row = matches[0]
            self.items[row.name] = {"item_code": row.name, "asin": asin,
                "main_target": _transition_quantity(main_targets[asin]),
                "inbound_target": _transition_quantity(inbound_targets[asin]),
                "uom": row.stock_uom, "has_batch": row.has_batch_no, "has_serial": row.has_serial_no}
        if self.main_wh == self.inbound_wh:
            raise ValueError("Transition source and target warehouses must differ")
        # Validate old item-code obligations even when an ASIN has changed.
        for lot in self.lots:
            if lot["item_code"] not in self.items:
                self.blocked_items.add(lot["item_code"])
                self.error("mapping", "Pending item has no current paired protected target", lot["item_code"])
        if self.readable:
            self.recover_outcomes()
            self.match()
            # Only genuinely remaining quantities become new lots. Failed
            # actions retain their pre-action gaps, never a speculative removal.
            for item_code, state in self.items.items():
                try:
                    if item_code not in self.blocked_items:
                        self.align_fresh(state)
                    else:
                        fresh = self.fresh(state)
                        for direction, gap in ((TRANSITION_RELEASE, fresh[2]), (TRANSITION_NEED, fresh[3])):
                            # Retain existing obligations after an uncertain submit.
                            self.align(state, direction, max(gap, self.pending(item_code, direction)))
                except Exception as exc:
                    self.fail_item(state, "quantity_read", exc)
            if self.unsafe_transaction:
                raise RuntimeError("Transition rollback failed; further stock writes stopped")
            self.expire(TRANSITION_RELEASE)
            if self.unsafe_transaction:
                raise RuntimeError("Transition rollback failed; further stock writes stopped")
            self.expire(TRANSITION_NEED)
            if self.unsafe_transaction:
                raise RuntimeError("Transition rollback failed; further stock writes stopped")
        for item_code, state in self.items.items():
            if item_code in self.blocked_items:
                continue
            try:
                fresh = self.align_fresh(state)
                # All remaining lots are held here: expired ones were either
                # verified above or the affected item is blocked for retry.
                release = fresh[2] if not self.readable else self.pending(item_code, TRANSITION_RELEASE)
                need = fresh[3] if not self.readable else self.pending(item_code, TRANSITION_NEED)
                effective_main[state["asin"]] = max(state["main_target"] - need, 0)
                effective_inbound[state["asin"]] = max(state["inbound_target"] + release, 0)
            except Exception as exc:
                self.fail_item(state, "quantity_read", exc)
        return effective_main, effective_inbound

    def finish(self):
        try:
            if self.readable and not DEBUG:
                for item_code, state in self.items.items():
                    if item_code in self.blocked_items:
                        continue
                    try:
                        self.align_fresh(state)
                    except Exception as exc:
                        self.fail_item(state, "final_quantity_read", exc)
                try:
                    self.save()
                except Exception as exc:
                    self.error("csv_write", _concise_inventory_exception(exc))
            self.stats["pending_by_direction"] = {
                direction: {"lots": sum(r["direction"] == direction for r in self.lots),
                            "quantity": sum(r["remaining_quantity"] for r in self.lots if r["direction"] == direction)}
                for direction in (TRANSITION_RELEASE, TRANSITION_NEED)}
            self.stats["oldest_age_days"] = max((_transition_age_seconds(r, self.now) / 86400 for r in self.lots), default=0)
            overdue = [r for r in self.lots if _transition_age_seconds(r, self.now) >= TRANSITION_WINDOW_DAYS * 86400]
            self.stats["overdue_lots_retained"] = len(overdue)
            self.stats["overdue_quantity_retained"] = sum(r["remaining_quantity"] for r in overdue)
            self.stats["rows_retained_after_failure"] = sum(r["item_code"] in self.blocked_items for r in self.lots)
            if overdue and not DEBUG:
                _record_inventory_trigger(self.diagnostics, "TW_overdue",
                    "Overdue transition obligations retained for safe retry", "overdue")
        finally:
            if self.lock is not None:
                try:
                    fcntl.flock(self.lock.fileno(), fcntl.LOCK_UN)
                    self.lock.close()
                except Exception as exc:
                    self.error("lock_release", _concise_inventory_exception(exc))
                self.lock = None


def _transition_report_lines(diagnostics):
    stats = (diagnostics or {}).get("transition_window")
    if not stats:
        return []
    lines = ["", "FOURTEEN-DAY INBOUND-TO-MAIN-FBA TRANSITION WINDOW",
             "Expected transfers and unexpired waits do not trigger this report."]
    for key, value in stats.items():
        if key not in ("errors", "expired_examples", "outcome_recovery_failure_examples"):
            lines.append(f"{key}: {value}")
    lines.extend("Transition error: " + value for value in stats["errors"])
    lines.extend("Expired transition: " + json.dumps(value, sort_keys=True)
                 for value in stats["expired_examples"])
    if stats.get("error_count", 0) > len(stats["errors"]):
        lines.append("TRUNCATED: first 10 transition errors shown; counters are complete.")
    if stats.get("expired_example_count", 0) > len(stats["expired_examples"]):
        lines.append("TRUNCATED: first 10 expired-lot examples shown; quantities are complete.")
    for example in stats.get("outcome_recovery_failure_examples", []):
        try:
            lines.append("Outcome recovery failure evidence (max 10 rows per example; totals complete): "
                         + json.dumps(example, sort_keys=True, default=str))
        except Exception:
            lines.append("Outcome recovery failure evidence: unavailable; original error above remains authoritative.")
    return lines


def process_inbound_inventory(asin_inbound, settings, diagnostics=None, audit_context=None):
    prep_wh = settings.custom_amazon_fba_staging_area
    inbound_wh = settings.custom_amazon_inbound_warehouse
    company = settings.company
    adjustment_account = settings.custom_amazon_inventory_adjustment_account
    diagnostics = diagnostics or _new_inbound_flow_diagnostics(
        asin_inbound, settings
    )
    if diagnostics.get("unverified_draft_scope_unknown"):
        raise RuntimeError("Unverified draft impact is unknown; further stock writes stopped")
    existing_draft_purpose = (
        "Complete an existing Main/Finished Goods transfer draft needed by the "
        "inbound workflow"
    )
    aggregated_entry_purpose = (
        "Move available Prep and/or Finished Goods stock into Amazon FBA "
        "Inbound to satisfy protected inbound targets"
    )
    valuation_reconciliation_purpose = (
        "Align source-warehouse Bin valuation with the Item valuation before "
        "transfer; no quantity change"
    )
    inbound_reconciliation_purpose = INBOUND_DEBT_ORIGIN_DECISION

    if DEBUG: print(f"[DEBUG] Starting inbound inventory processing for warehouse: {inbound_wh}")

    def mark_item_skipped(state, reason, document_name=None):
        if state.get("skipped"):
            return
        state["skipped"] = True
        state["failure_reason"] = reason
        state["planned_rows"] = []
        diagnostics["skipped_item_count"] += 1
        _record_inventory_trigger(
            diagnostics,
            "25",
            "A required ERP warehouse quantity could not be read or verified",
            state.get("item_code"),
        )
        _record_inventory_trigger(
            diagnostics,
            "26",
            "An item was deliberately skipped to prevent double counting because quantities could not be verified",
            state.get("item_code"),
        )
        _record_inbound_flow_event(
            diagnostics,
            "Item deliberately skipped to prevent double counting",
            state,
            reason,
            document_name,
        )

    def read_three_quantities(state):
        return (
            _read_bin_actual_qty(state["item_code"], inbound_wh),
            _read_bin_actual_qty(state["item_code"], prep_wh),
            _read_bin_actual_qty(
                state["item_code"], FINISHED_GOODS_WAREHOUSE
            ),
        )

    item_states = {}
    initially_needed_beyond_prep = set()

    # Establish initial shortages only to decide whether existing drafts are relevant.
    for asin, target_qty in asin_inbound.items():
        target_qty = float(target_qty or 0)
        if DEBUG: print(f"[DEBUG] Processing inbound ASIN: {asin} with target_qty: {target_qty}")
        item_code = frappe.db.get_value("Item", {"custom_asin": asin, "disabled": 0}, "name")
        if not item_code:
            if DEBUG: print(f"[DEBUG] No matching item_code found for ASIN: {asin}")
            continue

        if _transition_item_blocked(diagnostics, item_code, asin):
            continue

        # ADDED: Skip if not a stock item
        if not frappe.get_value("Item", item_code, "is_stock_item"):
            if DEBUG: print(f"[DEBUG] Skipping non-stock item: {item_code}")
            continue
        diagnostics["valid_target_count"] += 1
        state = {
            "asin": asin,
            "item_code": item_code,
            "target_inbound_qty": target_qty,
            "amazon_decision_evidence": (audit_context or {}).get(asin, "not supplied"),
            "eligible_draft_names": [],
            "draft_outcome": None,
            "draft_expected_qty": 0,
            "requested_prep_qty": 0,
            "valid_prep_row_qty": 0,
            "submitted_prep_qty": 0,
            "requested_finished_qty": 0,
            "valid_finished_row_qty": 0,
            "submitted_finished_qty": 0,
            "aggregated_entry_name": None,
            "aggregated_outcome": None,
            "final_inbound_qty": None,
            "reconciliation_qty": 0,
            "skipped": False,
            "planned_rows": [],
            "has_batch": frappe.get_value("Item", item_code, "has_batch_no"),
            "has_serial": frappe.get_value("Item", item_code, "has_serial_no"),
        }
        diagnostics["items"][item_code] = state
        item_states[item_code] = state
        try:
            current_inbound, current_prep, current_finished = read_three_quantities(
                state
            )
        except Exception as exc:
            reason = "Initial warehouse quantity read failed: " + _concise_inventory_exception(exc)
            mark_item_skipped(state, reason)
            continue
        state.update({
            "initial_inbound_qty": current_inbound,
            "initial_prep_qty": current_prep,
            "initial_finished_goods_qty": current_finished,
        })
        diff = max(target_qty - current_inbound, 0)
        state["initial_positive_shortage"] = diff
        if diff <= 0:
            continue
        diagnostics["positive_shortage_count"] += 1
        if diff > max(current_prep, 0):
            diagnostics["active"] = True
            diagnostics["shortages_exceeding_prep_count"] += 1
            diagnostics["initial_short_after_prep_qty"] += (
                diff - max(current_prep, 0)
            )
            initially_needed_beyond_prep.add(item_code)
            _record_inbound_flow_event(
                diagnostics,
                "Positive Inbound shortage initially exceeded available Prep",
                state,
                "Available Prep could not completely cover the current shortage",
                quantity=diff - max(current_prep, 0),
            )

    # Existing Main/Finished Goods transfer drafts are considered only when useful.
    eligible_drafts = []
    if initially_needed_beyond_prep:
        try:
            draft_rows = frappe.get_all(
                "Stock Entry",
                filters={
                    "docstatus": 0,
                    "stock_entry_type": "Material Transfer",
                    "company": company,
                    "posting_date": ["<=", frappe.utils.today()],
                },
                fields=["name", "posting_date", "posting_time", "creation"],
                order_by="posting_date asc, posting_time asc, creation asc, name asc",
            )
            diagnostics["drafts_inspected"] = len(draft_rows)
        except Exception as exc:
            draft_rows = []
            _record_inventory_trigger(
                diagnostics,
                "27",
                "Searching for eligible draft Stock Entries failed",
            )
            _record_inbound_flow_global_error(
                diagnostics,
                "Draft Stock Entry search failed: " + _concise_inventory_exception(exc),
            )

        for draft_row in draft_rows:
            try:
                draft = frappe.get_doc("Stock Entry", draft_row.name)
                if not _eligible_finished_to_prep_draft(
                    draft,
                    initially_needed_beyond_prep,
                    company,
                    prep_wh,
                ):
                    continue
                draft_plan = _prep_draft_movement_plan(draft, prep_wh)
                quantities = draft_plan["item_quantities"]
                relevant_codes = sorted(set(draft_plan["qualifying_prep_quantities"]) & initially_needed_beyond_prep)
                eligible_drafts.append((draft.name, relevant_codes))
                diagnostics["drafts_eligible"] += 1
                _upsert_inventory_document(
                    diagnostics,
                    "Stock Entry",
                    draft.name,
                    existing_draft_purpose,
                    "pre-existing draft acted upon by this run",
                    "selected; pending immediate revalidation",
                    source_warehouses=sorted({
                        row.s_warehouse for row in draft.items if row.s_warehouse
                    }),
                    target_warehouse=", ".join(draft_plan["targets"]),
                    movement_quantity=sum(quantities.values()),
                    affected_item_count=len(quantities),
                )
                for item_code in relevant_codes:
                    state = item_states[item_code]
                    state["eligible_draft_names"].append(draft.name)
                    _record_inbound_flow_event(
                        diagnostics,
                        "Eligible Main/Finished Goods source draft discovered",
                        state,
                        "Draft met all initial eligibility conditions",
                        draft.name,
                        quantities.get(item_code, 0),
                    )
            except Exception as exc:
                _record_inventory_trigger(
                    diagnostics,
                    "28",
                    "Inspecting or parsing a candidate draft Stock Entry failed",
                    draft_row.name,
                )
                _record_inbound_flow_global_error(
                    diagnostics,
                    f"Draft {draft_row.name} could not be inspected: "
                    + _concise_inventory_exception(exc),
                )

    submitted_draft_names_by_item = defaultdict(list)
    for draft_name, initially_relevant_codes in eligible_drafts:
        if diagnostics.get("unverified_draft_scope_unknown"):
            break
        try:
            draft = frappe.get_doc("Stock Entry", draft_name)
            draft.reload()
        except Exception as exc:
            diagnostics["drafts_revalidation_ineligible"] += 1
            reason = "Immediate draft reload failed: " + _concise_inventory_exception(exc)
            _record_inventory_trigger(
                diagnostics,
                "31",
                "An eligible draft became ineligible during pre-submit revalidation",
                draft_name,
            )
            _upsert_inventory_document(
                diagnostics,
                "Stock Entry",
                draft_name,
                existing_draft_purpose,
                "pre-existing draft acted upon by this run",
                "revalidation failed; not submitted",
            )
            for item_code in initially_relevant_codes:
                _record_inbound_flow_event(
                    diagnostics,
                    "Eligible draft became ineligible during revalidation",
                    item_states.get(item_code),
                    reason,
                    draft_name,
                )
            continue

        currently_needed = set()
        pre_submit_quantities = {}
        for item_code, state in item_states.items():
            if state.get("skipped"):
                continue
            try:
                current_inbound, current_prep, current_finished = (
                    read_three_quantities(state)
                )
            except Exception as exc:
                mark_item_skipped(
                    state,
                    "Immediate pre-submit Bin reread failed: "
                    + _concise_inventory_exception(exc),
                    draft_name,
                )
                continue
            pre_submit_quantities[item_code] = (
                current_inbound,
                current_prep,
                current_finished,
            )
            if state["target_inbound_qty"] - current_inbound > max(current_prep, 0):
                currently_needed.add(item_code)

        if not _eligible_finished_to_prep_draft(
            draft, currently_needed, company, prep_wh
        ):
            diagnostics["drafts_revalidation_ineligible"] += 1
            _record_inventory_trigger(
                diagnostics,
                "31",
                "An eligible draft became ineligible during pre-submit revalidation",
                draft_name,
                report_only=True,
            )
            _upsert_inventory_document(
                diagnostics,
                "Stock Entry",
                draft_name,
                existing_draft_purpose,
                "pre-existing draft acted upon by this run",
                "became ineligible during revalidation; not submitted",
            )
            for item_code in initially_relevant_codes:
                state = item_states.get(item_code)
                _record_inbound_flow_event(
                    diagnostics,
                    "Eligible draft became ineligible during revalidation",
                    state,
                    "Draft was no longer a valid, currently useful Main/Finished Goods source draft",
                    draft_name,
                )
            continue

        draft_plan = _prep_draft_movement_plan(draft, prep_wh)
        draft_quantities = draft_plan["item_quantities"]
        held = set(diagnostics.get("unverified_draft_item_codes") or [])
        if set(draft_quantities) & held:
            for item_code in set(draft_quantities) & set(item_states):
                mark_item_skipped(item_states[item_code],
                    "Whole draft touches an item held after an unverified transfer", draft_name)
            continue
        revalidated_codes = sorted(set(draft_plan["qualifying_prep_quantities"]) & currently_needed)
        try:
            before_draft_balances = _read_prep_draft_balances(draft_plan)
        except Exception as exc:
            diagnostics["drafts_revalidation_ineligible"] += 1
            reason = "Immediate whole-draft Bin reread failed: " + _concise_inventory_exception(exc)
            _upsert_inventory_document(diagnostics, "Stock Entry", draft_name,
                existing_draft_purpose, "pre-existing draft acted upon by this run", "quantity read failed; not submitted")
            for item_code in revalidated_codes:
                mark_item_skipped(item_states[item_code], reason, draft_name)
            continue
        _upsert_inventory_document(diagnostics, "Stock Entry", draft_name,
            existing_draft_purpose, "pre-existing draft acted upon by this run", "revalidated; pending submission",
            source_warehouses=draft_plan["sources"], target_warehouse=", ".join(draft_plan["targets"]))
        for item_code in revalidated_codes:
            state = item_states[item_code]
            state["draft_outcome"] = "revalidated and eligible"
            _record_inbound_flow_event(
                diagnostics,
                "Eligible draft revalidated",
                state,
                "Draft remained eligible immediately before submission",
                draft_name,
                draft_quantities.get(item_code, 0),
            )

        if not _authorize_main_to_prep_draft(draft, draft_plan, diagnostics):
            continue
        if DEBUG:
            diagnostics["drafts_debug_would_submit"] += 1
            _upsert_inventory_document(
                diagnostics,
                "Stock Entry",
                draft_name,
                existing_draft_purpose,
                "pre-existing draft acted upon by this run",
                "DEBUG: remained draft; submission not attempted",
            )
            for item_code in revalidated_codes:
                state = item_states[item_code]
                state["draft_outcome"] = "would submit in non-DEBUG mode"
                _record_inbound_flow_event(
                    diagnostics,
                    "DEBUG-only planned draft submission",
                    state,
                    "Would submit in non-DEBUG mode; no quantity was moved",
                    draft_name,
                    draft_quantities.get(item_code, 0),
                )
            continue

        diagnostics["drafts_attempted"] += 1
        _upsert_inventory_document(
            diagnostics,
            "Stock Entry",
            draft_name,
            existing_draft_purpose,
            "pre-existing draft acted upon by this run",
            "submission attempted",
        )
        for item_code in revalidated_codes:
            _record_inbound_flow_event(
                diagnostics,
                "Draft submission attempted",
                item_states[item_code],
                "Submission attempted after immediate revalidation",
                draft_name,
                draft_quantities.get(item_code, 0),
            )
        savepoint_name = "amazon_finished_to_prep_" + re.sub(
            r"[^A-Za-z0-9_]", "_", draft_name
        )
        committed = False
        commit_attempted = False
        try:
            frappe.db.savepoint(savepoint_name)
            draft_plan["submit_started_at"] = frappe.utils.now_datetime()
            if (draft_plan["set_posting_time"] and _prep_draft_posting_datetime(
                    draft_plan["posting_date"], draft_plan["posting_time"], "Explicit draft")
                    > draft_plan["submit_started_at"]):
                raise RuntimeError("Explicit transfer posting timestamp is in the future; draft not submitted")
            if not _authorize_main_to_prep_draft(draft, draft_plan, diagnostics, consume=True):
                continue
            draft.submit()
            draft_plan["submit_finished_at"] = frappe.utils.now_datetime()
            commit_attempted = True
            frappe.db.commit()
            committed = True
            _verify_prep_draft_movement(draft, draft_plan, before_draft_balances)
            diagnostics["drafts_submitted_verified"] += 1
            diagnostics["submitted_finished_to_prep_qty"] += draft_plan["prep_by_source"].get(FINISHED_GOODS_WAREHOUSE, 0)
            diagnostics["submitted_main_to_prep_qty"] = diagnostics.get("submitted_main_to_prep_qty", 0) + draft_plan["prep_by_source"].get(MAIN_TO_PREP_SOURCE_WAREHOUSE, 0)
            diagnostics["submitted_draft_net_prep_qty"] = diagnostics.get("submitted_draft_net_prep_qty", 0) + sum(draft_plan["prep_net"].values())
            _upsert_inventory_document(
                diagnostics,
                "Stock Entry",
                draft_name,
                existing_draft_purpose,
                "pre-existing draft acted upon by this run",
                "submitted, committed, and whole-draft ledger/Bin movement verified",
                extra_details={"draft_posting_verification": draft_plan.get("posting_verification", {})},
            )
            for item_code, moved_qty in draft_quantities.items():
                if item_code not in item_states:
                    continue
                submitted_draft_names_by_item[item_code].append(draft_name)
                state = item_states[item_code]
                state["draft_expected_qty"] += draft_plan["prep_net"].get(item_code, 0)
                state["draft_outcome"] = "submitted, committed, and whole-draft ledger/Bin movement verified"
                _record_inbound_flow_event(
                    diagnostics,
                    "Eligible draft submitted and verified",
                    state,
                    "Whole draft committed; all source/destination ledger and Bin movements verified",
                    draft_name,
                    moved_qty,
                )
        except Exception as exc:
            affected_items = set(draft_quantities) | set(getattr(exc, "_fba_draft_affected_item_codes", ()))
            reason = _concise_inventory_exception(exc)
            if committed or commit_attempted:
                affected_items = _hold_unverified_prep_draft(
                    draft_name, draft, draft_plan, diagnostics, exc)
                diagnostics["drafts_committed_unverified"] += 1
                outcome = "Submitted draft could not be verified"
                reason = ("Committed state could not be safely verified: " if committed
                          else "Commit attempted; transfer outcome unverified: ") + reason
                _record_inventory_trigger(
                    diagnostics,
                    "33",
                    "A committed draft's submitted state could not be verified",
                    draft_name,
                )
                _upsert_inventory_document(
                    diagnostics,
                    "Stock Entry",
                    draft_name,
                    existing_draft_purpose,
                    "pre-existing draft acted upon by this run",
                    "submission state unverified after commit",
                    extra_details={"draft_posting_verification": draft_plan.get("posting_verification", {})},
                )
                for item_code in affected_items & set(item_states):
                    state = item_states[item_code]
                    state["draft_outcome"] = "committed state could not be verified"
                    mark_item_skipped(state, reason, draft_name)
                    _record_inbound_flow_event(
                        diagnostics,
                        outcome,
                        state,
                        reason,
                        draft_name,
                        draft_quantities.get(item_code, 0),
                    )
            else:
                diagnostics["drafts_failed_submission"] += 1
                _record_inventory_trigger(
                    diagnostics,
                    "32",
                    "A draft Stock Entry submission failed",
                    draft_name,
                )
                _upsert_inventory_document(
                    diagnostics,
                    "Stock Entry",
                    draft_name,
                    existing_draft_purpose,
                    "pre-existing draft acted upon by this run",
                    "submission failed",
                )
                try:
                    frappe.db.rollback(save_point=savepoint_name)
                except Exception as rollback_exc:
                    affected_items = _hold_unverified_prep_draft(
                        draft_name, draft, draft_plan, diagnostics, exc)
                    for item_code in affected_items & set(item_states):
                        mark_item_skipped(item_states[item_code], "Draft rollback unverified", draft_name)
                    _record_inbound_flow_global_error(
                        diagnostics,
                        f"Draft {draft_name} savepoint rollback failed: "
                        + _concise_inventory_exception(rollback_exc),
                    )
                for item_code in revalidated_codes:
                    state = item_states[item_code]
                    state["draft_outcome"] = "submission failed"
                    _record_inbound_flow_event(
                        diagnostics,
                        "Eligible draft failed submission",
                        state,
                        reason,
                        draft_name,
                        draft_quantities.get(item_code, 0),
                    )

    if diagnostics.get("unverified_draft_scope_unknown"):
        for state in item_states.values():
            mark_item_skipped(state, "Unverified draft impact could not be bounded")
        raise RuntimeError("Unverified draft impact is unknown; further stock writes stopped")

    # Always allocate from fresh Bins after draft processing. Submitted-draft
    # deltas are verified before either source can be used.
    for item_code, state in item_states.items():
        if state.get("skipped"):
            continue
        try:
            current_inbound, current_prep, current_finished = read_three_quantities(
                state
            )
        except Exception as exc:
            mark_item_skipped(
                state,
                "Fresh post-draft Bin reread failed: "
                + _concise_inventory_exception(exc),
                (submitted_draft_names_by_item.get(item_code) or [None])[-1],
            )
            continue
        state.update({
            "fresh_inbound_qty": current_inbound,
            "fresh_prep_qty": current_prep,
            "fresh_finished_goods_qty": current_finished,
        })
        # Every submitted draft was already verified across all its warehouse
        # routes, in stock units. Allocation still uses these fresh Bins only;
        # non-Prep destinations are never mistaken for extra Prep supply.

    def add_source_transfer_rows(source_wh, request_key, valid_key, states):
        correction_rows = []
        correction_before = {}
        correction_states = []
        ready_states = []
        failed_corrections = set()

        for state in states:
            requested_qty = state.get(request_key, 0)
            if state.get("skipped") or requested_qty <= 0:
                continue
            item_code = state["item_code"]
            try:
                current_qty = _read_bin_actual_qty(item_code, source_wh)
                bin_data = frappe.db.get_value(
                    "Bin",
                    {"item_code": item_code, "warehouse": source_wh},
                    ["valuation_rate"],
                    as_dict=True,
                ) or {}
                bin_rate = bin_data.get("valuation_rate", 0)
                item_valuation_rate = (
                    frappe.get_value("Item", item_code, "valuation_rate") or 0
                )
                valuation_rate = (
                    item_valuation_rate if item_valuation_rate > 0 else 0.01
                )
            except Exception as exc:
                mark_item_skipped(
                    state,
                    f"Fresh {source_wh} quantity/rate read failed: "
                    + _concise_inventory_exception(exc),
                )
                continue

            state["transfer_valuation_rate"] = valuation_rate
            if bin_rate != valuation_rate:
                diagnostics["valuation_attempted"] += 1
                try:
                    item_rows = _source_valuation_reconciliation_rows(
                        item_code,
                        source_wh,
                        current_qty,
                        valuation_rate,
                        state["has_batch"],
                        state["has_serial"],
                    )
                except Exception as exc:
                    item_rows = []
                    reason = "Valuation correction rows failed: " + _concise_inventory_exception(exc)
                else:
                    reason = "No valid batch or serial valuation rows could be constructed"
                if not item_rows:
                    diagnostics["valuation_failed"] += 1
                    failed_corrections.add(item_code)
                    _record_inventory_trigger(
                        diagnostics,
                        "36",
                        "A required source valuation correction failed",
                        item_code,
                    )
                    _record_inbound_flow_event(
                        diagnostics,
                        "Source valuation correction failed",
                        state,
                        reason,
                        quantity=requested_qty,
                    )
                    continue
                correction_rows.extend(item_rows)
                correction_before[(item_code, source_wh)] = current_qty
                correction_states.append(state)
            ready_states.append(state)

        if correction_rows:
            source_label = (
                "Prep" if source_wh == prep_wh else "Finished Goods"
            )
            source_sr = None
            source_sr_inserted = False
            zero_quantity_metrics = {
                "changed_row_count": 0,
                "total_increase_qty": 0,
                "total_decrease_qty": 0,
                "net_quantity_delta": 0,
                "quantity_changed": False,
            }
            try:
                source_sr = frappe.get_doc({
                    "doctype": "Stock Reconciliation",
                    "company": company,
                    "posting_date": frappe.utils.today(),
                    "purpose": "Stock Reconciliation",
                    "expense_account": adjustment_account,
                    "items": correction_rows,
                })
                comment_savepoint = "amazon_reconciliation_insert_" + uuid.uuid4().hex
                frappe.db.savepoint(comment_savepoint)
                try:
                    source_sr.insert(ignore_permissions=True)
                    source_sr_inserted = True
                    _attach_reconciliation_comments(source_sr, valuation_reconciliation_purpose,
                        correction_before, {"item_context":
                            _reconciliation_item_context(correction_rows, item_states)})
                except Exception:
                    frappe.db.rollback(save_point=comment_savepoint)
                    source_sr_inserted = False
                    raise
                _upsert_inventory_document(
                    diagnostics,
                    "Stock Reconciliation",
                    source_sr.name,
                    valuation_reconciliation_purpose,
                    "newly created by this run",
                    "inserted as draft",
                    source_warehouses=[source_wh],
                    target_warehouse=source_wh,
                    movement_quantity=0,
                    affected_item_count=len({
                        state["item_code"] for state in correction_states
                    }),
                    reconciliation_metrics=zero_quantity_metrics,
                )
                if DEBUG:
                    frappe.db.commit()
                    diagnostics["valuation_debug_drafts"] += len(correction_states)
                    _upsert_inventory_document(
                        diagnostics,
                        "Stock Reconciliation",
                        source_sr.name,
                        valuation_reconciliation_purpose,
                        "newly created by this run",
                        "DEBUG draft; not submitted",
                    )
                    for state in correction_states:
                        _record_inbound_flow_event(
                            diagnostics,
                            "DEBUG-only valuation correction draft",
                            state,
                            "Valuation correction was inserted as a draft and not submitted",
                            source_sr.name,
                        )
                else:
                    source_sr.submit()
                    frappe.db.commit()
                    diagnostics["valuation_successful"] += len(correction_states)
                    _upsert_inventory_document(
                        diagnostics,
                        "Stock Reconciliation",
                        source_sr.name,
                        valuation_reconciliation_purpose,
                        "newly created by this run",
                        "submitted",
                    )
                    for state in correction_states:
                        _record_inbound_flow_event(
                            diagnostics,
                            "Source valuation correction submitted",
                            state,
                            "Valuation correction was submitted before transfer allocation",
                            source_sr.name,
                        )
            except Exception as exc:
                diagnostics["valuation_failed"] += len(correction_states)
                reason = "Source valuation correction failed: " + _concise_inventory_exception(exc)
                source_sr_name = getattr(source_sr, "name", None)
                _record_inventory_trigger(
                    diagnostics,
                    "36",
                    "A required source valuation correction failed",
                    source_sr_name or source_label,
                )
                _upsert_inventory_document(
                    diagnostics,
                    "Stock Reconciliation",
                    source_sr_name,
                    valuation_reconciliation_purpose,
                    "newly created by this run",
                    "submission failed" if source_sr_inserted else "insertion failed",
                    source_warehouses=[source_wh],
                    target_warehouse=source_wh,
                    movement_quantity=0,
                    affected_item_count=len({
                        state["item_code"] for state in correction_states
                    }),
                    reconciliation_metrics=zero_quantity_metrics,
                )
                for state in correction_states:
                    failed_corrections.add(state["item_code"])
                    _record_inbound_flow_event(
                        diagnostics,
                        "Source valuation correction failed",
                        state,
                        reason,
                        getattr(locals().get("source_sr"), "name", None),
                        state.get(request_key, 0),
                    )
                _sync_error_section(
                    frappe.get_traceback(),
                    f"{source_label} Stock Reconciliation Error",
                )
                raise

        for state in ready_states:
            item_code = state["item_code"]
            if state.get("skipped") or item_code in failed_corrections:
                continue
            try:
                current_qty = _read_bin_actual_qty(item_code, source_wh)
            except Exception as exc:
                mark_item_skipped(
                    state,
                    f"Fresh {source_wh} quantity reread after valuation handling failed: "
                    + _concise_inventory_exception(exc),
                )
                continue
            requested_qty = min(max(current_qty, 0), state.get(request_key, 0))
            try:
                rows, represented_qty = _valid_source_transfer_rows(
                    item_code,
                    source_wh,
                    inbound_wh,
                    requested_qty,
                    state["transfer_valuation_rate"],
                    state["has_batch"],
                    state["has_serial"],
                )
            except Exception as exc:
                rows, represented_qty = [], 0
                _record_inventory_trigger(
                    diagnostics,
                    "37",
                    "Building a required transfer row failed",
                    item_code,
                )
                _record_inbound_flow_event(
                    diagnostics,
                    "Transfer row construction failed",
                    state,
                    _concise_inventory_exception(exc),
                    quantity=requested_qty,
                )
            state[valid_key] = represented_qty
            state["planned_rows"].extend(rows)
            if represented_qty < requested_qty:
                _record_inventory_trigger(
                    diagnostics,
                    "38",
                    "Batch or serial restrictions reduced transferable quantity below the requested quantity",
                    item_code,
                    report_only=True,
                )
                _record_inbound_flow_event(
                    diagnostics,
                    "Batch or serial restrictions reduced transferable quantity",
                    state,
                    f"Requested {requested_qty}; valid rows represented {represented_qty}",
                    quantity=requested_qty - represented_qty,
                )

    allocatable_states = []
    for state in item_states.values():
        if state.get("skipped"):
            continue
        diff = state["target_inbound_qty"] - state.get("fresh_inbound_qty", 0)
        if diff <= 0:
            continue
        state["post_draft_shortage"] = diff
        state["requested_prep_qty"] = min(
            max(state.get("fresh_prep_qty", 0), 0), diff
        )
        allocatable_states.append(state)

    add_source_transfer_rows(
        prep_wh,
        "requested_prep_qty",
        "valid_prep_row_qty",
        allocatable_states,
    )

    for state in allocatable_states:
        if state.get("skipped"):
            continue
        remaining_diff = (
            state["post_draft_shortage"] - state["valid_prep_row_qty"]
        )
        if state["valid_prep_row_qty"] and remaining_diff > 0:
            _record_inbound_flow_event(
                diagnostics,
                "Prep supplied only part of the shortage",
                state,
                "Valid Prep rows did not cover the full post-draft shortage",
                quantity=remaining_diff,
            )
        state["requested_finished_qty"] = min(
            max(state.get("fresh_finished_goods_qty", 0), 0),
            max(remaining_diff, 0),
        )
        if state["requested_finished_qty"] > 0:
            _record_inventory_trigger(
                diagnostics,
                "35",
                "A direct Finished Goods-to-Inbound transfer was requested or attempted",
                state["item_code"],
                report_only=True,
            )

    add_source_transfer_rows(
        FINISHED_GOODS_WAREHOUSE,
        "requested_finished_qty",
        "valid_finished_row_qty",
        allocatable_states,
    )

    transfer_items = []
    for state in allocatable_states:
        if state.get("skipped"):
            continue
        transfer_items.extend(state["planned_rows"])
        if state["valid_finished_row_qty"] > 0:
            _record_inbound_flow_event(
                diagnostics,
                "Finished Goods supplied remaining Inbound shortage",
                state,
                "Finished Goods rows were added after valid Prep-row quantity was applied",
                quantity=state["valid_finished_row_qty"],
            )

    prep_rows = [
        row for row in transfer_items if row["s_warehouse"] == prep_wh
    ]
    finished_rows = [
        row
        for row in transfer_items
        if row["s_warehouse"] == FINISHED_GOODS_WAREHOUSE
    ]
    diagnostics["prep_valid_row_count"] = len(prep_rows)
    diagnostics["prep_valid_row_qty"] = sum(row["qty"] for row in prep_rows)
    diagnostics["finished_valid_row_count"] = len(finished_rows)
    diagnostics["finished_valid_row_qty"] = sum(
        row["qty"] for row in finished_rows
    )

    # Submit the same existing-style run-level aggregate, now with explicit
    # child-row warehouses for one or both sources.
    if transfer_items:
        diagnostics["active"] = True
        sources = sorted({row["s_warehouse"] for row in transfer_items})
        diagnostics["aggregated_sources"] = sources
        diagnostics["aggregated_item_count"] = len({
            row["item_code"] for row in transfer_items
        })
        diagnostics["aggregated_child_row_count"] = len(transfer_items)
        if DEBUG: print(f"[DEBUG] Creating Stock Entry with {len(transfer_items)} items...")
        se = None
        inserted = False
        try:
            stock_entry_values = {
                "doctype": "Stock Entry",
                "company": company,
                "stock_entry_type": "Material Transfer",
                "to_warehouse": inbound_wh,
                "posting_date": frappe.utils.today(),
                "items": transfer_items,
            }
            if len(sources) == 1:
                stock_entry_values["from_warehouse"] = sources[0]
            se = frappe.get_doc(stock_entry_values)
            se.insert(ignore_permissions=True)
            inserted = True
            diagnostics["aggregated_entry_name"] = se.name
            diagnostics["aggregated_entry_status"] = "inserted as draft"
            _upsert_inventory_document(
                diagnostics,
                "Stock Entry",
                se.name,
                aggregated_entry_purpose,
                "newly created by this run",
                "inserted as draft",
                source_warehouses=sources,
                target_warehouse=inbound_wh,
                movement_quantity=sum(row["qty"] for row in transfer_items),
                affected_item_count=diagnostics["aggregated_item_count"],
            )
            for state in allocatable_states:
                if not state.get("planned_rows") or state.get("skipped"):
                    continue
                state["aggregated_entry_name"] = se.name
                state["aggregated_outcome"] = "inserted as draft"
                _record_inbound_flow_event(
                    diagnostics,
                    "Aggregated Stock Entry inserted as draft",
                    state,
                    "Valid source rows were included in the run-level document",
                    se.name,
                    state["valid_prep_row_qty"]
                    + state["valid_finished_row_qty"],
                )
            if DEBUG:
                frappe.db.commit()
                diagnostics["aggregated_entry_status"] = "DEBUG draft; not submitted"
                _upsert_inventory_document(
                    diagnostics,
                    "Stock Entry",
                    se.name,
                    aggregated_entry_purpose,
                    "newly created by this run",
                    "DEBUG draft; not submitted",
                )
                for state in allocatable_states:
                    if not state.get("planned_rows") or state.get("skipped"):
                        continue
                    state["aggregated_outcome"] = "DEBUG draft; not submitted"
                    _record_inbound_flow_event(
                        diagnostics,
                        "DEBUG-only aggregated transfer draft",
                        state,
                        "Transfer rows were planned but no quantity was submitted",
                        se.name,
                        state["valid_prep_row_qty"]
                        + state["valid_finished_row_qty"],
                    )
            else:
                se.submit()
                frappe.db.commit()
                diagnostics["aggregated_entry_status"] = "submitted"
                diagnostics["prep_submitted_qty"] = diagnostics["prep_valid_row_qty"]
                diagnostics["finished_submitted_qty"] = diagnostics["finished_valid_row_qty"]
                _upsert_inventory_document(
                    diagnostics,
                    "Stock Entry",
                    se.name,
                    aggregated_entry_purpose,
                    "newly created by this run",
                    "submitted",
                )
                for state in allocatable_states:
                    if not state.get("planned_rows") or state.get("skipped"):
                        continue
                    state["submitted_prep_qty"] = state["valid_prep_row_qty"]
                    state["submitted_finished_qty"] = state["valid_finished_row_qty"]
                    state["aggregated_outcome"] = "submitted"
                    _record_inbound_flow_event(
                        diagnostics,
                        "Aggregated Stock Entry submitted",
                        state,
                        "Run-level transfer submitted successfully",
                        se.name,
                        state["submitted_prep_qty"]
                        + state["submitted_finished_qty"],
                    )
        except Exception as exc:
            submit_traceback = frappe.get_traceback()
            failure_reason = _concise_inventory_exception(exc)
            diagnostics["aggregated_entry_status"] = (
                "submission failed" if inserted else "insertion failed"
            )
            if se and getattr(se, "name", None):
                diagnostics["aggregated_entry_name"] = se.name
            _record_inventory_trigger(
                diagnostics,
                "39",
                "Inserting or submitting the aggregated Stock Entry failed",
                getattr(se, "name", None) or "<not assigned>",
            )
            _upsert_inventory_document(
                diagnostics,
                "Stock Entry",
                getattr(se, "name", None),
                aggregated_entry_purpose,
                "newly created by this run",
                diagnostics["aggregated_entry_status"],
                source_warehouses=sources,
                target_warehouse=inbound_wh,
                movement_quantity=sum(row["qty"] for row in transfer_items),
                affected_item_count=diagnostics["aggregated_item_count"],
            )
            for state in allocatable_states:
                if not state.get("planned_rows") or state.get("skipped"):
                    continue
                state["aggregated_entry_name"] = diagnostics["aggregated_entry_name"]
                state["aggregated_outcome"] = diagnostics["aggregated_entry_status"]
                state["submitted_prep_qty"] = 0
                state["submitted_finished_qty"] = 0
                _record_inbound_flow_event(
                    diagnostics,
                    "Aggregated Stock Entry submission failed",
                    state,
                    failure_reason,
                    getattr(se, "name", None),
                    state["valid_prep_row_qty"]
                    + state["valid_finished_row_qty"],
                )
            cleanup_succeeded = False
            if inserted:
                try:
                    se.reload()
                    if se.docstatus == 0:
                        se.delete()
                    elif se.docstatus == 1:
                        se.cancel()
                        se.delete()
                    frappe.db.commit()
                    cleanup_succeeded = True
                    diagnostics["aggregated_entry_status"] += "; cleaned up"
                except Exception as cleanup_exc:
                    _record_inventory_trigger(
                        diagnostics,
                        "40",
                        "Cleanup or cancellation of a failed aggregated Stock Entry also failed",
                        getattr(se, "name", None) or "<not assigned>",
                    )
                    _upsert_inventory_document(
                        diagnostics,
                        "Stock Entry",
                        getattr(se, "name", None),
                        aggregated_entry_purpose,
                        "newly created by this run",
                        "submission failed; cleanup failed",
                    )
                    _record_inbound_flow_global_error(
                        diagnostics,
                        "Aggregated Stock Entry cleanup failed: "
                        + _concise_inventory_exception(cleanup_exc),
                    )
                    _sync_error_section(
                        frappe.get_traceback(), "Stock Entry Cleanup Error"
                    )
            if cleanup_succeeded:
                _upsert_inventory_document(
                    diagnostics,
                    "Stock Entry",
                    getattr(se, "name", None),
                    aggregated_entry_purpose,
                    "newly created by this run",
                    "submission failed; cancelled/deleted during cleanup",
                )
                for state in allocatable_states:
                    if not state.get("planned_rows") or state.get("skipped"):
                        continue
                    state["aggregated_outcome"] = diagnostics["aggregated_entry_status"]
                    _record_inbound_flow_event(
                        diagnostics,
                        "Aggregated Stock Entry cleaned up after failure",
                        state,
                        "Failed run-level transfer document was cleaned up",
                        getattr(se, "name", None),
                    )
            if isinstance(exc, NegativeStockError):
                _sync_error_section(
                    submit_traceback, "Stock Entry NegativeStockError"
                )
            else:
                _sync_error_section(submit_traceback, "Stock Entry Submit Error")

    # Second pass: collect reconciliations where qty doesn't match
    reconcile_items = []
    inbound_reconciliation_current_quantities = {}
    for state in item_states.values():
        if state.get("skipped"):
            continue
        item_code = state["item_code"]
        target_qty = state["target_inbound_qty"]
        try:
            current_inbound = _read_bin_actual_qty(item_code, inbound_wh)
        except Exception as exc:
            mark_item_skipped(
                state,
                "Final fresh Inbound quantity read failed: "
                + _concise_inventory_exception(exc),
                diagnostics.get("aggregated_entry_name"),
            )
            continue
        state["final_inbound_qty"] = current_inbound
        if abs(current_inbound - target_qty) <= TRANSITION_QTY_TOLERANCE:
            if DEBUG: print(f"[DEBUG] Inbound qty matches for {item_code}: {current_inbound} == {target_qty}")
            continue

        if DEBUG: print(f"[DEBUG] Inbound qty mismatch for {item_code}: {current_inbound} != {target_qty}")
        item_valuation_rate = frappe.get_value("Item", item_code, "valuation_rate") or 0
        item_dict = {
            "item_code": item_code,
            "warehouse": inbound_wh,
            "qty": target_qty,
        }
        if item_valuation_rate > 0:
            item_dict["valuation_rate"] = item_valuation_rate
        else:
            item_dict["valuation_rate"] = 0.01
        reconcile_items.append(item_dict)
        inbound_reconciliation_current_quantities[(item_code, inbound_wh)] = (
            current_inbound
        )
        remaining_shortage = max(target_qty - current_inbound, 0)
        if remaining_shortage > 0:
            state["reconciliation_qty"] = remaining_shortage
            diagnostics["reconciliation_shortage_count"] += 1
            diagnostics["reconciliation_shortage_qty"] += remaining_shortage
            _record_inbound_flow_event(
                diagnostics,
                "Remaining shortage handed to Inbound Stock Reconciliation",
                state,
                "Fresh Inbound quantity remained below the protected target",
                diagnostics.get("aggregated_entry_name"),
                remaining_shortage,
            )

    # Fetch Amazon items in inbound warehouse with positive qty not reported by Amazon, assume 0
    inbound_amazon_items = frappe.db.sql("""
        SELECT i.name as item_code, i.custom_asin as asin, b.actual_qty, b.valuation_rate
        FROM `tabItem` i
        INNER JOIN `tabBin` b ON i.name = b.item_code
        WHERE b.warehouse = %s AND i.custom_asin IS NOT NULL AND b.actual_qty > 0 AND i.disabled = 0 AND i.is_stock_item = 1
    """, inbound_wh, as_dict=True)

    # Candidates to zero: stocked Amazon items in this warehouse NOT reported by the API
    inbound_zero_candidates = [r for r in inbound_amazon_items if r.asin not in asin_inbound]
    inbound_total_stocked = len(inbound_amazon_items)  # Amazon items currently holding stock here
    # Guard: refuse to zero if the unreported share exceeds the threshold (likely a partial pull)
    if inbound_total_stocked and (len(inbound_zero_candidates) / inbound_total_stocked) > MAX_ZERO_OUT_FRACTION:
        _record_inventory_trigger(
            diagnostics,
            "46",
            "The Inbound zero-out guard blocked reconciliation rows",
        )
        _sync_error_section(
            f"Skipping inbound zero-out for {inbound_wh}: "
            f"{len(inbound_zero_candidates)}/{inbound_total_stocked} stocked Amazon items "
            f"unreported (> {MAX_ZERO_OUT_FRACTION:.0%}); treating as partial API pull.",
            "FBA Inventory Zero-Out Guard",
        )
    else:
        for row in inbound_zero_candidates:  # already excludes reported ASINs
            if _transition_item_blocked(diagnostics, row.item_code, row.asin):
                continue
            item_valuation_rate = frappe.get_value("Item", row.item_code, "valuation_rate") or 0
            item_dict = {
                "item_code": row.item_code,
                "warehouse": inbound_wh,
                "qty": 0,
            }
            if item_valuation_rate > 0:
                item_dict["valuation_rate"] = item_valuation_rate
            else:
                item_dict["valuation_rate"] = 0.01
            reconcile_items.append(item_dict)
            inbound_reconciliation_current_quantities[
                (row.item_code, inbound_wh)
            ] = float(row.actual_qty or 0)

    # Create and submit Stock Reconciliation if needed
    if reconcile_items:
        if DEBUG: print(f"[DEBUG] Creating Stock Reconciliation with {len(reconcile_items)} items...")
        inbound_sr = None
        inbound_sr_inserted = False
        inbound_reconciliation_metrics = _reconciliation_quantity_metrics(
            reconcile_items,
            inbound_reconciliation_current_quantities,
        )
        try:  # ADDED: Wrap for error logging
            inbound_sr = frappe.get_doc({
                "doctype": "Stock Reconciliation",
                "company": company,
                "posting_date": frappe.utils.today(),
                "purpose": "Stock Reconciliation",
                "expense_account": adjustment_account,
                "items": reconcile_items,
            })
            comment_savepoint = "amazon_reconciliation_insert_" + uuid.uuid4().hex
            frappe.db.savepoint(comment_savepoint)
            try:
                inbound_sr.insert(ignore_permissions=True)
                inbound_sr_inserted = True
                _attach_reconciliation_comments(inbound_sr, inbound_reconciliation_purpose,
                    inbound_reconciliation_current_quantities,
                    {"item_context": _reconciliation_item_context(reconcile_items, item_states),
                     "targets": "Row quantities are effective protected inbound targets after transfer processing; guarded unreported rows target zero.",
                     "raw_amazon_observation_time": "Not available in this phase; capture time is not Amazon observation time."})
            except Exception:
                frappe.db.rollback(save_point=comment_savepoint)
                inbound_sr_inserted = False
                raise
            _upsert_inventory_document(
                diagnostics,
                "Stock Reconciliation",
                inbound_sr.name,
                inbound_reconciliation_purpose,
                "newly created by this run",
                "inserted as draft",
                source_warehouses=[inbound_wh],
                target_warehouse=inbound_wh,
                movement_quantity=abs(
                    inbound_reconciliation_metrics["total_increase_qty"]
                ) + abs(inbound_reconciliation_metrics["total_decrease_qty"]),
                affected_item_count=len({
                    row["item_code"] for row in reconcile_items
                }),
                reconciliation_metrics=inbound_reconciliation_metrics,
            )
            if DEBUG: print(f"[DEBUG] Inserted SR: {inbound_sr.name}")
            if DEBUG:
                if DEBUG: print(f"[DEBUG] DEBUG mode: leaving inbound SR {inbound_sr.name} as DRAFT (not submitted)")
                frappe.db.commit()  # persist draft
                _upsert_inventory_document(
                    diagnostics,
                    "Stock Reconciliation",
                    inbound_sr.name,
                    inbound_reconciliation_purpose,
                    "newly created by this run",
                    "DEBUG draft; not submitted",
                )
            else:
                inbound_sr.submit()
                frappe.db.commit()
                _upsert_inventory_document(
                    diagnostics,
                    "Stock Reconciliation",
                    inbound_sr.name,
                    inbound_reconciliation_purpose,
                    "newly created by this run",
                    "submitted",
                )
                if DEBUG: print(f"[DEBUG] Submitted inbound SR: {inbound_sr.name}")
        except Exception:
            inbound_sr_name = getattr(inbound_sr, "name", None)
            _record_inventory_trigger(
                diagnostics,
                "44",
                "Inbound Stock Reconciliation insertion or submission failed",
                inbound_sr_name or "<not assigned>",
            )
            _upsert_inventory_document(
                diagnostics,
                "Stock Reconciliation",
                inbound_sr_name,
                inbound_reconciliation_purpose,
                "newly created by this run",
                "submission failed" if inbound_sr_inserted else "insertion failed",
                source_warehouses=[inbound_wh],
                target_warehouse=inbound_wh,
                movement_quantity=abs(
                    inbound_reconciliation_metrics["total_increase_qty"]
                ) + abs(inbound_reconciliation_metrics["total_decrease_qty"]),
                affected_item_count=len({
                    row["item_code"] for row in reconcile_items
                }),
                reconciliation_metrics=inbound_reconciliation_metrics,
            )
            _sync_error_section(frappe.get_traceback(), "Inbound Stock Reconciliation Error")
            raise

# ──────────────────────────────────────────
# Orchestrator
# ──────────────────────────────────────────
# Prep aging is rebuilt from ERP on each run. It never changes inventory.
PREP_ORPHAN_AGE_DAYS = 14
PREP_ORPHAN_LOG_TITLE = "Suspected Orphaned Inventory in AMA Prep Warehouse"
PREP_AGING_MAX_LEDGER_ROWS = 50000
PREP_AGING_ITEM_BATCH_SIZE = 50


def _prep_aging_number(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("Non-finite ledger quantity")
    return number


def _prep_aging_utc(value, latest=False):
    """Resolve site-local naive dates conservatively across DST folds."""
    if value.tzinfo is not None:
        return value.astimezone(timezone.utc)
    zone = ZoneInfo(frappe.utils.get_system_timezone())
    choices = []
    for fold in (0, 1):
        utc = value.replace(tzinfo=zone, fold=fold).astimezone(timezone.utc)
        if utc.astimezone(zone).replace(tzinfo=None) == value:
            choices.append(utc)
    if not choices:
        raise ValueError("Nonexistent ERP local timestamp across DST change")
    return max(choices) if latest else min(choices)


def _prep_aging_reconstruct(rows, current_qty, observed_at):
    """FIFO estimate of remaining stock residence, not proof of physical identity."""
    tolerance = INBOUND_DEBT_QTY_TOLERANCE
    current_qty = _prep_aging_number(current_qty)
    if current_qty < -tolerance:
        raise ValueError("Negative current stock")
    lots, head, balance = [], 0, 0.0
    previous_key = None
    observed_utc = _prep_aging_utc(observed_at)
    for row in rows:
        if row.get("is_cancelled") or int(row.get("docstatus", 0)) != 1:
            raise ValueError("Unverified or cancelled ledger row")
        stamp = frappe.utils.get_datetime(
            str(row["posting_date"]) + " " + str(row["posting_time"])
        )
        key = (stamp, str(row.get("creation") or ""), str(row["name"]))
        if previous_key is not None and key < previous_key:
            raise ValueError("Ledger ordering is inconsistent")
        previous_key = key
        received_utc = _prep_aging_utc(stamp, latest=True)
        if received_utc > observed_utc:
            raise ValueError("Future-dated ledger movement")
        delta = _prep_aging_number(row["actual_qty"])
        after = _prep_aging_number(row["qty_after_transaction"])
        if row.get("voucher_type") == "Stock Reconciliation":
            if "_verified_reconciliation_delta" not in row:
                raise ValueError("Reconciliation movement lacks verified child/SLE evidence")
            proven_delta = _prep_aging_number(row["_verified_reconciliation_delta"])
            if abs(delta) > tolerance and abs(delta - proven_delta) > tolerance:
                raise ValueError("Reconciliation actual quantity conflicts with verified movement")
            delta = proven_delta
        balance += delta
        if abs(balance - after) > tolerance:
            raise ValueError("Incomplete or unreposted ledger history")
        if balance < -tolerance:
            raise ValueError("Negative historical balance prevents reliable aging")
        if delta > tolerance:
            lots.append({"qty": delta, "received_at": stamp,
                         "voucher_type": row.get("voucher_type"),
                         "voucher_no": row.get("voucher_no"),
                         "ledger_entry": row["name"]})
        elif delta < -tolerance:
            remaining = -delta
            while remaining > tolerance and head < len(lots):
                take = min(lots[head]["qty"], remaining)
                lots[head]["qty"] -= take
                remaining -= take
                if lots[head]["qty"] <= tolerance:
                    head += 1
            if remaining > tolerance:
                raise ValueError("Issue exceeds reconstructed receipts")
    if abs(balance - current_qty) > tolerance:
        raise ValueError("Ledger total does not match current Bin")
    if current_qty > tolerance and not rows:
        raise ValueError("Positive Bin has no ledger history")
    residual = [lot for lot in lots[head:] if lot["qty"] > tolerance]
    old = [lot for lot in residual
           if observed_utc - _prep_aging_utc(lot["received_at"], latest=True) > timedelta(days=PREP_ORPHAN_AGE_DAYS)]
    return {"current_qty": current_qty, "old_qty": sum(lot["qty"] for lot in old),
            "old_lots": old, "lots": residual}


def _orphan_pending_repost_rows(company, lock=False):
    """Current read at the active write gate; ordinary reads for diagnostic discovery."""
    doctype = "Repost Item Valuation"
    fields = ["name", "company", "docstatus", "status", "based_on", "item_code",
              "warehouse", "posting_date", "voucher_type", "voucher_no",
              "recreate_stock_ledgers", "items_to_be_repost",
              "reposting_data_file", "current_index"]
    meta = frappe.get_meta(doctype)
    if not all(field in ("name", "docstatus") or meta.has_field(field) for field in fields):
        raise ValueError("Cannot verify valuation repost metadata on this ERP site")
    if lock:
        # The field list is fixed above. FOR UPDATE avoids the transaction's
        # earlier repeatable-read snapshot and keeps the checked jobs stable.
        rows = frappe.db.sql("SELECT " + ", ".join(fields) +
            " FROM `tabRepost Item Valuation` WHERE company=%s AND docstatus!=2"
            " AND status NOT IN ('Completed','Skipped') ORDER BY name LIMIT 5001 FOR UPDATE",
            (company,), as_dict=True)
    else:
        rows = frappe.get_all(doctype, filters={
            "company": company, "docstatus": ["!=", 2],
            "status": ["not in", ["Completed", "Skipped"]]},
            fields=fields, order_by="name asc", limit_page_length=5001)
    if len(rows) > 5000:
        raise ValueError("Repost discovery exceeds safety limit")
    return rows


def _orphan_repost_signature(rows):
    return tuple(sorted((row["name"], json.dumps(dict(row), default=str, sort_keys=True))
                        for row in rows))


def _prep_aging_repost_scope(company, pending=None):
    """Hold reachable (item, warehouse) ledgers, not historical co-batched items.

    Seed transaction jobs from their SLEs, including cancelled originals.
    For valuation propagation follow forward, uncancelled SLEs and their
    explicit dependencies. A whole posting day is included to err on the safe
    side for same-time rows. The absence of a verified scope never clears a job.
    """
    if pending is None:
        pending = _orphan_pending_repost_rows(company)
    earliest, scanned, notes = {}, {}, []
    detail_pairs, shared_seen, transfer_children = {}, set(), {}
    pair_fields = ["item_code", "warehouse", "posting_date"]
    queries, ledger_rows = 0, 0

    def read_ledger(filters, fields):
        nonlocal queries, ledger_rows
        queries += 1
        if queries > 2000 or ledger_rows > 200000:
            raise ValueError("Repost dependency query safety limit reached")
        rows = frappe.get_all("Stock Ledger Entry", filters={"company": company, **filters},
                              fields=fields, limit_page_length=50001)
        ledger_rows += len(rows)
        if len(rows) > 50000 or ledger_rows > 200000:
            raise ValueError("Repost dependency ledger exceeds safety limit")
        return rows

    def add(row):
        item, warehouse = row.get("item_code"), row.get("warehouse")
        if not item or not warehouse:
            raise ValueError("Repost ledger has no item or warehouse identity")
        raw_date = str(row.get("posting_date") or "")
        try:
            day = datetime.strptime(raw_date, "%Y-%m-%d").date().isoformat()
        except ValueError:
            raise ValueError("Repost ledger has no valid posting date") from None
        key = str(item), str(warehouse)
        earliest[key] = min(day, earliest.get(key, day))
        if len(earliest) > 5000:
            raise ValueError("Repost dependency scope exceeds safety limit")
        return key

    for job in pending:
        name = job["name"]
        if job.get("company") != company or job.get("docstatus") == 2:
            raise ValueError("Invalid repost discovery scope: " + name)
        if job.get("recreate_stock_ledgers"):
            raise ValueError("Cannot prove dependency scope while ledger recreation is pending: " + name)
        # v15.81.3 can store dynamically discovered item/warehouse roots in a
        # private checkpoint rather than the inline list. Newer v15 has other
        # resume shapes. Never infer a complete hold set from the starting
        # document or current ledger when native progress cannot be verified.
        if (job.get("status") != "Queued" or job.get("reposting_data_file")
                or str(job.get("current_index") or 0) != "0"):
            raise ValueError("Valuation repost is running, failed, or has saved progress; orphan scope withheld until resolved: " + name)
        seeds = []
        if job.get("based_on") == "Item and Warehouse":
            seeds.append(job)
        elif job.get("based_on") == "Transaction":
            voucher_type, voucher_no = job.get("voucher_type"), job.get("voucher_no")
            if not voucher_type or not voucher_no:
                raise ValueError("Missing transaction identity for repost " + name)
            seeds.extend(read_ledger({"voucher_type": voucher_type, "voucher_no": voucher_no}, pair_fields))
        else:
            raise ValueError("Unknown valuation repost mode: " + name)
        # ERPNext can merge multiple roots into the surviving job. Do not rely
        # on one nominal item after another queue row was marked Skipped.
        stored = job.get("items_to_be_repost")
        if stored:
            if isinstance(stored, str):
                if len(stored) > 4_000_000:
                    raise ValueError("Merged repost scope exceeds safety limit: " + name)
                stored = json.loads(stored)
            if not isinstance(stored, list) or len(stored) > 5000 or any(
                    not isinstance(row, dict) for row in stored):
                raise ValueError("Invalid merged repost scope: " + name)
            seeds.extend(stored)
        if not seeds:
            raise ValueError("Cannot establish affected item/warehouse for repost " + name)
        roots = sorted({add(row) for row in seeds})
        shown = ", ".join("{0}@{1}".format(*key) for key in roots[:12])
        if len(roots) > 12:
            shown += " (+{0} more)".format(len(roots) - 12)
        notes.append("{0} (status {1}); seed ledgers: {2}".format(name, job.get("status"), shown))

    while True:
        frontier = [(day, item, wh) for (item, wh), day in earliest.items()
                    if (item, wh) not in scanned or day < scanned[(item, wh)]]
        if not frontier:
            break
        day, item, warehouse = min(frontier)
        scanned[item, warehouse] = day
        rows = read_ledger({"item_code": item, "warehouse": warehouse,
                           "posting_date": [">=", day], "is_cancelled": 0},
                          ["voucher_type", "voucher_no", "dependant_sle_voucher_detail_no", "actual_qty"])
        for row in rows:
            kind, voucher = row.get("voucher_type"), row.get("voucher_no")
            if not kind or not voucher:
                raise ValueError("Repost dependency ledger has no voucher identity")
            detail = row.get("dependant_sle_voucher_detail_no")
            if detail and detail not in detail_pairs:
                # Older v15 may follow a same-detail row even when that row has
                # a dependency of its own, so do not exclude chained links.
                links = read_ledger({"voucher_detail_no": detail, "is_cancelled": 0}, pair_fields)
                detail_pairs[detail] = {add(linked) for linked in links}
            shares_cost = kind in ("Stock Entry", "Subcontracting Receipt",
                                   "Purchase Receipt", "Purchase Invoice", "Asset Capitalization")
            if not shares_cost or (kind, voucher) in shared_seen:
                continue
            qty = _prep_aging_number(row.get("actual_qty"))
            if qty >= 0 and not (kind == "Subcontracting Receipt" and detail):
                continue
            if kind == "Stock Entry" and detail:
                if voucher not in transfer_children:
                    try:
                        entry = frappe.get_doc("Stock Entry", voucher)
                    except Exception as exc:
                        if _reconciliation_audit_transaction_fatal(exc):
                            raise
                        transfer_children[voucher] = {}
                    else:
                        children = entry.get("items") or []
                        independent = (entry.get("company") == company
                            and entry.get("docstatus") == 1 and entry.get("purpose") == "Material Transfer"
                            and not entry.get("additional_costs") and children
                            and all(child.get("name") and child.get("item_code") and
                                    child.get("s_warehouse") and child.get("t_warehouse") for child in children))
                        transfer_children[voucher] = ({child.get("name"): child for child in children}
                                                      if independent else {})
                child = transfer_children[voucher].get(detail)
                if (child and child.get("item_code") == item and child.get("s_warehouse") == warehouse
                        and (item, child.get("t_warehouse")) in detail_pairs[detail]):
                    continue  # standard, same-item transfer with no pooled cost
            # Manufacture, repack and shared/uncertain costing may propagate
            # to several positive outputs; a reconciliation never fans out.
            shared_seen.add((kind, voucher))
            for linked in read_ledger({"voucher_type": kind, "voucher_no": voucher,
                                       "actual_qty": [">", 0], "is_cancelled": 0}, pair_fields):
                add(linked)
    return set(earliest), notes


def _orphan_report_pages(header, lines, max_bytes=48000):
    prefix = "\n".join(header) + "\n"
    # Ten digits per counter is well beyond any practical report; reserve that
    # full overhead before splitting rather than guessing the final page count.
    budget = max_bytes - len(prefix.encode("utf-8")) - len("Part 0000000000 of 0000000000\n".encode("utf-8"))
    if budget < 4:
        raise ValueError("Orphan report header exceeds safe log size")
    body = "\n".join(lines).encode("utf-8")
    pages = []
    while body:
        end = min(len(body), budget)
        try:
            body[:end].decode("utf-8")
        except UnicodeDecodeError as exc:
            end = exc.start  # only the trailing code point can be incomplete
        if end < len(body):
            newline = body.rfind(b"\n", 0, end)
            if newline >= 0:
                end = newline + 1
        pages.append(body[:end].decode("utf-8"))
        body = body[end:]
    pages = pages or [""]
    if len(pages) >= 10000000000:
        raise ValueError("Orphan report exceeds page-count safety limit")
    return [prefix + "Part {0} of {1}\n".format(i, len(pages)) + payload
            for i, payload in enumerate(pages, 1)]


def _report_suspected_orphaned_prep(settings, cleanup_lines=None):
    """Read-only diagnostic; isolate item failures, never manufacture missing ages."""
    report = {"warehouse": None, "candidates": [], "unavailable": [], "errors": [],
              "items_checked": 0, "items_considered": 0, "repost_notes": []}
    try:
        # Set before any guard so a blocked/partial scan still has its timestamp.
        observed_at = frappe.utils.now_datetime()
        report["observed_at"] = str(observed_at)
        warehouse = settings.custom_amazon_fba_staging_area
        report["warehouse"] = warehouse
        if not warehouse:
            raise ValueError("No configured Prep warehouse")
        company = frappe.db.get_value("Warehouse", warehouse, "company")
        if not company or company != settings.company:
            raise ValueError("Prep warehouse company does not match sync company")
        affected, report["repost_notes"] = _prep_aging_repost_scope(company)
        bins = frappe.get_all("Bin", filters={"warehouse": warehouse, "actual_qty": [">", 0]},
                             fields=["item_code", "actual_qty"], limit_page_length=0)
        quantities, invalid = {}, {}
        for row in bins:
            item = row.get("item_code")
            if not item:
                report["errors"].append("Bin without item identity; that row could not be inspected")
                continue
            try:
                if item in quantities or item in invalid:
                    raise ValueError("Duplicate item Bin rows")
                quantities[item] = _prep_aging_number(row["actual_qty"])
            except Exception as exc:
                quantities.pop(item, None)
                invalid[item] = str(exc)
        report["unavailable"].extend({"item_code": item, "reason": reason}
                                     for item, reason in sorted(invalid.items()))
        report["items_considered"] = len(quantities) + len(invalid)
        reconciliation_cache = {}
        fields = ["name", "item_code", "warehouse", "company", "posting_date",
                  "posting_time", "creation", "actual_qty", "qty_after_transaction",
                  "voucher_type", "voucher_no", "is_cancelled", "docstatus"]
        for item in sorted(quantities):
            try:
                if (item, warehouse) in affected:
                    raise ValueError("Pending/non-completed valuation repost may affect this item; "
                                     "see repost scope notes")
                # Per-item bounded reads: one malformed or oversized history must
                # not prevent unrelated items from being inspected.
                rows = frappe.get_all("Stock Ledger Entry", filters={
                    "warehouse": warehouse, "company": company, "item_code": item,
                    "is_cancelled": 0, "docstatus": 1}, fields=fields,
                    order_by="posting_date asc, posting_time asc, creation asc, name asc",
                    limit_page_length=PREP_AGING_MAX_LEDGER_ROWS + 1)
                if len(rows) > PREP_AGING_MAX_LEDGER_ROWS:
                    raise ValueError("Item ledger exceeds safety limit; age not inferred")
                for row in rows:
                    if (row.get("item_code") != item or row.get("warehouse") != warehouse
                            or row.get("company") != company):
                        raise ValueError("Unexpected ledger scope")
                    if row.get("voucher_type") == "Stock Reconciliation":
                        voucher = row.get("voucher_no")
                        if voucher not in reconciliation_cache:
                            try:
                                verified = _verified_reconciliation_movements([voucher], [warehouse], company)
                                reconciliation_cache[voucher] = ({r["name"]: r["actual_qty"] for r in verified}, None)
                            except Exception as exc:
                                reconciliation_cache[voucher] = ({}, str(exc))
                        movements, error = reconciliation_cache[voucher]
                        if error or row["name"] not in movements:
                            raise ValueError("Unverified reconciliation: " + str(error or row["name"]))
                        row["_verified_reconciliation_delta"] = movements[row["name"]]
                fresh = _prep_aging_number(_read_bin_actual_qty(item, warehouse))
                if abs(fresh - quantities[item]) > INBOUND_DEBT_QTY_TOLERANCE:
                    raise ValueError("Bin changed during aging scan")
                result = _prep_aging_reconstruct(rows, fresh, observed_at)
                report["items_checked"] += 1
                if result["old_qty"] > INBOUND_DEBT_QTY_TOLERANCE:
                    result["item_code"] = item
                    report["candidates"].append(result)
            except Exception as exc:
                report["unavailable"].append({"item_code": item, "reason": str(exc)})
        # Recheck pending scope before publishing ages. A newly appearing or
        # expanded job invalidates only its now-known impacted candidates.
        after_affected, after_notes = _prep_aging_repost_scope(company)
        newly_affected = after_affected - affected
        if newly_affected:
            report["candidates"] = [r for r in report["candidates"] if (r["item_code"], warehouse) not in newly_affected]
            unavailable = {r["item_code"] for r in report["unavailable"]}
            for item in sorted({i for i, w in newly_affected if w == warehouse and i in quantities} - unavailable):
                report["unavailable"].append({"item_code": item, "reason": "Valuation repost scope changed during scan"})
                report["items_checked"] -= 1
        report["repost_notes"] = sorted(set(report["repost_notes"] + after_notes))
    except Exception as exc:
        # A global failure must not leave earlier candidates presented as verified.
        report["candidates"] = []
        report["items_checked"] = 0
        report["errors"].append(str(exc))
    try:
        if not _SYNC_FULL_REPORT.get():
            failures = ["AGE UNAVAILABLE {item_code}: {reason}".format(**row)
                        for row in report["unavailable"]]
            failures.extend("SCAN ERROR: " + error for error in report["errors"])
            if failures:
                if _SYNC_ERROR_SECTIONS.get() is not None:
                    _sync_error_section("\n".join(failures), PREP_ORPHAN_LOG_TITLE)
                else:
                    for message in _orphan_report_pages([PREP_ORPHAN_LOG_TITLE], failures):
                        _sync_error_section(message, PREP_ORPHAN_LOG_TITLE)
        elif report["candidates"] or report["unavailable"] or report["errors"] or cleanup_lines:
            header = [PREP_ORPHAN_LOG_TITLE, "Combined orphan aging and transit-warehouse cleanup report",
                "Aging below observes balances AFTER any cleanup reported in this entry.",
                "Warehouse: " + str(report["warehouse"]),
                "Observation time (ERP site timezone): " + str(report.get("observed_at", "unavailable")),
                "FIFO estimate from submitted, non-cancelled ERP Stock Ledger Entries; quantities are stock-UOM units.",
                "Strictly older than 14 elapsed days; new receipts do not reset older stock.",
                "Opening/reconciliation additions use their posting date as the earliest evidenced residence date.",
                "Suspected only: verify physical stock and shipment history before correcting.",
                "The 14-day aging diagnostic is read-only. The separate 21-day cleanup section records active changes or preview outcomes.",
                "Items considered: {0}; ages resolved: {1}; unavailable: {2}".format(
                    report["items_considered"], report["items_checked"], len(report["unavailable"]))]
            lines = ["=== 21-DAY TRANSIT CLEANUP ==="] + list(cleanup_lines or
                ["NOT RUN: cleanup was not reached in this sync run."])
            lines += ["=== 14-DAY PREP AGING (READ ONLY) ==="]
            lines += ["REPOST SCOPE: " + note for note in report["repost_notes"]]
            for item in report["candidates"]:
                oldest = min(lot["received_at"] for lot in item["old_lots"])
                lines.append("ITEM {0}: current Prep={1:g}; quantity over 14 days={2:g}; oldest remaining receipt={3}".format(
                    item["item_code"], item["current_qty"], item["old_qty"], oldest))
                for lot in item["old_lots"]:
                    lines.append("  {qty:g} units since {received_at}; {voucher_type} {voucher_no}; SLE {ledger_entry}".format(**lot))
            for item in report["unavailable"]:
                lines.append("AGE UNAVAILABLE {item_code}: {reason}".format(**item))
            lines.extend("SCAN ERROR: " + error for error in report["errors"])
            # Include headers in the byte budget and split oversized individual
            # lines without losing characters or cutting a UTF-8 code point.
            if _SYNC_ERROR_SECTIONS.get() is not None:
                _sync_error_section("\n".join(header + lines), PREP_ORPHAN_LOG_TITLE)
            else:
                for message in _orphan_report_pages(header, lines):
                    _sync_error_section(message, PREP_ORPHAN_LOG_TITLE)
    except Exception as exc:
        report["errors"].append("Could not publish Prep aging log: " + str(exc))
    return report


# Receipt-age cleanup is independent of Amazon debt. DEBUG=True previews only;
# DEBUG=False enables eligible cleanup. Neither mode creates reconciliation drafts.
ORPHAN_CLEANUP_AGE_DAYS = 21
ORPHAN_CLEANUP_LOG_TITLE = "Orphaned Transit Warehouse Inventory Cleanup"
ORPHAN_CLEANUP_MARKER = "AMAZON_ORPHAN_RECEIPT_CLEANUP_V1:"
ORPHAN_CLEANUP_BATCH_MARKER = "AMAZON_ORPHAN_RECEIPT_CLEANUP_V2:"
ORPHAN_CLEANUP_BATCH_EVIDENCE_MAX_BYTES = 50000
_ORPHAN_CLEANUP_MARKERS = (ORPHAN_CLEANUP_MARKER, ORPHAN_CLEANUP_BATCH_MARKER)


def _orphan_cleanup_document(doc):
    """Recognize old remarks and durable linked evidence; lookup failures propagate.

    Keep the linked cleanup Comment: manually deleting that audit evidence
    removes the durable cleanup identity when no legacy remarks marker exists.
    Do not turn an unavailable Comment lookup into False: that could let debt
    discovery consume a cleanup adjustment as an unrelated manual repayment.
    """
    if str(doc.get("remarks") or "").startswith(_ORPHAN_CLEANUP_MARKERS):
        return True
    if not doc.get("name"):
        return False
    comments = frappe.get_all("Comment", filters={
        "reference_doctype": "Stock Reconciliation", "reference_name": doc.name,
        "comment_type": "Comment"}, fields=["name", "content"], limit_page_length=0)
    return any(str(row.get("content") or "").startswith(_ORPHAN_CLEANUP_MARKERS)
               for row in comments)


def _orphan_cleanup_evidence_content(evidence, batch=False):
    # ASCII payload avoids rich-text/HTML interpretation of receipt identifiers.
    payload = json.dumps(evidence, default=str, sort_keys=True,
                         separators=(",", ":") if batch else None).encode("utf-8")
    # V1 is base64(JSON); V2 is base64(gzip(JSON)) and contains all rows.
    if batch:
        payload = gzip.compress(payload, mtime=0)
    marker = ORPHAN_CLEANUP_BATCH_MARKER if batch else ORPHAN_CLEANUP_MARKER
    content = marker + base64.b64encode(payload).decode("ascii")
    if batch and len(content.encode("utf-8")) > ORPHAN_CLEANUP_BATCH_EVIDENCE_MAX_BYTES:
        raise ValueError("Combined receipt evidence exceeds the 50,000-byte safety limit; batch withheld")
    return content


def _orphan_cleanup_attach_evidence(document, evidence, batch=False):
    """Insert evidence in the SAME uncommitted transaction as the adjustment."""
    content = _orphan_cleanup_evidence_content(evidence, batch=batch)
    comment = frappe.get_doc({"doctype": "Comment", "comment_type": "Comment",
        "reference_doctype": "Stock Reconciliation", "reference_name": document.name,
        "content": content})
    comment.insert(ignore_permissions=True)
    _orphan_cleanup_verify_evidence(document, comment.name, content)
    return comment.name, content


def _orphan_cleanup_verify_evidence(document, comment_name, content):
    saved = frappe.get_doc("Comment", comment_name)
    if (saved.get("reference_doctype") != "Stock Reconciliation"
            or saved.get("reference_name") != document.name
            or saved.get("comment_type") != "Comment"
            or saved.get("content") != content
            or not _orphan_cleanup_document(document)):
        raise ValueError("Durable cleanup evidence could not be verified")


def _orphan_cleanup_lots(result, observed_at):
    now = _prep_aging_utc(observed_at)
    old = [dict(lot) for lot in result["lots"]
           if now - _prep_aging_utc(lot["received_at"], latest=True)
           > timedelta(days=ORPHAN_CLEANUP_AGE_DAYS)]
    quantity = sum(lot["qty"] for lot in old)
    target = result["current_qty"] - quantity
    if target < -INBOUND_DEBT_QTY_TOLERANCE:
        raise ValueError("Expired receipt quantities exceed current balance")
    return old, quantity, max(target, 0.0)


def _orphan_cleanup_snapshot(item, warehouse, company, observed_at):
    # Current locking reads, not a repeatable-read snapshot from before the sync.
    # Lock Bin before ledger replay; concurrent stock writes must update this Bin.
    bins = frappe.db.sql("""SELECT name, actual_qty, valuation_rate FROM `tabBin`
        WHERE item_code=%s AND warehouse=%s FOR UPDATE""", (item, warehouse), as_dict=True)
    if len(bins) != 1:
        raise ValueError("Expected exactly one source Bin")
    current = _prep_aging_number(bins[0].actual_qty)
    rows = frappe.db.sql("""SELECT name, item_code, warehouse, company, posting_date,
        posting_time, creation, actual_qty, qty_after_transaction, voucher_type,
        voucher_no, is_cancelled, docstatus, serial_no, batch_no, serial_and_batch_bundle
        FROM `tabStock Ledger Entry` WHERE item_code=%s AND warehouse=%s AND company=%s
        AND is_cancelled=0 AND docstatus=1
        ORDER BY posting_date, posting_time, creation, name LIMIT %s FOR UPDATE""",
        (item, warehouse, company, PREP_AGING_MAX_LEDGER_ROWS + 1), as_dict=True)
    if len(rows) > PREP_AGING_MAX_LEDGER_ROWS:
        raise ValueError("Item ledger exceeds cleanup safety limit")
    verified = {}
    for row in rows:
        if any(row.get(k) for k in ("serial_no", "batch_no", "serial_and_batch_bundle")):
            raise ValueError("Serial/batch history requires manual review")
        if row.voucher_type == "Stock Reconciliation":
            if row.voucher_no not in verified:
                verified[row.voucher_no] = {r["name"]: r["actual_qty"] for r in
                    _verified_reconciliation_movements([row.voucher_no], [warehouse], company)}
            if row.name not in verified[row.voucher_no]:
                raise ValueError("Unverified reconciliation ledger movement")
            row["_verified_reconciliation_delta"] = verified[row.voucher_no][row.name]
    result = _prep_aging_reconstruct(rows, current, observed_at)
    result["valuation_rate"] = _prep_aging_number(bins[0].valuation_rate)
    result["fingerprint"] = json.dumps([dict(row) for row in rows], sort_keys=True, default=str)
    return result


class _OrphanOutsideCleanupScope(ValueError):
    """Known exclusion, not a failed stock read or cleanup write."""


def _orphan_cleanup_item(item, warehouse, require_asin, company):
    rows = frappe.db.sql("""SELECT name, is_stock_item, has_serial_no, has_batch_no,
        custom_asin, disabled, end_of_life, docstatus
        FROM `tabItem` WHERE name=%s FOR UPDATE""", (item,), as_dict=True)
    if len(rows) != 1 or not rows[0].is_stock_item:
        raise ValueError("Missing or non-stock Item")
    row = rows[0]
    if row.disabled or row.docstatus == 2 or (row.end_of_life
            and str(row.end_of_life)[:10] < str(frappe.utils.now_datetime().date())):
        raise _OrphanOutsideCleanupScope("Disabled, cancelled or end-of-life Item requires manual review")
    if row.has_serial_no or row.has_batch_no:
        raise _OrphanOutsideCleanupScope("Serial/batch stock requires manual review")
    if require_asin and not re.fullmatch(r"[A-Z0-9]{10}", str(row.custom_asin or "").strip()):
        raise _OrphanOutsideCleanupScope("Finished Goods requires one valid ASIN")
    if frappe.db.get_value("Warehouse", warehouse, "company") != company:
        raise ValueError("Cleanup warehouse company changed")
    return row


def _process_orphan_cleanup(settings, diagnostics):
    """Publish at most one reconciliation after independent row safety checks.

    Normal evidenced transfers and debt run first. Only expired FIFO residuals
    are written down; no credit to another warehouse and no debt allocation.
    """
    preview = bool(DEBUG)
    lines = ["Mode: " + ("PREVIEW ONLY; no inventory changes" if preview else "ACTIVE"),
        "Strictly older than 21 elapsed days; each remaining receipt has its own FIFO age.",
        "Normal transfers and debt correction run first. Younger receipt dates are preserved."]
    failures = []

    def record_failure(message):
        lines.append(message)
        failures.append(message)

    lock = None
    acquired = False
    transaction_open = False
    document = None
    commit_attempted = False
    committed = False
    try:
        if diagnostics is None or diagnostics.get("unverified_draft_scope_unknown"):
            raise ValueError("Prior inventory impact cannot be bounded")
        debt = diagnostics.get("historical_debt") or {}
        if debt.get("status") != "completed":
            raise ValueError("Historical debt phase did not complete cleanly; cleanup withheld")
        comment_meta = frappe.get_meta("Comment")
        if not all(comment_meta.has_field(field) for field in
                   ("comment_type", "reference_doctype", "reference_name", "content")):
            raise ValueError("Durable cleanup identification requires standard linked Comment fields")
        prep = settings.custom_amazon_fba_staging_area
        company = settings.company
        warehouses = [(prep, False), (FINISHED_GOODS_WAREHOUSE, True)]
        if not prep or prep == FINISHED_GOODS_WAREHOUSE:
            raise ValueError("Prep and Finished Goods must be distinct configured warehouses")
        if any(w in (settings.afn_warehouse, settings.custom_amazon_inbound_warehouse,
                      MAIN_TO_PREP_SOURCE_WAREHOUSE) for w, _ in warehouses):
            raise ValueError("Cleanup warehouse overlaps a protected destination/source")
        cache = frappe.cache
        if callable(cache) and not hasattr(cache, "lock"):
            cache = cache()
        lock = cache.lock(INBOUND_DEBT_LOCK_KEY,
            timeout=INBOUND_DEBT_LOCK_TIMEOUT_SECONDS, blocking_timeout=0)
        acquired = bool(lock.acquire(blocking=False))
        if not acquired:
            raise ValueError("Another source cleanup owns the lock")

        # Close the previous phase's read transaction before locking both bins
        # and histories. Hold locks until the one batch finishes or rolls back.
        frappe.db.commit()
        transaction_open = True
        candidates = []
        for warehouse, require_asin in warehouses:
            if frappe.db.get_value("Warehouse", warehouse, "company") != company:
                record_failure("SKIPPED WAREHOUSE {0}: company mismatch/missing".format(warehouse))
                continue
            bins = frappe.get_all("Bin", filters={"warehouse": warehouse, "actual_qty": [">", 0]},
                fields=["item_code"], limit_page_length=0)
            candidates.extend((item, warehouse, require_asin)
                for item in {r.get("item_code") for r in bins if r.get("item_code")})

        skipped_sync_items = {state.get("item_code")
            for state in (diagnostics.get("items") or {}).values() if state.get("skipped")}
        if candidates:
            initial_reposts = _orphan_pending_repost_rows(company)
            affected, _ = _prep_aging_repost_scope(company, initial_reposts)
        planned = []
        tolerance = INBOUND_DEBT_QTY_TOLERANCE
        for item, warehouse, require_asin in sorted(candidates):
            if not lock.owned():
                raise RuntimeError("Cleanup lock ownership lost")
            point = "amazon_orphan_row_" + uuid.uuid4().hex
            frappe.db.savepoint(point)
            try:
                meta = _orphan_cleanup_item(item, warehouse, require_asin, company)
                if _transition_item_blocked(diagnostics, item, meta.custom_asin):
                    raise ValueError("Item has unresolved transition/draft evidence")
                if item in skipped_sync_items:
                    raise ValueError("Ordinary sync skipped this item's quantity verification")
                if (item, warehouse) in affected:
                    raise ValueError("Pending valuation repost affects this item/warehouse")
                observed = frappe.utils.now_datetime()
                before = _orphan_cleanup_snapshot(item, warehouse, company, observed)
                old, quantity, target = _orphan_cleanup_lots(before, observed)
                if quantity <= tolerance:
                    continue
                evidence = {"item_code": item, "warehouse": warehouse, "observed_at": str(observed),
                    "before": before["current_qty"], "removed": quantity, "after": target,
                    "lots": old}
                if len(json.dumps(evidence, default=str, sort_keys=True).encode("utf-8")) > 32000:
                    raise ValueError("Receipt evidence exceeds cleanup document/log safety limit")
                if not preview:
                    if before["valuation_rate"] < 0 or (target > 0 and before["valuation_rate"] == 0):
                        raise ValueError("Source valuation is not usable for the cleanup target")
                    fresh = _orphan_cleanup_snapshot(item, warehouse, company, observed)
                    if (fresh["fingerprint"] != before["fingerprint"]
                            or fresh["current_qty"] != before["current_qty"]
                            or fresh["valuation_rate"] != before["valuation_rate"]):
                        raise ValueError("Source changed during cleanup preparation")
                    _orphan_cleanup_item(item, warehouse, require_asin, company)
                planned.append((evidence, before))
            except Exception as exc:
                if _reconciliation_audit_transaction_fatal(exc):
                    raise
                try:
                    frappe.db.rollback(save_point=point)
                except Exception as rollback_exc:
                    raise RuntimeError("Cleanup row rollback failed; batch withheld") from rollback_exc
                if isinstance(exc, _OrphanOutsideCleanupScope):
                    lines.append(f"SKIPPED {item}@{warehouse}: ValueError: {exc}")
                else:
                    record_failure(f"SKIPPED {item}@{warehouse}: {_concise_inventory_exception(exc)}")

        if not lock.owned():
            raise RuntimeError("Cleanup lock ownership lost")
        if not planned or preview:
            frappe.db.rollback()
            transaction_open = False
            if preview:
                lines.extend("WOULD REMOVE " + json.dumps(e, default=str, sort_keys=True)
                             for e, _ in planned)
            return lines

        # A current read (not the earlier repeatable-read snapshot) must agree
        # before writing. If queue roots changed mid-run, retry with fresh
        # dependency evidence rather than clearing an unverified candidate.
        current_reposts = _orphan_pending_repost_rows(company, lock=True)
        if _orphan_repost_signature(current_reposts) != _orphan_repost_signature(initial_reposts):
            raise ValueError("Valuation repost queue changed during cleanup; will retry next sync")
        if not lock.owned():
            raise RuntimeError("Cleanup lock ownership lost before posting")

        evidence_rows = [evidence for evidence, _ in planned]
        rows = [{"item_code": e["item_code"], "warehouse": e["warehouse"], "qty": e["after"],
                 "valuation_rate": before["valuation_rate"]} for e, before in planned]
        expected = {(e["item_code"], e["warehouse"]): (e, before) for e, before in planned}
        if len(expected) != len(rows):
            raise ValueError("Duplicate cleanup item/warehouse")
        before_map = {key: e["before"] for key, (e, _) in expected.items()}
        # Refuse oversize before insert and never truncate required evidence.
        # The exact linked document name is included and rechecked after insert
        # (still uncommitted). The provisional name conservatively reserves space.
        provisional = {"reconciliation": "X" * 140, "rows": evidence_rows}
        _orphan_cleanup_evidence_content(provisional, batch=True)
        cleanup_reason = (
            "Remove only remaining receipt quantities strictly older than 21 elapsed days; "
            "FIFO residence estimate, not physical batch attribution."
        )
        _orphan_readable_comment_contents(cleanup_reason, evidence_rows)
        posting = frappe.utils.now_datetime()
        document = frappe.get_doc({"doctype": "Stock Reconciliation", "company": company,
            "purpose": "Stock Reconciliation", "posting_date": str(posting.date()),
            "posting_time": str(posting.time()), "set_posting_time": 1,
            "expense_account": settings.custom_amazon_inventory_adjustment_account,
            "items": rows})
        document.insert(ignore_permissions=True)
        _attach_reconciliation_comments(document, cleanup_reason, before_map,
            {"orphan_cleanup_rows": evidence_rows})
        evidence_name, evidence_content = _orphan_cleanup_attach_evidence(document,
            {"reconciliation": document.name, "rows": evidence_rows}, batch=True)
        if not lock.owned():
            raise RuntimeError("Cleanup lock ownership lost before submit")
        document.submit()

        target_warehouses = sorted({warehouse for _, warehouse in expected})
        posted = _verified_reconciliation_movements([document.name], target_warehouses, company)
        children = document.get("items") or []
        child_keys = [(child.item_code, child.warehouse) for child in children]
        posted_keys = [(sle.item_code, sle.warehouse) for sle in posted]
        if (len(child_keys) != len(expected) or set(child_keys) != set(expected)
                or len(posted_keys) != len(expected) or set(posted_keys) != set(expected)):
            raise ValueError("Cleanup reconciliation child/ledger coverage differs from the batch")
        # Check all active ledger rows without restricting warehouses: a custom
        # hook must not generate an additional movement outside this batch.
        all_posted = frappe.get_all("Stock Ledger Entry", filters={"voucher_type": "Stock Reconciliation",
            "voucher_no": document.name, "is_cancelled": 0}, fields=["name", "docstatus"],
            limit_page_length=len(expected) + 1)
        if (len(all_posted) != len(expected)
                or any(int(row.get("docstatus", 0)) != 1 for row in all_posted)
                or {row["name"] for row in all_posted} != {sle.name for sle in posted}):
            raise ValueError("Unexpected or unsubmitted ledger row for cleanup reconciliation")
        for sle in posted:
            item, warehouse = sle.item_code, sle.warehouse
            evidence, before = expected[(item, warehouse)]
            if abs(sle.actual_qty + evidence["removed"]) > tolerance:
                raise ValueError("Cleanup ledger reduction could not be verified: {0}@{1}".format(item, warehouse))
            after = _orphan_cleanup_snapshot(item, warehouse, company, frappe.utils.now_datetime())
            if abs(after["current_qty"] - evidence["after"]) > tolerance:
                raise ValueError("Cleanup Bin reduction could not be verified: {0}@{1}".format(item, warehouse))
            expired_ids = {lot["ledger_entry"] for lot in evidence["lots"]}
            surviving = [lot for lot in before["lots"] if lot["ledger_entry"] not in expired_ids]
            if after["lots"] != surviving:
                raise ValueError("Cleanup would alter younger receipt provenance: {0}@{1}".format(item, warehouse))
        _orphan_cleanup_verify_evidence(document, evidence_name, evidence_content)
        if not lock.owned():
            raise ValueError("Cleanup lock lost before commit")
        commit_attempted = True
        frappe.db.commit()
        committed = True
        transaction_open = False
        lines.extend("REMOVED AND VERIFIED " + json.dumps(dict(e, reconciliation=document.name),
                     default=str, sort_keys=True) for e in evidence_rows)
        _upsert_inventory_document(diagnostics, "Stock Reconciliation", document.name,
            "Remove only receipt quantities older than 21 days from transit warehouses",
            "newly created by orphan cleanup", "submitted, committed, ledger/Bin and younger receipts verified",
            source_warehouses=target_warehouses, movement_quantity=sum(e["removed"] for e in evidence_rows),
            affected_item_count=len({e["item_code"] for e in evidence_rows}),
            reconciliation_metrics=_reconciliation_quantity_metrics(rows, before_map))
    except Exception as exc:
        if transaction_open:
            try:
                frappe.db.rollback()
            except Exception as rollback_exc:
                record_failure("CLEANUP ROLLBACK FAILED: " + _concise_inventory_exception(rollback_exc))
        if committed:
            record_failure("CLEANUP BATCH COMMITTED; REPORT ISSUE: " + _concise_inventory_exception(exc))
        elif commit_attempted:
            record_failure("COMMIT OUTCOME UNCONFIRMED; review document {0}: {1}".format(
                getattr(document, "name", None), _concise_inventory_exception(exc)))
        else:
            record_failure("CLEANUP WITHHELD: " + _concise_inventory_exception(exc))
    finally:
        if acquired:
            try:
                lock.release()
            except Exception as exc:
                record_failure("LOCK RELEASE ERROR: " + _concise_inventory_exception(exc))
        if diagnostics is not None:
            diagnostics["orphan_cleanup_lines"] = lines
        if failures and not _SYNC_FULL_REPORT.get():
            _sync_error_section("\n".join(failures), ORPHAN_CLEANUP_LOG_TITLE)
    return lines


def process_fba_inventory(*, report_date=None):
    with _sync_error_scope():
        return _process_fba_inventory(report_date=report_date)


def _process_fba_inventory(*, report_date=None):
    settings = None
    temporary_log_inputs = None
    inbound_flow_diagnostics = None
    transition_window = None
    fc_transfer_window = None
    try:  # ADDED: High-level wrap for entire function
        repo = AmazonRepository("q3opu7c5ac")
        settings = repo.amz_setting
        # Read on every run from the settings record already loaded by Sync.
        # This checkbox never changes DEBUG or authorizes any inventory writes.
        _SYNC_FULL_REPORT.set(getattr(settings, "fba_inventory_full_error_report", 0) in (1, "1"))
        if DEBUG: print("[DEBUG] Starting FBA inventory sync...")

        marketplace_ids = parse_marketplaces(settings.custom_marketplace)
        if DEBUG: print(f"[DEBUG] Fetching for marketplaces: {marketplace_ids}")

        # Discover, strictly select, download, and parse both daily reports first.
        today_source, yesterday_source, report_candidates = (
            _load_daily_manage_inventory_sources(settings, report_date=report_date)
        )

        # Gather LIVE data after report discovery. Do not abort if the live pull
        # is unavailable; report-only Mode 1 and per-ASIN Mode 4 must still run.
        summaries = []
        summaries_by_marketplace = {}
        # Capture before fetching, so a slower earlier pull cannot overwrite a
        # newer observation saved by a concurrent run.
        live_observed_at = datetime.now(timezone.utc)
        live_global_error = None
        try:
            for mkt_id in dict.fromkeys(marketplace_ids):
                summaries_by_marketplace[mkt_id] = []
                if DEBUG: print(f"[DEBUG] Querying marketplace: {mkt_id}")
                base_qs = {
                    "granularityType": "Marketplace",
                    "granularityId": mkt_id,
                    "marketplaceIds": mkt_id,
                    "details": "true",
                }
                next_token = None
                page = 1
                while True:
                    qs = dict(base_qs)
                    if next_token:
                        qs["nextToken"] = next_token
                    if DEBUG: print(f"[DEBUG] Fetching page {page} for {mkt_id}...")
                    resp = _sp_get(
                        "/fba/inventory/v1/summaries",
                        qs,
                        settings,
                        return_full=True,
                    )
                    page_summaries = resp.get("payload", {}).get(
                        "inventorySummaries", []
                    )
                    summaries.extend(page_summaries)
                    summaries_by_marketplace[mkt_id].extend(page_summaries)
                    if DEBUG:
                        print(
                            f"[DEBUG] Fetched {len(page_summaries)} summaries "
                            f"from page {page} for {mkt_id}"
                        )
                    next_token = resp.get("pagination", {}).get("nextToken")
                    if not next_token:
                        break
                    time.sleep(1)
                    page += 1
                time.sleep(2)
        except Exception as exc:
            live_global_error = (
                f"LIVE Inventory Summaries API unavailable/incomplete "
                f"({type(exc).__name__}: {exc})"
            )
            summaries = []
            _sync_error_section(
                f"{live_global_error}\n\n{frappe.get_traceback()}",
                "FBA Inventory Summaries Protection Error",
            )

        live_snapshots, live_invalid_asins = _build_live_api_snapshots(summaries)
        if DEBUG:
            print(
                f"[DEBUG] LIVE snapshots={len(live_snapshots)}, "
                f"invalid={len(live_invalid_asins)}, global_error={live_global_error}"
            )

        wh = settings.afn_warehouse
        inbound_wh = settings.custom_amazon_inbound_warehouse
        current_main_by_asin = _current_erp_qty_by_asin(wh)
        current_inbound_by_asin = _current_erp_qty_by_asin(inbound_wh)

        (
            asin_fulfillable,
            final_inbound_by_asin,
            mode_by_asin,
            degradation_lines,
        ) = _build_protected_inventory_targets(
            today_source,
            yesterday_source,
            live_snapshots,
            live_invalid_asins,
            live_global_error,
            current_main_by_asin,
            current_inbound_by_asin,
        )

        _log_daily_report_errors(
            today_source, yesterday_source, report_candidates, mode_by_asin
        )
        _log_degraded_asins(degradation_lines)
        try:
            inbound_flow_diagnostics = _new_inbound_flow_diagnostics(
                final_inbound_by_asin, settings
            )
        except Exception as exc:
            # Diagnostic initialization failures must not stop inventory.
            inbound_flow_diagnostics = None
            if not _SYNC_FULL_REPORT.get():
                _sync_error_section(_concise_inventory_exception(exc),
                                    "FBA Inventory Diagnostics Initialization Error")
        # Diagnostic-only: never add future supply to targets or transition lots.
        if _SYNC_FULL_REPORT.get():
            try:
                future_supply_lines = _reserved_future_supply_diagnostic_lines(summaries, live_global_error)
            except Exception as exc:
                future_supply_lines = ["LIVE RESERVED FUTURE SUPPLY (read-only)",
                    "Diagnostic unavailable: " + _concise_inventory_exception(exc)]
            if inbound_flow_diagnostics is not None:
                inbound_flow_diagnostics["reserved_future_supply_lines"] = future_supply_lines
            else:
                # Do not pass a partially initialized flow to inventory-writing phases.
                _sync_error_section("\n".join(future_supply_lines), "FBA Future Supply Diagnostic")
        temporary_log_inputs = (
            today_source,
            yesterday_source,
            report_candidates,
            live_snapshots,
            live_invalid_asins,
            live_global_error,
            current_main_by_asin,
            current_inbound_by_asin,
            asin_fulfillable,
            final_inbound_by_asin,
            mode_by_asin,
        )

        if DEBUG:
            print(f"[DEBUG] Final main-FBA targets: {asin_fulfillable}")
            print(f"[DEBUG] Final inbound targets: {final_inbound_by_asin}")

        # Report enabled stock Items whose ERP ASIN field contains multiple ASINs.
        # The sync intentionally does not split or reinterpret this bad mapping; it
        # is surfaced for correction so one ERP Item maps to one ASIN.
        multiple_asin_items = _erp_items_with_multiple_asins()
        if multiple_asin_items:
            for issue in multiple_asin_items:
                _record_inventory_trigger(
                    inbound_flow_diagnostics,
                    "24",
                    "An ERP Item contains multiple ASINs where one usable ASIN is required",
                    issue["item_code"],
                )
            multiple_asin_lines = [
                f"Item {issue['item_code']}: custom_asin={issue['custom_asin']!r}; "
                f"detected_asins={', '.join(issue['detected_asins'])}"
                for issue in multiple_asin_items
            ]
            _sync_error_section(
                "ERP Item(s) contain more than one ASIN in custom_asin. "
                "Correct each Item so it contains exactly one ASIN:\n"
                + "\n".join(multiple_asin_lines),
                "ERP Item Has Multiple ASINs",
            )

        # Report Amazon ASINs that cannot be mapped to an enabled ERP Item.
        # Keep this as one consolidated error per sync run so catalog/configuration
        # gaps are visible without flooding the Error Log. Zero/zero targets are
        # inert and are intentionally ignored.
        target_asins = sorted(set(asin_fulfillable) | set(final_inbound_by_asin))
        missing_erp_asins = []
        for asin in target_asins:
            item_code = frappe.db.get_value(
                "Item", {"custom_asin": asin, "disabled": 0}, "name"
            )
            if not item_code:
                main_target = int(asin_fulfillable.get(asin, 0) or 0)
                inbound_target = int(final_inbound_by_asin.get(asin, 0) or 0)
                if main_target == 0 and inbound_target == 0:
                    continue
                missing_erp_asins.append(asin)

        if missing_erp_asins:
            for asin in missing_erp_asins:
                _record_inventory_trigger(
                    inbound_flow_diagnostics,
                    "23",
                    "A positive protected target cannot be applied because no enabled ERP Item exists",
                    asin,
                )
            missing_lines = [
                f"ASIN {asin}: main_target={asin_fulfillable.get(asin, '<none>')}, "
                f"inbound_target={final_inbound_by_asin.get(asin, '<none>')}"
                for asin in missing_erp_asins
            ]
            _sync_error_section(
                "Amazon inventory data contains ASIN(s) with no matching enabled "
                "ERP Item. These ASINs will be skipped and ERP stock will not be "
                "updated for them:\n" + "\n".join(missing_lines),
                "Amazon ASIN Missing From ERP",
            )

        # Hold the local lock through all stock changes and the final CSV save.
        if inbound_flow_diagnostics is None:
            inbound_flow_diagnostics = _new_inbound_flow_diagnostics(final_inbound_by_asin, settings)
        transition_window = _FbaTransitionWindow(settings, inbound_flow_diagnostics)
        if not transition_window.open():
            return  # A concurrent run must not use stale effective targets.
        fc_transfer_window = _FbaFcTransferWindow(settings, inbound_flow_diagnostics)
        if not fc_transfer_window.open():
            return  # Never mutate ERP using missing/corrupt/unlocked FC state.
        fc_transfer_window.prepare(
            asin_fulfillable, final_inbound_by_asin,
            today_source, live_snapshots, live_invalid_asins,
            live_global_error, live_observed_at, current_main_by_asin,
        )
        main_to_prep_evidence = _MainToPrepEvidence(settings, inbound_flow_diagnostics)
        main_to_prep_evidence.observe(summaries, live_global_error, summaries_by_marketplace)
        effective_main_targets, effective_inbound_targets = transition_window.prepare(
            asin_fulfillable, final_inbound_by_asin
        )

        # Read-only comment context from the exact sources already used by this run.
        amazon_comment_context = {}
        for audit_asin in sorted(set(effective_main_targets) | set(effective_inbound_targets)):
            amazon_comment_context[audit_asin] = {
                "asin": audit_asin, "mode": mode_by_asin.get(audit_asin),
                "effective_main_target": effective_main_targets.get(audit_asin),
                "effective_inbound_target": effective_inbound_targets.get(audit_asin),
                "protected_main_before_transition": asin_fulfillable.get(audit_asin),
                "protected_inbound_before_transition": final_inbound_by_asin.get(audit_asin),
                "live_snapshot": live_snapshots.get(audit_asin),
                "live_global_error": live_global_error,
                "live_invalid_reason": live_invalid_asins.get(audit_asin),
                "snapshot_units": "C=core, S=shipped, R=receiving, F=FC transfer; not raw total inventory",
                "live_observation_time": "not retained by snapshot builder",
                "fc_protection_hours": 96, "transition_window_days": TRANSITION_WINDOW_DAYS,
                "report_sources": [
                    {"label": source.get("label"), "available": source.get("available"),
                     "report_metadata": {k: (source.get("report") or {}).get(k) for k in
                         ("reportId", "dataStartTime", "dataEndTime", "createdTime", "processingEndTime")},
                     "snapshot": (source.get("snapshots") or {}).get(audit_asin)}
                    for source in (today_source, yesterday_source)]}

        # All source discovery, mode selection, and target protection is complete.
        # Only now may ERP inventory be mutated.
        company = settings.company
        adjustment_account = settings.custom_amazon_inventory_adjustment_account
        items_list = []
        main_reconciliation_current_quantities = {}
        main_comment_context = {}
        main_reconciliation_purpose = (
            "Set ERP Main FBA quantities to the run's protected Main FBA targets"
        )

        for asin, new_qty in effective_main_targets.items():
            item_code = frappe.db.get_value(
                "Item", {"custom_asin": asin, "disabled": 0}, "name"
            )
            if not item_code:
                if DEBUG: print(f"[DEBUG] No matching item_code found for ASIN: {asin}")
                continue
            if _transition_item_blocked(inbound_flow_diagnostics, item_code, asin):
                continue
            if not frappe.get_value("Item", item_code, "is_stock_item"):
                if DEBUG: print(f"[DEBUG] Skipping non-stock item: {item_code}")
                continue

            try:
                bin_data = frappe.db.get_value(
                    "Bin",
                    {"item_code": item_code, "warehouse": wh},
                    ["actual_qty", "valuation_rate"],
                    as_dict=True,
                ) or {}
            except Exception:
                _record_inventory_trigger(
                    inbound_flow_diagnostics,
                    "25",
                    "A required ERP warehouse quantity could not be read or verified",
                    item_code,
                )
                raise
            current_qty = bin_data.get("actual_qty", 0)
            if DEBUG:
                print(
                    f"[DEBUG] Current qty in Bin: {current_qty} vs "
                    f"New qty: {new_qty} - {item_code}"
                )
            if (int(current_qty) == new_qty or
                    abs(float(current_qty or 0) - new_qty) <= TRANSITION_QTY_TOLERANCE):
                continue

            item_valuation_rate = (
                frappe.get_value("Item", item_code, "valuation_rate") or 0
            )
            items_list.append({
                "item_code": item_code,
                "warehouse": wh,
                "qty": new_qty,
                "valuation_rate": (
                    item_valuation_rate if item_valuation_rate > 0 else 0.01
                ),
            })
            main_comment_context[item_code] = amazon_comment_context.get(asin)
            main_reconciliation_current_quantities[(item_code, wh)] = float(
                current_qty or 0
            )

        # Preserve the existing belt-and-suspenders zero-out guard. Because every
        # currently stocked Amazon ASIN is included in per-ASIN mode selection,
        # source absence alone cannot enter this zero-out path.
        amazon_items_in_wh = frappe.db.sql(
            """
            SELECT i.name as item_code, i.custom_asin as asin,
                   b.actual_qty, b.valuation_rate
            FROM `tabItem` i
            INNER JOIN `tabBin` b ON i.name = b.item_code
            WHERE b.warehouse = %s
              AND i.custom_asin IS NOT NULL
              AND b.actual_qty > 0
              AND i.disabled = 0
              AND i.is_stock_item = 1
            """,
            wh,
            as_dict=True,
        )
        zero_candidates = [
            row for row in amazon_items_in_wh if row.asin not in asin_fulfillable
        ]
        total_stocked = len(amazon_items_in_wh)
        if (
            total_stocked
            and (len(zero_candidates) / total_stocked) > MAX_ZERO_OUT_FRACTION
        ):
            _record_inventory_trigger(
                inbound_flow_diagnostics,
                "45",
                "The Main FBA zero-out guard blocked reconciliation rows",
            )
            _sync_error_section(
                f"Skipping fulfillable zero-out for {wh}: "
                f"{len(zero_candidates)}/{total_stocked} stocked Amazon items "
                f"unreported (> {MAX_ZERO_OUT_FRACTION:.0%}); "
                "treating as partial API pull.",
                "FBA Inventory Zero-Out Guard",
            )
        else:
            for row in zero_candidates:
                if _transition_item_blocked(inbound_flow_diagnostics, row.item_code, row.asin):
                    continue
                item_valuation_rate = (
                    frappe.get_value("Item", row.item_code, "valuation_rate") or 0
                )
                items_list.append({
                    "item_code": row.item_code,
                    "warehouse": wh,
                    "qty": 0,
                    "valuation_rate": (
                        item_valuation_rate if item_valuation_rate > 0 else 0.01
                    ),
                })
                main_reconciliation_current_quantities[(row.item_code, wh)] = (
                    float(row.actual_qty or 0)
                )

        if DEBUG: print(f"[DEBUG] Total items to reconcile: {len(items_list)}")
        if items_list:
            main_sr = None
            main_sr_inserted = False
            main_reconciliation_metrics = _reconciliation_quantity_metrics(
                items_list,
                main_reconciliation_current_quantities,
            )
            try:
                main_sr = frappe.get_doc({
                    "doctype": "Stock Reconciliation",
                    "company": company,
                    "posting_date": frappe.utils.today(),
                    "purpose": "Stock Reconciliation",
                    "expense_account": adjustment_account,
                    "items": items_list,
                })
                comment_savepoint = "amazon_reconciliation_insert_" + uuid.uuid4().hex
                frappe.db.savepoint(comment_savepoint)
                try:
                    main_sr.insert(ignore_permissions=True)
                    main_sr_inserted = True
                    _attach_reconciliation_comments(main_sr, main_reconciliation_purpose,
                        main_reconciliation_current_quantities,
                        {"item_context": main_comment_context,
                         "targets": "Row quantities are effective protected Main targets; guarded unreported rows target zero.",
                         "amazon_timing": "Live snapshot timestamps only where supplied; capture time is not report observation time."})
                except Exception:
                    frappe.db.rollback(save_point=comment_savepoint)
                    main_sr_inserted = False
                    raise
                _upsert_inventory_document(
                    inbound_flow_diagnostics,
                    "Stock Reconciliation",
                    main_sr.name,
                    main_reconciliation_purpose,
                    "newly created by this run",
                    "inserted as draft",
                    source_warehouses=[wh],
                    target_warehouse=wh,
                    movement_quantity=abs(
                        main_reconciliation_metrics["total_increase_qty"]
                    ) + abs(main_reconciliation_metrics["total_decrease_qty"]),
                    affected_item_count=len({
                        row["item_code"] for row in items_list
                    }),
                    reconciliation_metrics=main_reconciliation_metrics,
                )
                if DEBUG:
                    print(f"[DEBUG] Inserted SR: {main_sr.name}")
                    print(
                        f"[DEBUG] DEBUG mode: leaving FBA fulfillable SR "
                        f"{main_sr.name} as DRAFT (not submitted)"
                    )
                    frappe.db.commit()
                    _upsert_inventory_document(
                        inbound_flow_diagnostics,
                        "Stock Reconciliation",
                        main_sr.name,
                        main_reconciliation_purpose,
                        "newly created by this run",
                        "DEBUG draft; not submitted",
                    )
                else:
                    main_sr.submit()
                    frappe.db.commit()
                    _upsert_inventory_document(
                        inbound_flow_diagnostics,
                        "Stock Reconciliation",
                        main_sr.name,
                        main_reconciliation_purpose,
                        "newly created by this run",
                        "submitted",
                    )
            except Exception:
                main_sr_name = getattr(main_sr, "name", None)
                _record_inventory_trigger(
                    inbound_flow_diagnostics,
                    "43",
                    "Main FBA Stock Reconciliation insertion or submission failed",
                    main_sr_name or "<not assigned>",
                )
                _upsert_inventory_document(
                    inbound_flow_diagnostics,
                    "Stock Reconciliation",
                    main_sr_name,
                    main_reconciliation_purpose,
                    "newly created by this run",
                    "submission failed" if main_sr_inserted else "insertion failed",
                    source_warehouses=[wh],
                    target_warehouse=wh,
                    movement_quantity=abs(
                        main_reconciliation_metrics["total_increase_qty"]
                    ) + abs(main_reconciliation_metrics["total_decrease_qty"]),
                    affected_item_count=len({
                        row["item_code"] for row in items_list
                    }),
                    reconciliation_metrics=main_reconciliation_metrics,
                )
                _sync_error_section(
                    frappe.get_traceback(),
                    "Fulfillable Stock Reconciliation Error",
                )
                raise

        process_inbound_inventory(
            effective_inbound_targets,
            settings,
            inbound_flow_diagnostics,
            audit_context=amazon_comment_context,
        )
        _process_historical_inbound_debt(
            settings,
            inbound_flow_diagnostics,
        )
        _process_orphan_cleanup(settings, inbound_flow_diagnostics)

    except Exception as exc:
        _record_inventory_trigger(
            inbound_flow_diagnostics,
            "47",
            "An unhandled inventory-processing exception occurred",
            type(exc).__name__,
        )
        _sync_error_section(frappe.get_traceback(), "FBA Inventory Process Error")
        raise
    finally:
        # Observe persisted ERP balances after the sync/debt phases, including
        # partial-run failures. Age never authorizes a movement or write-off.
        if settings is not None:
            try:
                prep_aging_report = _report_suspected_orphaned_prep(settings,
                    cleanup_lines=(inbound_flow_diagnostics or {}).get("orphan_cleanup_lines")
                    or ["NOT RUN: cleanup was not reached in this sync run."])
                if prep_aging_report.get("errors"):
                    _record_inbound_flow_global_error(inbound_flow_diagnostics,
                        "Prep aging diagnostic incomplete: " + "; ".join(prep_aging_report["errors"]))
            except Exception:
                # A diagnostic must not replace the original sync exception.
                pass
        if fc_transfer_window is not None:
            fc_transfer_window.finish()
        if transition_window is not None:
            transition_window.finish()
        if temporary_log_inputs is not None:
            _log_temporary_consolidated_fallbacks_and_failures(
                *temporary_log_inputs,
                inbound_flow_diagnostics=inbound_flow_diagnostics,
            )

"""Read-only Amazon sale evidence. Inject Sync's authenticated _sp_get.

No missing/error response is a stop. Evidence is source-specific, never a claim
that no other Amazon coupon/deal exists. No state, ERP or Amazon writes.
"""
import hashlib
import inspect
import json
import re
import time
from datetime import datetime, date, time as daytime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo


def _sale_stamp(raw, tz_name, end=False):
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError('Missing schedule date')
    if re.fullmatch(r'\d{4}-\d{2}-\d{2}', raw):
        day = date.fromisoformat(raw)
        if end:
            day += timedelta(days=1)
        return datetime.combine(day, daytime.min, ZoneInfo(tz_name))
    result = datetime.fromisoformat(raw.replace('Z', '+00:00'))
    if result.tzinfo is None or result.utcoffset() is None:
        raise ValueError('Schedule timestamp lacks timezone')
    return result


def _sale_money(raw):
    if isinstance(raw, bool) or not isinstance(raw, (str, int, float, Decimal)):
        raise ValueError('Invalid price')
    try:
        value = Decimal(str(raw))
    except InvalidOperation:
        raise ValueError('Invalid price') from None
    if not value.is_finite() or value <= 0:
        raise ValueError('Price must be finite and positive')
    return value


def _sale_objects(value):
    if not isinstance(value, list) or any(not isinstance(x, dict) for x in value):
        raise ValueError('Expected array of objects')
    return value


def _sale_result(identity, observed_at, status='incomplete', events=None, reason='', source='listing'):
    return dict(identity, source=source, status=status, events=events or [],
                observed_at=observed_at.isoformat(), reason=reason)


def listing_sale_evidence(listing, identity, observed_at, timezone_name='America/Los_Angeles'):
    """Exact identity, explicit schedules only. Raw end dates remain unchanged.

    An expired returned schedule is a stop only for its own source_id. Missing
    schedules are unknown. Date-only end is inclusive; timestamp end exclusive.
    """
    if not isinstance(observed_at, datetime) or observed_at.utcoffset() is None:
        raise ValueError('Observation must be timezone-aware')
    market, sku, asin = (identity[k] for k in ('marketplace', 'sku', 'asin'))
    try:
        if not isinstance(listing, dict) or listing.get('errors') or listing.get('sku') != sku:
            raise ValueError('Missing, errored or mismatched listing')
        summaries = [s for s in _sale_objects(listing.get('summaries')) if s.get('marketplaceId') == market]
        if len(summaries) != 1 or summaries[0].get('asin') != asin:
            raise ValueError('Unconfirmed listing marketplace/ASIN')
        if any(x.get('severity') == 'ERROR' for x in _sale_objects(listing.get('issues', []))):
            raise ValueError('Listing validation errors')
        attrs = listing.get('attributes')
        if not isinstance(attrs, dict) or 'purchasable_offer' not in attrs:
            raise ValueError('Offer attributes missing')
        matching = []
        for offer in _sale_objects(attrs['purchasable_offer']):
            if not isinstance(offer.get('marketplace_id'), str):
                raise ValueError('Offer marketplace missing')
            if offer['marketplace_id'] == market and offer.get('audience', 'ALL') == 'ALL':
                matching.append(offer)
        if len(matching) != 1:
            raise ValueError('Standard offer missing or ambiguous')
        offer = matching[0]
        currency = offer.get('currency')
        if not isinstance(currency, str) or not re.fullmatch('[A-Z]{3}', currency):
            raise ValueError('Currency missing or malformed')
        if 'discounted_price' not in offer:
            raise ValueError('Discount schedule omitted; not stop evidence')
        schedules = []
        for price in _sale_objects(offer['discounted_price']):
            entries = _sale_objects(price.get('schedule'))
            if not entries:
                raise ValueError('Empty schedule wrapper is uncertain')
            schedules.extend(entries)
        bases = []
        if 'our_price' in offer:
            for price in _sale_objects(offer['our_price']):
                entries = _sale_objects(price.get('schedule'))
                if not entries:
                    raise ValueError('Empty normal-price schedule')
                for entry in entries:
                    amount = _sale_money(entry.get('value_with_tax'))
                    start = _sale_stamp(entry['start_at'], timezone_name) if 'start_at' in entry else None
                    end = _sale_stamp(entry['end_at'], timezone_name, True) if 'end_at' in entry else None
                    if start and end and end <= start:
                        raise ValueError('Invalid normal-price interval')
                    if (start is None or start <= observed_at) and (end is None or observed_at < end):
                        bases.append(amount)
            if len(set(bases)) != 1:
                raise ValueError('Active base price ambiguous')
        events, seen = [], set()
        for entry in schedules:
            raw_start, raw_end = entry.get('start_at'), entry.get('end_at')
            start = _sale_stamp(raw_start, timezone_name)
            end = _sale_stamp(raw_end, timezone_name, True)
            price = _sale_money(entry.get('value_with_tax'))
            if end <= start:
                raise ValueError('Invalid sale interval')
            if start > observed_at:
                continue
            active = observed_at < end
            if active and bases and price >= bases[0]:
                raise ValueError('Sale price not below base')
            signature = (start, end, price)
            if signature in seen:
                continue
            seen.add(signature)
            source_id = 'listing:' + hashlib.sha256(json.dumps([market, sku, asin, raw_start if len(raw_start) == 10 else start.astimezone(timezone.utc).isoformat(), currency], separators=(',', ':')).encode()).hexdigest()[:32]
            events.append(dict(source_id=source_id, source='listing', start=raw_start, end=raw_end,
                price=str(price), currency=currency, status='active' if active else 'confirmed_stop',
                evidence='seller-submitted schedule, not checkout execution', observed_at=observed_at.isoformat()))
        if len({e['source_id'] for e in events}) != len(events):
            raise ValueError('Conflicting schedules share start identity')
        if sum(e['status'] == 'active' for e in events) > 1:
            raise ValueError('Overlapping active sale schedules')
        return _sale_result(identity, observed_at,
            'active' if any(e['status'] == 'active' for e in events) else 'confirmed_no_active', events,
            'Explicit standard-offer schedule inspected; scope is listing schedules only')
    except (ValueError, TypeError, KeyError, OverflowError):
        return _sale_result(identity, observed_at, reason='Listing evidence malformed, absent or uncertain')


def _sale_get(sp_get, path, query, settings):
    """Use existing authenticated helper without changing its supported contract."""
    params = inspect.signature(sp_get).parameters
    kwargs = {}
    if 'return_full' in params:
        kwargs['return_full'] = True
    if 'max_retry' in params:
        kwargs['max_retry'] = 1
    response = sp_get(path, query, settings, **kwargs)
    if hasattr(response, 'status_code') and response.status_code != 200:
        raise ValueError('Amazon request failed')
    if not isinstance(response, dict):
        response = response.json()
    if not isinstance(response, dict) or response.get('errors'):
        raise ValueError('Amazon response unavailable')
    return response


def collect_listing_promo_evidence(sp_get, settings, seller_id, identities, observed_at,
        timezone_name='America/Los_Angeles', *, max_requests=120, max_seconds=120,
        sleep=time.sleep, monotonic=time.monotonic):
    """Batched searchListingsItems, 20 exact SKUs per request. Returns (rows, diag).

    identities: dicts with marketplace, sku (merchant SKU), asin, item_code.
    Failed/partial batches are wholly incomplete, including any prior page.
    Caller must close only listing-sourced events, never other source events.
    """
    if not isinstance(seller_id, str) or not re.fullmatch('[A-Z0-9]{1,40}', seller_id):
        raise ValueError('Seller ID required')
    if not isinstance(observed_at, datetime) or observed_at.utcoffset() is None:
        raise ValueError('Aware observation required')
    results = [_sale_result(x, observed_at, reason='Not successfully queried') for x in identities]
    diag = dict(request_count=0, incomplete_count=0, source='listing', errors=[])
    grouped, collisions = {}, set()
    for n, ident in enumerate(identities):
        sku, market, asin = (ident.get(k) for k in ('sku', 'marketplace', 'asin'))
        if not all(isinstance(v, str) and v for v in (sku, market, asin)) or ',' in sku or any(ord(c) < 32 for c in sku) or not re.fullmatch('[A-Z0-9]{10}', asin):
            continue
        key = (market, sku)
        if key in grouped:
            collisions.add(key)
        grouped.setdefault(key, n)
    for key in collisions:
        del grouped[key]
    started, last, exhausted = monotonic(), None, False
    for market in sorted({k[0] for k in grouped}):
        skus = sorted(k[1] for k in grouped if k[0] == market)
        for offset in range(0, len(skus), 20):
            if exhausted:
                break
            batch = skus[offset:offset + 20]
            query = dict(marketplaceIds=market, identifiers=','.join(batch), identifiersType='SKU',
                         includedData='summaries,attributes,issues', pageSize=20)
            found, tokens = {}, set()
            try:
                while True:
                    delay = max(0, .25 - (monotonic() - last)) if last is not None else 0
                    if diag['request_count'] >= max_requests or monotonic() - started + delay >= max_seconds:
                        exhausted = True
                        raise ValueError('Budget exhausted')
                    if delay:
                        sleep(delay)
                    last = monotonic()
                    diag['request_count'] += 1
                    data = _sale_get(sp_get, '/listings/2021-08-01/items/' + seller_id, query, settings)
                    for listing in _sale_objects(data.get('items')):
                        sku = listing.get('sku')
                        if sku not in batch or sku in found:
                            raise ValueError('Unexpected or duplicate listing')
                        found[sku] = listing
                    pagination = data.get('pagination', {})
                    if not isinstance(pagination, dict):
                        raise ValueError('Invalid pagination')
                    token = pagination.get('nextToken')
                    if token is None:
                        break
                    if not isinstance(token, str) or not token or token in tokens:
                        raise ValueError('Invalid/repeated page token')
                    tokens.add(token)
                    query = dict(query, pageToken=token)
                for sku, listing in found.items():
                    n = grouped[(market, sku)]
                    results[n] = listing_sale_evidence(listing, identities[n], observed_at, timezone_name)
            except Exception:
                diag['errors'].append(dict(marketplace=market, reason='Listing batch incomplete'))
                # Stop first-call authorization/transport storms; no closures.
                if diag['request_count'] == 1 and not found:
                    exhausted = True
    diag['incomplete_count'] = sum(r['status'] == 'incomplete' for r in results)
    return results, diag


# Adapted from the supplied Forecaster v1.0.42 read-only Promotions reader.
from datetime import date, datetime, time as daytime, timezone, timedelta
import calendar
import time as _promo_api_time
from urllib.parse import quote as _promo_api_quote, unquote as _promo_api_unquote
_promo_api_source = 'Amazon Promotions API 2025-12-01'
_promo_api_root = '/promotions/2025-12-01/promotions'
_promo_api_statuses = {'PROCESSING', 'UPCOMING', 'RUNNING', 'EXPIRED', 'FAILED', 'CANCELLING', 'CANCELLED'}
_promo_api_types = {'BASKET_BUILDING', 'DEAL', 'PRICE_DISCOUNT', 'COUPON'}

class _promo_api_PromotionSourceError(ValueError):
    pass

def _promo_api_text(value, label):
    if not isinstance(value, str) or not value.strip():
        raise _promo_api_PromotionSourceError(label + ' is missing or invalid')
    return value.strip()

def _promo_api_path_id(value, label):
    value = _promo_api_text(value, label)
    if value in {'.', '..'} or '/' in value or chr(92) in value:
        raise _promo_api_PromotionSourceError(label + ' contains unsupported path characters')
    return _promo_api_quote(value, safe='')

def _promo_api_object(value, label):
    if not isinstance(value, dict):
        raise _promo_api_PromotionSourceError(label + ' is missing or invalid')
    return value

def _promo_api_token(container):
    if 'pagination' not in container:
        return None
    pagination = _promo_api_object(container['pagination'], 'pagination')
    return _promo_api_text(pagination.get('nextToken'), 'pagination.nextToken')

def _promo_api_stamp(value):
    raw = _promo_api_text(value, 'schedule timestamp')
    try:
        parsed = datetime.fromisoformat(raw.replace('Z', '+00:00'))
    except ValueError:
        raise _promo_api_PromotionSourceError('schedule timestamp is invalid') from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise _promo_api_PromotionSourceError('schedule timestamp must include timezone')
    return (raw, parsed)

def _promo_api_identity(member):
    member = _promo_api_object(member, 'selection item')
    result = {}
    for key in ('sku', 'asin'):
        value = member.get(key)
        if value is not None:
            result[key] = _promo_api_text(value, 'selection ' + key)
    if not result:
        raise _promo_api_PromotionSourceError('selection item has no SKU or ASIN')
    _promo_api_check_issues(member)
    result['benefit'] = member.get('benefit')
    return result

def _promo_api_check_issues(container):
    if 'issues' not in container:
        return
    issues = container['issues']
    if not isinstance(issues, list) or any((not isinstance(x, dict) for x in issues)):
        raise _promo_api_PromotionSourceError('issues are malformed')
    if any((x.get('severity') == 'ERROR' for x in issues)):
        raise _promo_api_PromotionSourceError('Amazon reports validation errors; item execution scope is uncertain')

def _promo_api_fetch_promotions(get, settings, marketplaces, as_of, *, sleep=_promo_api_time.sleep, monotonic=_promo_api_time.monotonic, max_requests=180, max_seconds=300):
    """Return (canonical promotion rows, diagnostic dict), without writing state.

    `get` is the account-bound read-only transport defined in this same file, with signature
    get(path, query, settings, return_full=True, max_retry=1). Its {} errors are
    rejected. One request per marketplace (Amazon permits one marketplace ID).
    Budgets bound request count and work between requests; the injected helper
    must separately enforce socket timeouts. A successful promotion is added
    only after every selection page is verified. A failed/empty refresh NEVER
    instructs the caller to remove archived events.
    """
    if not callable(get) or not isinstance(as_of, date) or isinstance(as_of, datetime):
        raise ValueError('A callable GET helper and calendar as_of date are required')
    if not isinstance(marketplaces, (list, tuple)) or not marketplaces:
        raise ValueError('Explicit marketplace IDs are required')
    markets = list(dict.fromkeys((_promo_api_text(x, 'marketplace') for x in marketplaces)))
    if type(max_requests) is not int or max_requests < 1 or max_seconds <= 0:
        raise ValueError('Positive request/time budgets are required')
    diag = dict(source=_promo_api_source, request_count=0, markets_requested=markets, markets_completed=[], query_complete=False, promotions_complete=False, price_schedules_complete=False, coverage_notice='API enumeration only; historical omissions and separate listing sale-price schedules remain unknown.', issues=[], discovered_promotions=[])
    rows = []
    started, last = (monotonic(), {})
    cutoff_year = as_of.year - 5
    cutoff = as_of.replace(year=cutoff_year, day=min(as_of.day, calendar.monthrange(cutoff_year, as_of.month)[1]))
    cutoff_text = datetime.combine(cutoff, daytime.min, timezone.utc).isoformat()

    def issue(code, market, pid, message):
        diag['issues'].append(dict(code=code, marketplace=market, promotion_id=pid, message=message))

    def request(operation, path, query):
        try:
            now = monotonic()
            delay = max(0.0, 10.0 - (now - last[operation])) if operation in last else 0.0
            if diag['request_count'] >= max_requests or now - started + delay >= max_seconds:
                raise _promo_api_PromotionSourceError('request/time budget exhausted; remaining scope is unknown')
            if delay:
                sleep(delay)
            diag['request_count'] += 1
            last[operation] = monotonic()
        except _promo_api_PromotionSourceError:
            raise
        except Exception:
            raise _promo_api_PromotionSourceError('request timing/throttling failed; remaining scope is unknown') from None
        try:
            value = get(path, dict(query), settings, return_full=True, max_retry=1)
        except Exception:
            raise _promo_api_PromotionSourceError('GET failed; check existing Amazon Settings authorization and API role') from None
        value = _promo_api_object(value, 'API response')
        if not value or value.get('errors'):
            raise _promo_api_PromotionSourceError('API returned an error or empty response; coverage is unknown')
        return value
    recent_cutoff = datetime.combine(as_of - timedelta(days=31), daytime.min, timezone.utc).isoformat()
    processed = set()
    completed = {market: True for market in markets}
    for phase, query_cutoff in (('recent', recent_cutoff),):
        for market in markets:
            market_ok = True
            summaries, seen_ids, tokens = ([], set(), set())
            expected, page_number = None, 0
            query = dict(marketplaceIds=market, limit=100, revision='PUBLISHED', endDateAfter=query_cutoff)
            if phase == 'recent':
                query['startDateBefore'] = datetime.combine(as_of + timedelta(days=2), daytime.min, timezone.utc).isoformat()
            try:
                while True:
                    response = request('searchPromotions', _promo_api_root, query)
                    page_number += 1
                    page = response.get('promotions')
                    count = response.get('totalResults')
                    if not isinstance(page, list) or type(count) is not int or count < 0:
                        raise _promo_api_PromotionSourceError('search response requires promotions array and nonnegative totalResults')
                    if expected is not None and count != expected:
                        market_ok = False
                        issue('PROMOTION_COUNT_CHANGED', market, '', 'Search total changed while paging')
                    expected = count if expected is None else expected
                    for summary_index, summary in enumerate(page, 1):
                        # Keep traceable IDs even when one malformed summary is
                        # rejected. No raw payload/credentials enter diagnostics.
                        raw_id = summary.get('promotionId') if isinstance(summary, dict) else None
                        observation = dict(phase=phase, marketplace=market,
                            page=page_number, summary_index=summary_index,
                            promotion_id=raw_id.strip() if isinstance(raw_id, str) else '',
                            disposition='RETRIEVED_UNVALIDATED')
                        diag['discovered_promotions'].append(observation)
                        try:
                            summary = _promo_api_object(summary, 'promotion summary')
                            pid = _promo_api_text(summary.get('promotionId'), 'promotion ID')
                            _promo_api_path_id(pid, 'promotion ID')
                            if summary.get('marketplaceId') != market:
                                raise _promo_api_PromotionSourceError('search returned a different marketplace')
                            if pid in seen_ids:
                                market_ok = False
                                observation['disposition'] = 'DUPLICATE_SEARCH_ID'
                                issue('PROMOTION_DUPLICATE_ID', market, pid, 'Duplicate search ID; retained one lookup')
                                continue
                            seen_ids.add(pid)
                            observation['disposition'] = 'AWAITING_DETAIL'
                            summaries.append((pid, observation))
                        except _promo_api_PromotionSourceError as exc:
                            market_ok = False
                            observation['disposition'] = 'REJECTED_SUMMARY'
                            observation['reason_code'] = 'PROMOTION_SUMMARY_INVALID'
                            issue('PROMOTION_SUMMARY_INVALID', market, observation['promotion_id'], str(exc))
                        except Exception:
                            market_ok = False
                            observation['disposition'] = 'REJECTED_SUMMARY'
                            observation['reason_code'] = 'PROMOTION_SUMMARY_PROCESSING_FAILED'
                            issue('PROMOTION_SUMMARY_PROCESSING_FAILED', market, observation['promotion_id'],
                                  'Unexpected summary processing failure; other records remain usable')
                    token = _promo_api_token(response)
                    if token is None:
                        break
                    if token in tokens:
                        raise _promo_api_PromotionSourceError('search pagination repeated a token')
                    tokens.add(token)
                    query['paginationToken'] = token
                if len(seen_ids) != expected:
                    market_ok = False
                    issue('PROMOTION_RESULTS_INCOMPLETE', market, '', 'Returned unique IDs differ from totalResults; absent events are not evidence of no promotion')
            except _promo_api_PromotionSourceError as exc:
                market_ok = False
                issue('PROMOTION_SEARCH_FAILED', market, '', str(exc))
            except Exception:
                market_ok = False
                issue('PROMOTION_SEARCH_PROCESSING_FAILED', market, '',
                      'Unexpected search processing failure; already retrieved IDs remain usable')
            for pid, observation in summaries:
                if (market, pid) in processed:
                    observation['disposition'] = 'ALREADY_ACCEPTED_THIS_RUN'
                    continue
                try:
                    detail = request('getPromotion', _promo_api_root + '/' + _promo_api_path_id(pid, 'promotion ID'), dict(includedData='SELECTION,ISSUES,CUSTOMER_SEGMENTS'))
                    if 'promotionId' in detail and detail['promotionId'] != pid:
                        raise _promo_api_PromotionSourceError('promotion detail identity differs from requested ID')
                    if detail.get('marketplaceId') != market:
                        raise _promo_api_PromotionSourceError('promotion detail marketplace is missing or different')
                    status = detail.get('status')
                    kind = detail.get('promotionType')
                    if not isinstance(status, str) or not isinstance(kind, str) or status not in _promo_api_statuses or (kind not in _promo_api_types):
                        raise _promo_api_PromotionSourceError('promotion status or type is unsupported')
                    _promo_api_check_issues(detail)
                    schedule = _promo_api_object(detail.get('schedule'), 'promotion schedule')
                    start_raw, start = _promo_api_stamp(schedule.get('startDate'))
                    end_raw, end = _promo_api_stamp(schedule.get('endDate'))
                    if end <= start:
                        raise _promo_api_PromotionSourceError('promotion interval is empty or reversed')
                    selection = _promo_api_object(detail.get('selection'), 'promotion selection')
                    selection_type = selection.get('type')
                    members, catalog, exclusions = ([], False, [])
                    if selection_type == 'CATALOG':
                        selection_detail = _promo_api_object(selection.get('selectionDetails'), 'catalog selection details')
                        rules = _promo_api_object(selection_detail.get('rules'), 'catalog rules')
                        if set(rules) - {'excludedItems'}:
                            raise _promo_api_PromotionSourceError('unsupported catalog rules; refusing to broaden scope')
                        excluded = rules.get('excludedItems', [])
                        if not isinstance(excluded, list):
                            raise _promo_api_PromotionSourceError('catalog exclusions must be an array')
                        exclusions = [_promo_api_identity(x) for x in excluded]
                        _promo_api_check_issues(selection_detail)
                        if 'pagination' in selection_detail:
                            raise _promo_api_PromotionSourceError('paginated catalog rules are unsupported')
                        catalog = True
                        members = [{}]
                    elif selection_type == 'ITEMS':
                        sid = _promo_api_text(selection.get('selectionId'), 'selection ID')
                        revision = selection.get('revisionId')
                        if type(revision) is not int or revision < 1:
                            raise _promo_api_PromotionSourceError('selection revision is missing or invalid')
                        selection_query = dict(revisionId=revision, limit=100, includedData='ISSUES')
                        tokens = set()
                        while True:
                            selected = request('getSelection', _promo_api_root + '/' + _promo_api_path_id(pid, 'promotion ID') + '/selections/' + _promo_api_path_id(sid, 'selection ID'), selection_query)
                            sel = _promo_api_object(selected.get('selection'), 'selection response')
                            if sel.get('selectionId') != sid or sel.get('revisionId') != revision or sel.get('type') != 'ITEMS':
                                raise _promo_api_PromotionSourceError('selection identity/revision changed while paging')
                            payload = _promo_api_object(sel.get('selectionDetails'), 'selection details')
                            _promo_api_check_issues(payload)
                            if not isinstance(payload.get('items'), list):
                                raise _promo_api_PromotionSourceError('selection items array is missing')
                            members.extend((_promo_api_identity(x) for x in payload['items']))
                            token = _promo_api_token(payload)
                            if token is None:
                                break
                            if token in tokens:
                                raise _promo_api_PromotionSourceError('selection pagination repeated a token')
                            tokens.add(token)
                            selection_query['paginationToken'] = token
                        if not members:
                            raise _promo_api_PromotionSourceError('selection contains no identifiable items')
                    else:
                        raise _promo_api_PromotionSourceError('unsupported promotion selection type')
                    conditions = {k: detail[k] for k in ('purchaseRequirements', 'customerSegments', 'benefit') if k in detail}
                    emitted, proposed = {}, []
                    for member in members:
                        identity = (member.get('sku', ''), member.get('asin', ''))
                        if identity in emitted:
                            if emitted[identity] != member:
                                raise _promo_api_PromotionSourceError('Conflicting duplicate selection member')
                            continue
                        emitted[identity] = member
                        proposed.append({'Promotion ID': pid, 'Marketplace': market, 'Amazon Merchant SKU': identity[0], 'ASIN': identity[1], 'Start Date': start_raw, 'End Date': end_raw, 'Status': status, 'Source': _promo_api_source, 'Promotion Type': kind, 'Catalog': catalog, 'Excluded Items': exclusions, 'Conditions': dict(conditions, item_benefit=member.get('benefit')), 'Selection Revision': selection.get('revisionId')})
                    # Commit scope atomically after every page/member passes.
                    rows.extend(proposed)
                    processed.add((market, pid))
                    observation['disposition'] = 'ACCEPTED'
                    observation['event_rows'] = len(proposed)
                    observation['status'] = status
                    observation['start_date'] = start_raw
                    observation['end_date'] = end_raw
                except _promo_api_PromotionSourceError as exc:
                    market_ok = False
                    observation['disposition'] = 'REJECTED_DETAIL'
                    observation['reason_code'] = 'PROMOTION_DETAIL_FAILED'
                    issue('PROMOTION_DETAIL_FAILED', market, pid, str(exc))
                except Exception:
                    market_ok = False
                    observation['disposition'] = 'REJECTED_DETAIL'
                    observation['reason_code'] = 'PROMOTION_DETAIL_PROCESSING_FAILED'
                    issue('PROMOTION_DETAIL_PROCESSING_FAILED', market, pid,
                          'Unexpected promotion processing failure; earlier accepted events retained')
            completed[market] = completed[market] and market_ok
    diag['markets_completed'] = [market for market in markets if completed[market]]
    diag['query_complete'] = len(diag['markets_completed']) == len(markets)
    diag['accepted_event_rows'] = len(rows)
    diag['accepted_promotion_ids'] = [dict(marketplace=market, promotion_id=pid)
                                      for market, pid in sorted(processed)]
    return (rows, diag)


def promotion_rows_evidence(rows, identities, observed_at, timezone_name='America/Los_Angeles'):
    """Accept only explicit fixed-price, exact SKU AND ASIN selected promotions.

    Coupon/percentage/amount-off and catalog-wide records cannot establish a
    paid price here. CANCELLED supplies no actual cancellation timestamp, so
    cannot shorten stored dates. No returned match never establishes closure.
    """
    results = []
    for identity in identities:
        events = []
        for row in rows:
            if (row.get('Marketplace'), row.get('Amazon Merchant SKU'), row.get('ASIN')) != (
                    identity['marketplace'], identity['sku'], identity['asin']):
                continue
            try:
                if row.get('Catalog') or row.get('Promotion Type') not in ('DEAL', 'PRICE_DISCOUNT'):
                    continue
                status = row.get('Status')
                if status not in ('RUNNING', 'EXPIRED'):
                    continue
                start, end = row['Start Date'], row['End Date']
                sd, ed = _sale_stamp(start, timezone_name), _sale_stamp(end, timezone_name, True)
                if sd >= ed or sd > observed_at:
                    continue
                if (status == 'RUNNING') != (observed_at < ed):
                    continue
                conditions = row.get('Conditions') or {}
                # Targeted/conditional deals cannot be treated as universal price.
                if conditions.get('purchaseRequirements') or conditions.get('customerSegments'):
                    continue
                benefit = conditions.get('item_benefit') or {}
                if benefit.get('type') != 'FIXED_PRICE':
                    continue
                price = benefit.get('price') or {}
                amount, currency = _sale_money(price.get('amount')), price.get('currencyCode')
                if not isinstance(currency, str) or not re.fullmatch('[A-Z]{3}', currency):
                    continue
                pid = row.get('Promotion ID')
                if not isinstance(pid, str) or not pid:
                    continue
                events.append(dict(source_id='promotion:' + pid, source='promotions',
                    start=start, end=end, price=str(amount), currency=currency,
                    status='active' if status == 'RUNNING' else 'confirmed_stop',
                    observed_at=observed_at.isoformat(), evidence='Exact selected fixed-price promotion'))
            except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
                continue
        results.append(_sale_result(identity, observed_at,
            status='active' if any(e['status'] == 'active' for e in events) else ('confirmed_no_active' if events else 'incomplete'),
            events=events, reason='Only exact fixed-price selection evidence; no absence-based closures', source='promotions'))
    return results


def collect_promotion_api_evidence(sp_get, settings, identities, observed_at,
        timezone_name='America/Los_Angeles', *, max_requests=60, max_seconds=120,
        sleep=time.sleep, monotonic=time.monotonic):
    """Independent bounded reader, reuses Sync auth. No live calls in tests."""
    markets = sorted({x['marketplace'] for x in identities})
    if not markets:
        return [], dict(request_count=0, issues=[])
    def get(path, query, selected_settings, **kwargs):
        if selected_settings is not settings:
            raise ValueError('Settings mismatch')
        return _sale_get(sp_get, path, query, settings)
    rows, diag = _promo_api_fetch_promotions(get, settings, markets,
        observed_at.astimezone(ZoneInfo(timezone_name)).date(), sleep=sleep,
        monotonic=monotonic, max_requests=max_requests, max_seconds=max_seconds)
    return promotion_rows_evidence(rows, identities, observed_at, timezone_name), diag

"""Pure, per-Item promotion planner. No I/O, inventory writes, sales backfill or commits.

Caller persists returned state and row writes atomically, replacing temporary row
references using bind_promo_rows after insertion. Dates are displayed Amazon dates,
not UTC conversions. end_date is retained verbatim, including December 31.
Only an adjacent split within the SAME identified event has a shared boundary:
the newer segment owns that day. Other endpoints are inclusive for conflict checks.
"""
from copy import deepcopy
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation


class PromoEvidenceError(ValueError):
    pass


def _promo_date(value):
    if not isinstance(value, str):
        raise PromoEvidenceError('Dates must be verbatim ISO calendar-date strings')
    try:
        parsed = date.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise PromoEvidenceError('Invalid promotion date') from exc
    if parsed.isoformat() != value:
        raise PromoEvidenceError('Date must be YYYY-MM-DD')
    return value


def _promo_price(value):
    if not isinstance(value, str) or not value.strip():
        raise PromoEvidenceError('Promo price must be explicit numeric Data text')
    try:
        number = Decimal(value)
    except InvalidOperation as exc:
        raise PromoEvidenceError('Ambiguous promotion price') from exc
    if not number.is_finite() or number < 0:
        raise PromoEvidenceError('Invalid promotion price')
    return number


def bind_promo_rows(state, bindings):
    """Resolve planner's temporary IDs to ERP child names before durable persistence."""
    result = deepcopy(state)
    for event in result.get('events', {}).values():
        for segment in event['segments']:
            ref = segment['row']
            if ref.startswith('@promo:'):
                name = bindings.get(ref)
                if not isinstance(name, str) or not name or name.startswith('@promo:'):
                    raise PromoEvidenceError('Missing inserted child-row identity')
                segment['row'] = name
    refs = [s['row'] for e in result.get('events', {}).values() for s in e['segments']]
    if len(refs) != len(set(refs)):
        raise PromoEvidenceError('Duplicate child-row identity')
    return result


def plan_promo_lifecycle(rows, observations, state, observed_on):
    """Plan one Item atomically; unsafe evidence returns no operations/state changes.

    rows: [{name,start_date,end_date,promo_price,units_sold,...}].
    observations: [{event_id,start_date,end_date,promo_price,confirmed:True,
      effective_price_date?: YYYY-MM-DD, marketplace_id?:str,currency?:str}].
    Complete authoritative event dates are required even for an end/extension.
    state: {version:1,events:{event_id:{segments:[{row,start_date,end_date,
      promo_price}],marketplace_id?:str,currency?:str}}}. Caller must provide
    durable names and trusted event identity, never synthesize event_id from dates
    or price. Existing four-field rows may be adopted only by unique exact date/price match.
    Optional table columns are not needed. Missing events are not ended implicitly.
    """
    original = deepcopy(state)
    warnings = []
    try:
        today = _promo_date(observed_on)
        if not isinstance(state, dict) or state.get('version') != 1 or not isinstance(state.get('events'), dict):
            raise PromoEvidenceError('Missing or unsupported durable promotion identity state')
        work = deepcopy(state)
        table = {}
        for row in rows:
            name = row.get('name')
            if not isinstance(name, str) or not name or name in table or name.startswith('@promo:'):
                raise PromoEvidenceError('Missing/duplicate persisted child identity')
            table[name] = deepcopy(row)
            _promo_date(row.get('start_date')); _promo_date(row.get('end_date'))
            _promo_price(row.get('promo_price'))
            if row['start_date'] > row['end_date']:
                raise PromoEvidenceError('Existing promotion has inverted dates')
        owners = {}
        for key, event in work['events'].items():
            if not isinstance(key, str) or not key or not event.get('segments'):
                raise PromoEvidenceError('Invalid durable event identity')
            for segment in event['segments']:
                ref = segment['row']
                if ref not in table or ref in owners:
                    raise PromoEvidenceError('Missing or multiply assigned durable promotion row')
                owners[ref] = key
                for field in ('start_date', 'end_date', 'promo_price'):
                    if table[ref].get(field) != segment.get(field):
                        raise PromoEvidenceError('Promotion row changed outside recorded lifecycle; reconcile identity first')
        operations = []
        seen = set()
        def update(segment, **fields):
            changes = {k:v for k,v in fields.items() if segment[k] != v}
            if changes:
                segment.update(changes)
                table[segment['row']].update(changes)
                operations.append({'action':'update','row':segment['row'],'fields':changes})
        for obs in observations:
            if obs.get('confirmed') is not True:
                raise PromoEvidenceError('Uncertain promotion evidence; no mutation')
            key = obs.get('event_id')
            if not isinstance(key, str) or not key or key in seen:
                raise PromoEvidenceError('Missing/duplicate source event identity')
            seen.add(key)
            if obs.get('action') == 'end':
                existing = work['events'].get(key)
                if not existing or not existing.get('segments'):
                    raise PromoEvidenceError('Explicit end has no proven existing event')
                end = _promo_date(obs.get('end_date'))
                kind = obs.get('end_date_kind', 'last_sale_date')
                if kind == 'first_no_sale_date':
                    end = (date.fromisoformat(end) - timedelta(days=1)).isoformat()
                elif kind != 'last_sale_date':
                    raise PromoEvidenceError('Unknown explicit end date convention')
                if end > today or end < existing['segments'][-1]['start_date']:
                    raise PromoEvidenceError('Explicit end conflicts with observed history')
                update(existing['segments'][-1], end_date=end)
                continue
            if obs.get('action') not in (None, 'upsert'):
                raise PromoEvidenceError('Unsupported lifecycle action')
            start = _promo_date(obs.get('start_date')); end = _promo_date(obs.get('end_date'))
            price = obs.get('promo_price'); number = _promo_price(price)
            if start > end:
                raise PromoEvidenceError('Promotion start follows end')
            event = work['events'].get(key)
            if event is None:
                event = {'segments': []}
                for field in ('marketplace_id', 'currency'):
                    if obs.get(field): event[field] = obs[field]
                work['events'][key] = event
                # Bootstrap only an exact, unique manual row. This is adoption,
                # not a heuristic merge based on overlapping dates or price alone.
                candidates = [r for ref, r in table.items() if ref not in owners
                    and r['start_date'] == start and r['end_date'] == end
                    and _promo_price(r['promo_price']) == number
                    and all(not r.get(f) or not obs.get(f) or r[f] == obs[f]
                            for f in ('marketplace_id', 'currency'))]
                if len(candidates) > 1:
                    raise PromoEvidenceError('Multiple matching legacy rows; cannot adopt identity')
                if candidates:
                    row = candidates[0]
                    event['segments'].append({'row':row['name'], **{f:row[f] for f in
                        ('start_date','end_date','promo_price')}})
                    owners[row['name']] = key
                    warnings.append('Event %s: adopted uniquely exact existing row %s; sales history retained.' % (key,row['name']))
            else:
                for field in ('marketplace_id', 'currency'):
                    if event.get(field) != obs.get(field) and (event.get(field) or obs.get(field)):
                        raise PromoEvidenceError('Changed/unknown event market or currency identity')
            segments = event['segments']
            if segments:
                last = segments[-1]
                if number == _promo_price(last['promo_price']):
                    update(segments[0], start_date=start)
                    update(last, end_date=end)
                    continue
                boundary = obs.get('effective_price_date')
                if boundary is None:
                    boundary = today
                    warnings.append('Event %s: undocumented price boundary uses first observed date %s; no inferred historical price/backfill.' % (key, boundary))
                boundary = _promo_date(boundary)
                if not (start <= boundary <= end) or boundary < last['start_date'] or boundary > today:
                    raise PromoEvidenceError('Price boundary cannot safely split existing history')
                update(segments[0], start_date=start)
                if boundary == last['start_date']:
                    update(last, end_date=end, promo_price=price)
                    warnings.append('Event %s: same-day price change replaces its latest row; Date resolution cannot represent intraday prices; units_sold retained.' % key)
                    continue
                update(last, end_date=boundary)
                segment_start = boundary
            else:
                segment_start = start
            ref = '@promo:%d' % (len(operations) + len(table))
            while ref in table: ref += 'x'
            fields = {'start_date':segment_start,'end_date':end,'promo_price':price,'units_sold':0}
            segment = {'row':ref, **{k:fields[k] for k in ('start_date','end_date','promo_price')}}
            segments.append(segment)
            table[ref] = {'name':ref, **fields}
            owners[ref] = key
            operations.append({'action':'insert','row':ref,'event_id':key,'fields':fields})
        # Validate all final rows, including unmanaged history. Never silently trim
        # another promotion or erase historical prices to accommodate a new one.
        previous = {}
        for key, event in work['events'].items():
            segments = event['segments']
            for index, segment in enumerate(segments):
                if segment['start_date'] > segment['end_date']:
                    raise PromoEvidenceError('Date correction would invert a historical segment')
                if index:
                    prev = segments[index-1]
                    if prev['end_date'] != segment['start_date'] or prev['start_date'] >= segment['start_date']:
                        raise PromoEvidenceError('Date correction breaks event split history')
                    previous[(prev['row'], segment['row'])] = True
        ordered = sorted(table.values(), key=lambda r:(r['start_date'], r['end_date'], r['name']))
        for i, left in enumerate(ordered):
            for right in ordered[i+1:]:
                if right['start_date'] > left['end_date']: break
                if left['end_date'] == right['start_date'] and (left['name'],right['name']) in previous:
                    continue
                raise PromoEvidenceError('Promotion dates overlap: %s / %s' % (left['name'],right['name']))
        return {'operations':operations,'state':work,'warnings':warnings,'blocked':False}
    except (PromoEvidenceError, KeyError, TypeError, AttributeError) as exc:
        return {'operations':[],'state':original,'warnings':[str(exc)],'blocked':True}


def promo_owner_on(rows, state, day):
    """Return unique row identity owning a day; shared split belongs to newer row."""
    day = _promo_date(day)
    excluded = set()
    for event in state['events'].values():
        segments = event['segments']
        for old, new in zip(segments, segments[1:]):
            if old['end_date'] == new['start_date'] == day:
                excluded.add(old['row'])
    matches = [r['name'] for r in rows if r['start_date'] <= day <= r['end_date'] and r['name'] not in excluded]
    if len(matches) > 1: raise PromoEvidenceError('Ambiguous overlapping promotions')
    return matches[0] if matches else None

# ──────────────────────────────────────────
# Amazon promo history (independent of inventory and stock transactions)
# ──────────────────────────────────────────
# One market per Item, because the history is an Item-level price timeline.
PROMO_HISTORY_MARKETPLACE = MYI_US_MARKETPLACE_ID
PROMO_HISTORY_TIMEZONE = "America/Los_Angeles"
PROMO_HISTORY_TABLE_FIELD = ""  # Optional explicit Item Table fieldname
PROMO_HISTORY_SELLER_ID = "A1H9C5WYP4XZPR"  # US Seller ID for promo Listings lookup
_PROMO_HISTORY_FIELDS = ("start_date", "end_date", "promo_price", "units_sold")
_PROMO_HISTORY_CHILD = "Amazon Promo Sale History"
_PROMO_HISTORY_MARKER = "AMAZON_ITEM_PROMO_SYNC_V1:"
_PROMO_HISTORY_LOG = "Amazon Promo Sale History Sync"


def _promo_history_schema():
    meta = frappe.get_meta("Item")
    tables = [f for f in meta.fields if f.fieldtype == "Table" and f.options]
    explicit = PROMO_HISTORY_TABLE_FIELD.strip()
    if explicit:
        matches = [f for f in tables if f.fieldname == explicit]
    else:
        preferred = [f for f in tables if f.options == _PROMO_HISTORY_CHILD]
        matches = preferred or [f for f in tables if
            "amazon" in f"{f.label} {f.options}".casefold()
            and "promo" in f"{f.label} {f.options}".casefold()]
    compatible = []
    for field in matches:
        child = frappe.get_meta(field.options)
        schema = {f.fieldname: f.fieldtype for f in child.fields}
        if (child.istable and schema.get("start_date") == "Date"
                and schema.get("end_date") == "Date"
                and schema.get("promo_price") in {"Data", "Currency", "Float"}
                and schema.get("units_sold") == "Int"):
            compatible.append((field.fieldname, field.options, schema))
    if len(compatible) != 1:
        raise ValueError("Expected one compatible Amazon promo Table on Item; verify Customize Form or configure PROMO_HISTORY_TABLE_FIELD")
    fieldname, childtype, schema = compatible[0]
    tables = ("tabItem", f"tab{childtype}", "tabComment")
    engines = frappe.db.sql(
        "SELECT TABLE_NAME AS table_name, ENGINE AS engine FROM information_schema.TABLES "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN (%s, %s, %s)",
        tables, as_dict=True)
    if {r["table_name"] for r in engines if str(r["engine"]).upper() == "INNODB"} != set(tables):
        raise ValueError("Promo Item, child and audit tables must be transactional InnoDB tables")
    return fieldname, childtype, schema


def _promo_history_seller(settings):
    keys = ("seller_id", "sellerId", "selling_partner_id", "merchant_id", "merchantId",
            "custom_seller_id", "custom_selling_partner_id", "custom_merchant_id",
            "amazon_seller_id", "custom_amazon_seller_id")
    options = [PROMO_HISTORY_SELLER_ID] + [settings.get(key) for key in keys]
    values = {str(val).strip().upper() for val in options if str(val or "").strip()}
    if len(values) != 1 or not re.fullmatch(r"[A-Z0-9]{1,40}", next(iter(values), "")):
        raise ValueError("Listings lookup needs one unambiguous Amazon Seller ID in existing Settings or PROMO_HISTORY_SELLER_ID")
    return next(iter(values))


def _promo_history_item_scope():
    meta = frappe.get_meta("Item")
    seller_fields = [f.fieldname for f in meta.fields
        if f.fieldtype in {"Data", "Small Text"}
        and " ".join(str(f.label or "").casefold().split()) == "amazon seller sku"]
    if len(seller_fields) != 1:
        raise ValueError("Expected one Item field with the exact label Amazon Seller SKU")
    seller = seller_fields[0]
    columns = ["name", "disabled", "is_stock_item", "custom_asin", "custom_amazon_fnsku", seller]
    rows = frappe.get_all("Item",
        filters={"custom_amazon_fnsku": ["is", "set"]}, fields=columns)
    candidates = defaultdict(list)
    for row in rows:
        sku = str(row.get(seller) or "").strip()
        if sku:
            candidates[sku].append(row)
    result = {}
    rejected = 0
    for sku, group in candidates.items():
        if len(group) != 1:
            rejected += len(group)
            continue
        row = group[0]
        asin = str(row.get("custom_asin") or "").strip()
        if (not row.get("disabled") and row.get("is_stock_item") and
                str(row.get("custom_amazon_fnsku") or "").strip() and re.fullmatch(r"[A-Z0-9]{10}", asin)):
            result[sku] = (row["name"], asin, str(row["custom_amazon_fnsku"]).strip())
    return seller, result, rejected


def _promo_history_marker_name(item):
    return "amazon-item-promo-" + hashlib.sha256(item.encode("utf-8")).hexdigest()


def _promo_history_state_read(item, scope):
    name = _promo_history_marker_name(item)
    row = frappe.db.get_value("Comment", name,
        ["reference_doctype", "reference_name", "comment_type", "content"], as_dict=True)
    if not row:
        return name, None, {}, None
    if (row.get("reference_doctype") != "Item" or row.get("reference_name") != item
            or row.get("comment_type") != "Comment"):
        raise ValueError("Promo audit marker belongs to another document")
    # Frappe may wrap text in paragraph tags; the encoded marker itself is plain ASCII.
    hits = re.findall(r"AMAZON_ITEM_PROMO_SYNC_V1:([A-Za-z0-9+/=]+)", str(row.get("content") or ""))
    if len(hits) != 1 or len(hits[0]) > 48000:
        raise ValueError("Missing or invalid promo audit marker; existing history left unchanged")
    with gzip.GzipFile(fileobj=io.BytesIO(base64.b64decode(hits[0], validate=True))) as zipped:
        raw = zipped.read(1000001)
    if len(raw) > 1000000:
        raise ValueError("Promo audit marker exceeds decoded limit")
    payload = json.loads(raw)
    if (not isinstance(payload, dict) or payload.get("scope") != scope
            or not isinstance(payload.get("state"), dict)):
        raise ValueError("Promo audit marker scope or payload mismatch")
    observed = datetime.fromisoformat(payload["observed_at"])
    if observed.tzinfo is None:
        raise ValueError("Promo audit marker timestamp lacks timezone")
    return name, row, payload["state"], observed


def _promo_history_state_write(name, row, item, scope, observed_at, state):
    serialized = json.dumps({"scope": scope, "observed_at": observed_at.isoformat(),
                            "state": state}, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    if len(serialized) > 1000000:
        raise ValueError("Promo audit marker exceeds decoded limit")
    token = base64.b64encode(gzip.compress(serialized.encode("ascii"), mtime=0)).decode("ascii")
    if len(token) > 48000:
        raise ValueError("Promo audit marker exceeds stored limit")
    text = "Amazon promo sync row identity and audit state. Do not edit. " + _PROMO_HISTORY_MARKER + token
    if row:
        frappe.db.set_value("Comment", name, "content", text)
    else:
        marker = frappe.get_doc({"doctype": "Comment", "comment_type": "Comment",
            "reference_doctype": "Item", "reference_name": item, "content": text})
        marker.insert(ignore_permissions=True, set_name=name)
        if marker.name != name:
            raise ValueError("ERP did not preserve the expected promo audit marker name")
    if frappe.db.get_value("Comment", name, "content") is None:
        raise ValueError("ERP promo audit marker was not saved")


def _promo_history_log(lines, *, errors=()):
    try:
        selected = lines[:120] if _SYNC_FULL_REPORT.get() else errors
        if selected:
            _sync_error_section("\n".join(selected), _PROMO_HISTORY_LOG)
    except Exception:
        # Logging is optional; it must never turn a promo failure into a sync failure.
        try:
            frappe.logger().warning("Unable to write Amazon promo sync report")
        except Exception:
            pass


def _run_promo_history_after_inventory():
    """The inventory transaction is already complete. Errors here never propagate."""
    try:
        _run_item_promo_history_sync()
    except Exception as exc:
        try:
            frappe.db.rollback()
        except Exception:
            pass
        errors = [f"Promo phase unavailable ({type(exc).__name__}): {str(exc)[:400]}",
                  "Inventory processing was not rolled back; prior promo rows were retained."]
        _promo_history_log(errors, errors=errors)


def _promo_history_canonical_price(value):
    number = Decimal(str(value).strip())
    if not number.is_finite() or number <= 0:
        raise ValueError("Invalid saved promo price")
    # Canonical string across Data, Currency and Float field representations.
    return format(number.normalize(), "f")


def _promo_history_row(child):
    return {"name": child.name, "start_date": str(child.get("start_date") or ""),
            "end_date": str(child.get("end_date") or ""),
            "promo_price": _promo_history_canonical_price(child.get("promo_price")),
            "units_sold": child.get("units_sold"), "marketplace_id": child.get("marketplace_id"),
            "currency": child.get("currency"), "promo_key": child.get("promo_key")}


def _promo_history_event_rows(results, state):
    observations = []
    live_events = state["events"]
    aliases = dict(state.get("listing_segment_aliases") or {})
    latest = dict(state.get("latest_listing_segment") or {})
    candidates_all = []
    for result in results:
        for event in result.get("events", []):
            raw_start, raw_end = event["start"], event["end"]
            # Retain Amazon's displayed calendar date, not a relocated UTC date.
            start = date.fromisoformat(raw_start[:10]).isoformat()
            end = date.fromisoformat(raw_end[:10]).isoformat()
            source_id, currency, status = event["source_id"], event.get("currency"), event["status"]
            if status not in {"active", "confirmed_stop"}:
                continue
            if PROMO_HISTORY_MARKETPLACE == MYI_US_MARKETPLACE_ID and currency != "USD":
                raise ValueError("US promo did not provide a USD price")
            candidates_all.append(dict(event, source_id=source_id, start_date=start, end_date=end,
                                       promo_price=_promo_history_canonical_price(event["price"]),
                                       marketplace_id=result["marketplace"]))
    # Listings has no schedule ID. A changed start is not normally proof it is
    # the same sale. Explicit old-end/new-start timestamp equality, the same
    # verified listing/currency, a known old segment and different prices are
    # sufficient for a single price split. Without these, leave conflicts alone.
    transitions = {}
    for new in candidates_all:
        new_id = new["source_id"]
        if (new["status"] != "active" or new.get("source") != "listing"
                or new_id in live_events or new_id in aliases or len(new["start"]) <= 10):
            continue
        choices = []
        for old in candidates_all:
            old_id = old["source_id"]
            canon = aliases.get(old_id, old_id)
            if (old["status"] != "confirmed_stop" or old.get("source") != "listing"
                    or canon not in live_events or latest.get(canon, canon) != old_id
                    or old_id == new_id or len(old["end"]) <= 10
                    or old["currency"] != new["currency"] or old["marketplace_id"] != new["marketplace_id"]
                    or old["promo_price"] == new["promo_price"]):
                continue
            tail = live_events[canon]["segments"][-1]
            if (tail["promo_price"] == old["promo_price"]
                    and _sale_stamp(old["end"], PROMO_HISTORY_TIMEZONE, True) ==
                        _sale_stamp(new["start"], PROMO_HISTORY_TIMEZONE)):
                choices.append((old_id, canon))
        if len(choices) == 1:
            old_id, canon = choices[0]
            aliases[new_id] = canon
            latest[canon] = new_id
            transitions[new_id] = new["start_date"]
    for item in candidates_all:
        source_id = item["source_id"]
        canonical = aliases.get(source_id, source_id)
        active_tail = latest.get(canonical)
        if active_tail and active_tail != source_id:
            continue  # Authoritative stop of an earlier price segment, not the promo.
        if item["status"] == "confirmed_stop" and canonical not in live_events:
            continue  # Do not backfill expired promos.
        start = (live_events[canonical]["segments"][0]["start_date"]
                 if source_id in aliases else item["start_date"])
        observation = {"event_id": canonical, "start_date": start, "end_date": item["end_date"],
                       "promo_price": item["promo_price"], "confirmed": True,
                       "marketplace_id": item["marketplace_id"], "currency": item["currency"]}
        if item["status"] == "confirmed_stop":
            observation["action"] = "end"
            if item.get("end_date_kind"):
                observation["end_date_kind"] = item["end_date_kind"]
        effective = transitions.get(source_id) or item.get("effective_price_date")
        if effective:
            observation["effective_price_date"] = effective
        observations.append(observation)
    # Cross-source mirrors only when date/price/market/currency match exactly.
    groups = defaultdict(list)
    for obs in observations:
        if obs.get("action") == "end":
            key = ("end", obs["event_id"], obs["end_date"], obs.get("end_date_kind"))
        else:
            key = ("active", obs["marketplace_id"], obs["currency"], obs["start_date"],
                   obs["end_date"], obs["promo_price"])
        groups[key].append(obs)
    merged = []
    for choices in groups.values():
        if len({c["event_id"] for c in choices if c["event_id"] in live_events}) > 1:
            raise ValueError("Two previously distinct promotions now claim the same date and price")
        merged.append(min(choices, key=lambda c: (c["event_id"] not in live_events,
            not c["event_id"].startswith("promotion:"), c["event_id"])))
    return merged, aliases, latest


def _promo_history_apply(item, seller_field, expected, schema, scope, results, observed_at, *, errors=None):
    fieldname, childtype, fields = schema
    # Serialize writers against the Item and validate that its listing identity did not
    # change while the external read was in flight. Also locks against regular Item saves.
    if not frappe.db.sql("SELECT name FROM `tabItem` WHERE name = %s FOR UPDATE", (item,)):
        raise ValueError("Item disappeared before promo write")
    doc = frappe.get_doc("Item", item)
    sku, asin, fnsku = expected
    if (str(doc.get(seller_field) or "").strip() != sku
            or str(doc.get("custom_asin") or "").strip() != asin
            or str(doc.get("custom_amazon_fnsku") or "").strip() != fnsku
            or doc.get("disabled") or not doc.get("is_stock_item")):
        raise ValueError("Item listing identity changed during promo fetch")
    marker_name, marker, state, prior_stamp = _promo_history_state_read(item, scope)
    if prior_stamp is not None and observed_at <= prior_stamp:
        return 0, ["An equal or newer promo observation was already processed"]
    state = state or {"version": 1, "events": {}}
    incoming, aliases, latest = _promo_history_event_rows(results, state)
    if not incoming:
        return 0, []
    children = list(doc.get(fieldname) or [])
    by_name = {child.name: child for child in children}
    plan = plan_promo_lifecycle([_promo_history_row(c) for c in children], incoming, state,
                                observed_at.astimezone(ZoneInfo(PROMO_HISTORY_TIMEZONE)).date().isoformat())
    ops = plan["operations"]
    warnings = list(plan["warnings"])
    if plan["blocked"]:
        if errors is not None:
            errors.extend(f"{item}: promo lifecycle update withheld: {warning[:240]}" for warning in warnings)
        return 0, warnings
    if DEBUG:
        return len(ops), warnings
    if aliases:
        plan["state"]["listing_segment_aliases"] = aliases
        plan["state"]["latest_listing_segment"] = latest
    if not ops and plan["state"] == state:
        return 0, warnings
    bindings = {}
    expected_rows = {child.name: _promo_history_row(child) for child in children}
    for op in ops:
        values = dict(op["fields"])
        ref = op["row"]
        if op["action"] == "update":
            for key, value in values.items():
                by_name[ref].set(key, value)
            expected_rows[ref].update(values)
        elif op["action"] == "insert":
            event = plan["state"]["events"][op["event_id"]]
            if fields.get("promo_key") in {"Data", "Small Text"}:
                values["promo_key"] = op["event_id"]
            if fields.get("marketplace_id") in {"Data", "Small Text"} and event.get("marketplace_id"):
                values["marketplace_id"] = event["marketplace_id"]
            if fields.get("currency") in {"Data", "Small Text", "Link"} and event.get("currency"):
                values["currency"] = event["currency"]
            planned_child = doc.append(fieldname, values)
            bindings[ref] = planned_child
            expected_rows[ref] = dict(values)
        else:
            raise ValueError("Unsupported promo operation")
    if ops:
        doc.save(ignore_permissions=True)
    ref_bindings = {ref: child.name for ref, child in bindings.items()}
    state = bind_promo_rows(plan["state"], ref_bindings)
    # Check saved rows and untouched units before creating/updating the audit marker.
    saved = frappe.get_doc("Item", item)
    saved_rows = {_row["name"]: _row for _row in
                  (_promo_history_row(child) for child in saved.get(fieldname) or [])}
    if set(saved_rows) != {ref_bindings.get(ref, ref) for ref in expected_rows}:
        raise ValueError("Saved promo row set differs from the plan")
    for ref, expected_row in expected_rows.items():
        actual = saved_rows[ref_bindings.get(ref, ref)]
        for key in ("start_date", "end_date", "promo_price", "units_sold", "currency", "marketplace_id", "promo_key"):
            if key in expected_row and actual.get(key) != expected_row[key]:
                raise ValueError("Saved promo dates, price or units differ from the plan")
    _promo_history_state_write(marker_name, marker, item, scope, observed_at, state)
    if _promo_history_state_read(item, scope)[2] != state:
        raise ValueError("ERP promo audit marker verification failed")
    return len(ops), warnings


def _promo_units_totals(rows, today, load_sales, state=None):
    """Recompute from ERP, never add today's rows to the previously saved total."""
    rows = [row for row in rows if row.get("marketplace_id") in (None, "", PROMO_HISTORY_MARKETPLACE)]
    canonical = []
    for row in rows:
        canonical.append({**row, "start_date": _promo_date(str(row["start_date"])),
                          "end_date": _promo_date(str(row["end_date"])),
                          "promo_price": _promo_history_canonical_price(row["promo_price"])})
    state = state or {"version": 1, "events": {}}
    plan = plan_promo_lifecycle(canonical, [], state, today)
    if plan["blocked"]:
        raise ValueError("Promo date ownership is unverified: " + "; ".join(plan["warnings"]))
    split_ends = {old["row"] for event in state["events"].values()
                  for old, new in zip(event["segments"], event["segments"][1:])
                  if old["end_date"] == new["start_date"]}
    windows = defaultdict(list)
    totals = {}
    for row in canonical:
        start, end = row["start_date"], row["end_date"]
        if start > today:
            continue
        name = row["name"]
        totals[name] = 0
        # Durable lifecycle assigns a shared split date to the newer row, not
        # to both prices. A standalone/terminal end date remains inclusive.
        if name in split_ends:
            end = (date.fromisoformat(end) - timedelta(days=1)).isoformat()
        if start <= end:
            currency = str(row.get("currency") or "USD").strip().upper()
            windows[currency, Decimal(row["promo_price"])].append((start, min(end, today), name))
    if not windows:
        return totals
    starts = [start for group in windows.values() for start, _, _ in group]
    ends = [end for group in windows.values() for _, end, _ in group]
    seen = set()
    for sale in load_sales(min(starts), max(ends)):
        name = sale["name"]
        if not name or name in seen:
            raise ValueError("Missing or duplicate ERP sales-line identity")
        seen.add(name)
        if re.search(r"-USED(?=$|[^\w])", str(sale.get("item_name") or ""), re.IGNORECASE):
            continue
        price = Decimal(str(sale["rate"]))
        if not price.is_finite():
            raise ValueError("Invalid ERP sales-line unit price")
        qty = Decimal(str(sale["qty"]))
        if not qty.is_finite():
            raise ValueError("Invalid ERP sales-line quantity")
        if qty <= 0:
            continue
        stock_qty = Decimal(str(sale["stock_qty"]))
        if not stock_qty.is_finite() or stock_qty <= 0:
            raise ValueError("Missing positive stock-unit quantity on ERP sale")
        # Convert alternate sales UOMs to the individual units represented by
        # the promo. Recheck the product to avoid rounded-in price matches.
        total_price = price * qty
        unit_price = total_price / stock_qty
        if total_price != unit_price * stock_qty:
            continue
        group = windows.get((str(sale["currency"]).upper(), unit_price), ())
        order_day = str(sale["transaction_date"])
        for start, end, row_name in group:
            if start <= order_day <= end:
                if stock_qty != stock_qty.to_integral_value():
                    raise ValueError("Promo sales require whole stock units")
                totals[row_name] += int(stock_qty)
                break
    return totals


def _promo_units_sales(item, start, end, has_amazon_status):
    # The Amazon importer writes purchase date to transaction_date and per-unit
    # ItemPrice to rate. Match exact Item and transaction currency, not ASIN or
    # company-currency totals. Include other confirmed ERP channels at that price.
    rule = "so.docstatus = 1"
    if has_amazon_status:
        status = "LOWER(TRIM(COALESCE(so.amazon_order_status, '')))"
        rule = (f"((so.docstatus = 1 AND {status} NOT IN ('canceled', 'cancelled')) "
                f"OR (so.docstatus = 0 AND {status} IN ('shipped', 'shipped - picked up')))")
    return frappe.db.sql(
        "SELECT line.name, line.item_name, line.rate, line.qty, line.stock_qty, "
        "so.transaction_date, so.currency "
        "FROM `tabSales Order Item` line JOIN `tabSales Order` so ON so.name = line.parent "
        "WHERE line.parenttype = 'Sales Order' AND line.parentfield = 'items' "
        "AND line.item_code = %s AND BINARY line.item_code = BINARY %s "
        "AND so.transaction_date BETWEEN %s AND %s AND " + rule,
        (item, item, start, end), as_dict=True)


def _refresh_promo_units(schema, observed, item_scopes):
    """Separate transaction per Item; stock and promo lifecycle writes stay committed."""
    fieldname, childtype, fields = schema
    today = observed.astimezone(ZoneInfo(PROMO_HISTORY_TIMEZONE)).date().isoformat()
    scope = {"parenttype": "Item", "parentfield": fieldname, "start_date": ["<=", today]}
    items = frappe.get_all(childtype, filters=scope, fields=["parent"], distinct=True)
    has_status = frappe.get_meta("Sales Order").has_field("amazon_order_status")
    # The discovery read must not anchor a snapshot before an Item lock.
    frappe.db.rollback()
    updated = failures = 0
    warnings = []
    for item in sorted({row["parent"] for row in items}):
        try:
            if not frappe.db.sql("SELECT name FROM `tabItem` WHERE name = %s FOR UPDATE", (item,)):
                raise ValueError("Item disappeared before promo units refresh")
            columns = ["name", "start_date", "end_date", "promo_price", "units_sold"]
            columns += [key for key in ("currency", "marketplace_id") if key in fields]
            rows = frappe.get_all(childtype, filters={"parenttype": "Item",
                                 "parentfield": fieldname, "parent": item}, fields=columns)
            marker_scope = item_scopes.get(item)
            state = _promo_history_state_read(item, marker_scope)[2] if marker_scope else None
            totals = _promo_units_totals(rows, today, lambda start, end:
                                         _promo_units_sales(item, start, end, has_status), state)
            changes = {row["name"]: totals[row["name"]] for row in rows
                       if row["name"] in totals and row["units_sold"] != totals[row["name"]]}
            if DEBUG:
                frappe.db.rollback()
            else:
                for name, qty in changes.items():
                    frappe.db.set_value(childtype, name, "units_sold", qty)
                    if frappe.db.get_value(childtype, name, "units_sold") != qty:
                        raise ValueError("Saved promo unit count could not be verified")
                if changes:
                    # Flag concurrent stale Item editors via Frappe's modified check.
                    frappe.db.set_value("Item", item, "modified", frappe.utils.now_datetime())
                    frappe.db.commit()
                else:
                    frappe.db.rollback()
            updated += len(changes)
        except Exception as exc:
            failures += 1
            frappe.db.rollback()
            if len(warnings) < 15:
                warnings.append(f"{item}: promo units not verified ({type(exc).__name__}: {str(exc)[:220]})")
    return updated, failures, warnings


def _run_item_promo_history_sync():
    cache = getattr(frappe, "cache", None)
    if callable(cache) and not hasattr(cache, "lock"):
        cache = cache()
    lock = cache.lock("amazon_item_promo_history_sync_v1", timeout=3600, blocking_timeout=0)
    if not lock.acquire(blocking=False):
        _promo_history_log(["Skipped: another promo sync is already running."])
        return
    try:
        _run_item_promo_history_locked()
    finally:
        try:
            lock.release()
        except Exception:
            pass


def _run_item_promo_history_locked():
    schema = _promo_history_schema()
    settings = AmazonRepository("q3opu7c5ac").amz_setting
    if PROMO_HISTORY_MARKETPLACE not in parse_marketplaces(settings.custom_marketplace):
        raise ValueError("Promo-history marketplace is not in configured Amazon marketplaces")
    try:
        seller = _promo_history_seller(settings)
        seller_issue = ""
    except ValueError as exc:
        seller = ""
        seller_issue = str(exc)
    seller_field, mapping, rejected = _promo_history_item_scope()
    observed = datetime.now(timezone.utc)
    identities = [{"item_code": item, "sku": sku, "asin": asin, "marketplace": PROMO_HISTORY_MARKETPLACE}
                  for sku, (item, asin, fnsku) in sorted(mapping.items())]
    # Carry no database transaction across Amazon network requests.
    frappe.db.rollback()
    def safe_source(name, fetch, *args):
        try:
            return fetch(*args)
        except Exception as exc:
            return [], {"request_count": 0, "phase_error": f"{name} lookup failed ({type(exc).__name__})"}
    listing, listing_stats = (safe_source("Listings", collect_listing_promo_evidence,
        _sp_get, settings, seller, identities, observed, PROMO_HISTORY_TIMEZONE)
        if seller else ([], {"incomplete_count": len(identities), "phase_error": seller_issue}))
    promotions, promo_stats = safe_source("Promotions", collect_promotion_api_evidence,
        _sp_get, settings, identities, observed, PROMO_HISTORY_TIMEZONE)
    by_item = defaultdict(list)
    for result in [*listing, *promotions]:
        if result.get("events"):
            by_item[result["item_code"]].append(result)
    sku_by_item = {value[0]: (sku, value[1], value[2]) for sku, value in mapping.items()}
    lines = [f"Mode: {'DEBUG preview' if DEBUG else 'ACTIVE'}; marketplace: {PROMO_HISTORY_MARKETPLACE}",
             f"Exact New listings in scope: {len(identities)}; identity collisions skipped: {rejected}",
             "Incomplete lookups never remove saved promo history. No historical backfill."]
    changes = failures = 0
    # The incomplete item count alone is not an error: successful responses
    # routinely omit sale evidence. Report only actual failed batches/phases,
    # rejected updates and unverified ERP counts.
    errors = []
    for stats in (listing_stats, promo_stats):
        if stats.get("phase_error"):
            errors.append(stats["phase_error"])
            lines.append(stats["phase_error"])
        for index, issue in enumerate(stats.get("issues", [])):
            code = issue.get("code", "incomplete source")
            if index < 8:
                lines.append(f"Promotions API: {code}")
            errors.append(f"Promotions API: {code}: {issue.get('message', 'coverage could not be verified')}")
        if stats.get("errors"):
            message = f"Listings API: {len(stats['errors'])} incomplete batches"
            errors.append(message)
            lines.append(message)
    item_scopes = {item: hashlib.sha256(json.dumps(
        ["q3opu7c5ac", PROMO_HISTORY_MARKETPLACE, *identity], separators=(",", ":")).encode("utf-8")).hexdigest()
        for item, identity in sku_by_item.items()}
    for item, results in sorted(by_item.items()):
        identity = sku_by_item[item]
        scope = item_scopes[item]
        try:
            count, warnings = _promo_history_apply(
                item, seller_field, identity, schema, scope, results, observed, errors=errors)
            # Exact adoption can save only marker state, with no visible row change.
            if DEBUG:
                frappe.db.rollback()
            else:
                frappe.db.commit()
            changes += count
            for warning in warnings:
                if len(lines) < 105:
                    lines.append(f"{item}: {warning[:240]}")
        except Exception as exc:
            failures += 1
            try:
                frappe.db.rollback()
            except Exception:
                raise RuntimeError("Promo transaction could not be rolled back; remaining promo writes skipped") from None
            message = f"{item}: promo update not verified ({type(exc).__name__}: {str(exc)[:240]}); not retried"
            errors.append(message)
            if len(lines) < 105:
                lines.append(message)
    lines[3:3] = [f"Listings requests: {listing_stats.get('request_count', 0)}; incomplete Listings items: {listing_stats.get('incomplete_count', 0)}; campaign requests: {promo_stats.get('request_count', 0)}",
                   f"Items with promo evidence: {len(by_item)}; row changes {'previewed' if DEBUG else 'saved'}: {changes}; item write failures: {failures}"]
    try:
        unit_changes, unit_failures, unit_warnings = _refresh_promo_units(schema, observed, item_scopes)
        lines.insert(5, f"Promo unit rows {'previewed (existing rows only)' if DEBUG else 'updated'} from ERP: "
                        f"{unit_changes}; item count failures: {unit_failures}")
        lines.extend(unit_warnings)
        if unit_failures:
            errors.append(f"Promo unit refresh: {unit_failures} Item count failures.")
            errors.extend(unit_warnings)
    except Exception as exc:
        try:
            frappe.db.rollback()
        except Exception:
            pass
        message = (f"Promo unit refresh unavailable ({type(exc).__name__}: {str(exc)[:220]}); "
                   "inventory and prior promo lifecycle updates were not rolled back.")
        errors.append(message)
        lines.insert(5, message)
    _promo_history_log(lines, errors=errors)

# ──────────────────────────────────────────
# Scheduler wrapper
# ──────────────────────────────────────────
"""
frappe.call("eseller_suite.eseller_suite.doctype.amazon_sp_api_settings.amazon_sync_fba_inventory.run_daily_fba_inventory_sync")

NOTE:
You need to Manually Create Opening Stock Entries Before Running the Initial Sync
Go to Stock > Stock Transactions > Stock Entry > New
Set Stock Entry Type to "Material Receipt"
Set Target Warehouse to your relevant warehouses (Amazon FBA, Amazon FBA Inbound, Amazon FBA Prep Area
"""
def _fba_schedule_slot(now):
    if now.hour == MYI_REPORT_REQUEST_HOUR:
        return "myi-report"
    if now.hour == FBA_INVENTORY_SYNC_HOUR and now.minute >= FBA_INVENTORY_SYNC_MINUTE:
        return "inventory-sync"
    return None


def _enqueue_fba_schedule_slot(slot):
    now = datetime.now(MYI_SCHEDULE_TZ)
    if _fba_schedule_slot(now) != slot or (DEBUG and slot == "myi-report"):
        return {"status": "outside_pacific_window_or_disabled"}
    day = now.date().isoformat()
    # Frappe Cron runs the lightweight dispatcher on default. Keep Amazon API
    # and inventory work on the existing long queue, with a dated window check.
    job = frappe.enqueue(
        _run_scheduled_fba_slot, queue="long", job_id=f"fba-{slot}-{day}",
        deduplicate=True, slot=slot, scheduled_date=day,
    )
    return {"status": "queued" if job is not None else "already_queued"}


def schedule_myi_report_request():
    return _enqueue_fba_schedule_slot("myi-report")


def schedule_fba_inventory_sync():
    return _enqueue_fba_schedule_slot("inventory-sync")


def _run_scheduled_fba_slot(slot, scheduled_date):
    now = datetime.now(MYI_SCHEDULE_TZ)
    if now.date().isoformat() != scheduled_date or _fba_schedule_slot(now) != slot:
        frappe.logger("amazon_fba_inventory").warning(
            f"Skipped stale {slot} for Pacific date {scheduled_date}; worker reached it at {now.isoformat()}."
        )
        return {"status": "missed_pacific_window"}
    if DEBUG and slot == "myi-report":
        return {"status": "debug_report_request_disabled"}
    return _run_fba_inventory_slot(now)


@frappe.whitelist()
def run_daily_fba_inventory_sync():
    """Existing manual entry point; active mode observes the Pacific windows."""
    return _run_fba_inventory_slot(datetime.now(MYI_SCHEDULE_TZ))


def _run_fba_inventory_slot(now):
    if not DEBUG and _fba_schedule_slot(now) == "myi-report":
        try:
            repo = AmazonRepository("q3opu7c5ac")
            settings = repo.amz_setting
            marketplace_ids = parse_marketplaces(settings.custom_marketplace)
            request_manage_inventory_report(settings, marketplace_ids)
        except Exception as exc:
            _sync_error_section(
                f"{MYI_REPORT_REQUEST_HOUR:02d}:00 Pacific MYI ALL report request failed "
                f"({type(exc).__name__}: {exc}); "
                f"the {FBA_INVENTORY_SYNC_HOUR:02d}:{FBA_INVENTORY_SYNC_MINUTE:02d} Pacific inventory sync will still attempt to run.\n\n"
                f"{frappe.get_traceback()}",
                "FBA MYI Report Request Error",
            )
        return

    if not DEBUG and _fba_schedule_slot(now) != "inventory-sync":
        return
    
    with _sync_error_scope():
        try:
            frappe.get_doc("Amazon SP API Settings", "q3opu7c5ac")  # Load to ensure active
            process_fba_inventory(report_date=now.date())
            # Settle inventory before starting independent promo work.
            frappe.db.commit()
        except Exception:
            _sync_error_section(frappe.get_traceback(), "Daily FBA Inventory Sync Error")
            raise
        _run_promo_history_after_inventory()
