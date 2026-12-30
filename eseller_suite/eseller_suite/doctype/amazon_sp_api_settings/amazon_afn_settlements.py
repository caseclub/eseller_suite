"""Reconcile new AFN orders from local settlement evidence, independent of report discovery."""

from collections import Counter, defaultdict
from decimal import Decimal

import frappe
from frappe.utils import now_datetime

from . import amazon_afn_fee_accounting as accounting
from .amazon_afn_finance import CENT, SALE_FEES, amount, fee_differences, marker, posted_fees
from .amazon_settlement_fees import SALES_TYPES, is_canonical_amazon_order_id

DOCTYPE = "Amazon AFN Settlement"
BATCH = 500
MAX_ADVANCE_ORDERS = 25


def _sales(rows):
    sales = defaultdict(Counter)
    for row in rows:
        oid = (row.get("order-id") or "").strip()
        if not is_canonical_amazon_order_id(oid):
            continue
        if (row.get("transaction-type") or "").strip().lower() not in SALES_TYPES:
            continue
        kind = (row.get("amount-type") or "").strip().upper()
        label = (row.get("amount-description") or "").strip().upper()
        value = amount(row["amount"])
        sales[oid]["net"] += value
        if (label == "PRINCIPAL" and kind in ("", "ITEMPRICE", "ITEM PRICE", "PRINCIPAL")) or (
            kind == "PRINCIPAL" and not label
        ):
            sales[oid]["principal"] += value
        elif label in SALE_FEES:
            sales[oid][SALE_FEES[label]] += value
    return sales


def _eligible(order, settings):
    check = marker(order) or {}
    return (
        order.fulfillment_channel == "AFN" and check.get("settings") == settings.name
        and check.get("order") == order.amazon_order_id and order.company == settings.company
    )


def _orders(settings, ids):
    result = defaultdict(list)
    if ids:
        for order in frappe.get_all(
            "Sales Order",
            filters={"company": settings.company, "amazon_order_id": ["in", list(ids)]},
            fields=["name", "company", "amazon_order_id", "docstatus", "currency", "conversion_rate",
                    "fulfillment_channel", "custom_amazon_fee_snapshot", "custom_amazon_fee_accounting",
                    "custom_amazon_fee_je"],
        ):
            result[order.amazon_order_id].append(order)
    return result


def capture_sales(settings, je, rows):
    """Store one immutable total per sale and new JE in the draft insert transaction.

    A first payment can precede even the Orders API's Shipped status. Retain evidence for
    unseen IDs, but it cannot authorize a payment without a newly marked SO and linked SI.
    """
    sales = _sales(rows)
    if not sales:
        return
    orders = _orders(settings, sales)
    unseen = set(sales) - set(orders)
    # A standalone historical invoice must not enroll an old sale.
    existing = set(frappe.get_all(
        "Sales Invoice", filters={"company": settings.company, "amazon_order_id": ["in", list(unseen)]},
        pluck="amazon_order_id",
    )) if unseen else set()
    now = now_datetime()
    records = []
    for oid, sums in sales.items():
        if oid in existing:
            continue
        if orders[oid] and (len(orders[oid]) != 1 or not _eligible(orders[oid][0], settings)):
            continue
        records.append((
            f"{je.name}-{oid}", now, now, frappe.session.user, frappe.session.user,
            settings.name, settings.company, je.name, str(je.cheque_no), oid,
            je.accounts[0].account_currency, sums["principal"], sums["5315-02"],
            sums["5315-03"], sums["net"], "Pending",
        ))
    if records:
        frappe.db.bulk_insert(
            DOCTYPE,
            fields=["name", "creation", "modified", "owner", "modified_by", "settings", "company",
                    "journal_entry", "report_id", "amazon_order_id", "currency", "principal",
                    "fulfillment", "commission", "net", "status"],
            values=records, chunk_size=500,
        )


def managed_sales(settings, journal, ids):
    """Exclude only enrolled positive credits from the legacy four-report late pass."""
    if not ids:
        return set()
    tracked = frappe.get_all(
        DOCTYPE, filters={"settings": settings.name, "company": settings.company, "journal_entry": journal,
                          "amazon_order_id": ["in", list(ids)]}, pluck="amazon_order_id",
    )
    return {oid for oid, matches in _orders(settings, tracked).items()
            if any(_eligible(order, settings) for order in matches)}


def _history(settings, ids):
    # Include earlier checked rows. A new report triggers a fresh cumulative comparison.
    history = defaultdict(list)
    for row in frappe.db.sql("""
        SELECT a.name, a.amazon_order_id, a.journal_entry, a.report_id, a.currency, a.net,
               a.fulfillment, a.commission, a.principal, a.status, j.cheque_no
          FROM `tabAmazon AFN Settlement` a JOIN `tabJournal Entry` j ON j.name=a.journal_entry
         WHERE a.settings=%s AND a.company=%s AND j.company=a.company AND j.docstatus=1
           AND a.amazon_order_id IN %s
         ORDER BY j.posting_date, j.name
    """, (settings.name, settings.company, tuple(ids)), as_dict=True):
        history[row.amazon_order_id].append(row)
    return history


def _totals(history, currency):
    reports = set()
    totals = Counter()
    for row in history:
        if row.currency != currency:
            raise ValueError("settlement currency mismatch")
        if not row.report_id or row.report_id != row.cheque_no or row.report_id in reports:
            raise ValueError("duplicate or inconsistent settlement reference")
        reports.add(row.report_id)
        totals["principal"] += amount(row.principal)
        totals["5315-02"] += amount(row.fulfillment)
        totals["5315-03"] += amount(row.commission)
    return totals


def _open_credits(history):
    # Filter in bulk before taking locks. Re-read all payment data inside the transaction.
    journals = {r.journal_entry for records in history.values() for r in records if r.net > 0}
    if not journals:
        return set()
    return set(frappe.db.sql("""
        SELECT DISTINCT parent, amazon_order_id FROM `tabJournal Entry Account`
         WHERE parent IN %s AND amazon_order_id IN %s AND custom_amazon_line_kind=%s
           AND party_type='Customer' AND credit_in_account_currency>0
           AND COALESCE(reference_type,'')='' AND COALESCE(reference_name,'')=''
    """, (tuple(journals), tuple(history), accounting.LINE_KIND_SETTLEMENT_SALE)))


def _allocate(settings, order, invoice, record):
    """One fresh transaction per positive sale. Lock in the same order as JE finalization."""
    oid = order.amazon_order_id
    journal = record.journal_entry
    frappe.db.commit()  # end discovery snapshot before any locking reads
    # Lock by primary key. A locking scan by cheque_no can otherwise block unrelated journals.
    docs = frappe.db.sql("""
        SELECT name FROM `tabJournal Entry` WHERE name=%s AND company=%s AND cheque_no=%s
          AND docstatus=1 FOR UPDATE
    """, (journal, settings.company, record.report_id))
    if not docs:
        raise ValueError("settlement cancelled or duplicate report")
    invoices = frappe.db.sql("""
        SELECT name, company, currency, customer, debit_to, conversion_rate, posting_date,
               outstanding_amount, amazon_order_id FROM `tabSales Invoice`
         WHERE name=%s AND docstatus=1 AND is_return=0 FOR UPDATE
    """, (invoice,), as_dict=True)
    if not invoices:
        raise ValueError("invoice no longer submitted")
    si = invoices[0]
    live = frappe.db.sql("""
        SELECT company, amazon_order_id, fulfillment_channel, currency, custom_amazon_fee_snapshot
          FROM `tabSales Order` WHERE name=%s AND docstatus=1 FOR UPDATE
    """, (order.name,), as_dict=True)
    if (not live or not _eligible(live[0], settings) or marker(live[0]).get("hold")
            or live[0].amazon_order_id != oid or si.amazon_order_id != oid or si.company != settings.company
            or si.currency != live[0].currency or si.currency != record.currency
            or accounting._account_currency(si.debit_to, si.company) != si.currency):
        raise ValueError("order, invoice or currency mismatch")
    if si.conversion_rate <= 0:
        raise ValueError("invalid invoice exchange rate")
    duplicate = frappe.db.sql("""
        SELECT name FROM `tabJournal Entry` WHERE company=%s AND cheque_no=%s
          AND docstatus=1 AND name<>%s LIMIT 1
    """, (settings.company, record.report_id, journal))
    if duplicate:
        raise ValueError("duplicate report")
    siblings = frappe.db.sql("""
        SELECT name FROM `tabSales Invoice`
         WHERE company=%s AND amazon_order_id=%s AND docstatus=1 AND is_return=0
    """, (settings.company, oid))
    if len(siblings) != 1 or siblings[0][0] != invoice:
        raise ValueError("ambiguous Amazon invoice")
    links = frappe.db.sql("""
        SELECT DISTINCT sales_order FROM `tabSales Invoice Item` WHERE parent=%s
    """, (invoice,))
    if len(links) != 1 or links[0][0] != order.name:
        raise ValueError("ambiguous invoice lineage")

    lines = frappe.db.sql("""
        SELECT name, account, account_currency, party_type, party, exchange_rate, is_advance,
               debit_in_account_currency, credit_in_account_currency, reference_type, reference_name,
               cost_center FROM `tabJournal Entry Account`
         WHERE parent=%s AND amazon_order_id=%s AND custom_amazon_line_kind=%s
           AND docstatus=1 ORDER BY idx FOR UPDATE
    """, (journal, oid, accounting.LINE_KIND_SETTLEMENT_SALE), as_dict=True)
    credits = []
    credited = Decimal(0)
    for line in lines:
        if (line.party_type != "Customer" or line.party != si.customer or line.account != si.debit_to
                or line.account_currency != si.currency or line.debit_in_account_currency
                or line.credit_in_account_currency <= 0 or line.exchange_rate <= 0):
            raise ValueError("sale does not match the invoice receivable")
        if not line.reference_type and not line.reference_name:
            credits.append(line)
        elif line.reference_type != "Sales Invoice" or line.reference_name != invoice:
            raise ValueError("sale already allocated elsewhere")
        else:
            credited += amount(line.credit_in_account_currency)
    if not credits:
        if credited != amount(record.net):
            raise ValueError("missing or changed settlement credit")
        frappe.db.commit()
        return  # already consumed by a concurrent worker
    remaining = amount(record.net) - credited
    if len(credits) != 1 or remaining != amount(credits[0].credit_in_account_currency):
        raise ValueError("ambiguous or changed settlement credit")
    row = credits[0]
    if str(row.is_advance) not in ("Yes", "1", "True"):
        raise ValueError("unreferenced credit is not an advance")
    apply = min(remaining, amount(si.outstanding_amount))
    if apply < CENT:
        frappe.db.commit()
        return "unapplied excess on a paid invoice"
    receivable = frappe._dict(account=si.debit_to, customer=si.customer, account_currency=si.currency,
                              company_currency=accounting._company_currency(si.company))
    args, reason = accounting._build_reconcile_args(
        fee_je=journal, credit_row=row, against_type="Sales Invoice", against_name=invoice,
        apply=float(apply), invoice_rate=si.conversion_rate, invoice_posting_date=si.posting_date,
        receivable=receivable, company=si.company,
    )
    if args is None:
        raise ValueError(reason)
    ok, reason = accounting._reconcile(args, commit=False)
    if not ok:
        raise RuntimeError(reason)
    frappe.db.commit()
    if remaining > apply:
        return f"{remaining - apply:.2f} {si.currency} excess left unallocated"


def _review_order(settings, order, history, invoices, by_invoice, journals, open_credits):
    oid = order.amazon_order_id
    linked = invoices.get(order.name, [])
    if not order.docstatus or marker(order).get("hold"):
        return "Pending", []
    if len(linked) != 1 or linked[0][1] != order.currency:
        raise ValueError("missing or ambiguous invoice link or conflicting currency")
    si = linked[0][0]
    totals = _totals(history, order.currency)
    expected = amount(marker(order)["principal"]).quantize(CENT)
    if totals["principal"] > expected + CENT:
        raise ValueError(f"cumulative principal {totals['principal']} exceeds {expected}")
    issues = []
    for record in history:
        if record.status == "Pending" and record.net > 0 and (record.journal_entry, oid) in open_credits:
            issue = _allocate(settings, order, si, record)
            if issue:
                issues.append(f"{record.report_id} / {si}: {issue}")

    # Payment status cannot establish shipment coverage. A fee shortfall can itself
    # leave an otherwise fully settled invoice outstanding.
    if totals["principal"] < expected:
        return ("Review" if issues else "Partial"), issues
    issues.extend(fee_differences(order, si, totals, by_invoice, journals))
    return ("Review" if issues else "Checked"), issues


def _process_batch(settings):
    # A pending row is actionable only once both the settlement and an invoice exist.
    # Late submissions remain discoverable without a date or report count cutoff.
    ids = [row[0] for row in frappe.db.sql("""
        SELECT a.amazon_order_id
          FROM `tabAmazon AFN Settlement` a JOIN `tabJournal Entry` j ON j.name=a.journal_entry
         WHERE a.status='Pending' AND a.settings=%s AND a.company=%s AND j.docstatus=1
           AND a.amazon_order_id IN (SELECT amazon_order_id FROM `tabSales Invoice`
                                    WHERE company=%s AND docstatus=1 AND is_return=0)
         GROUP BY a.amazon_order_id ORDER BY MIN(a.modified), a.amazon_order_id LIMIT %s
    """, (settings.name, settings.company, settings.company, BATCH))]
    if not ids:
        return
    matches = _orders(settings, ids)
    orders = [o for group in matches.values() for o in group if _eligible(o, settings)]
    history = _history(settings, ids)
    open_credits = _open_credits(history)
    posted = posted_fees(orders, settings.company) if orders else None
    outcomes = defaultdict(list)
    reviews = []
    advance_orders = 0
    for oid in ids:
        records = history[oid]
        pending = [r.name for r in records if r.status == "Pending"]
        if not pending:
            continue
        eligible = [o for o in matches[oid] if _eligible(o, settings)]
        if not eligible:
            outcomes["Pending"].extend(pending)
            continue
        if any(r.status == "Pending" and (r.journal_entry, oid) in open_credits for r in records):
            if advance_orders >= MAX_ADVANCE_ORDERS:
                continue
            advance_orders += 1
        try:
            if len(matches[oid]) != 1 or eligible[0].docstatus == 2:
                raise ValueError("ambiguous or cancelled Sales Order")
            status, issues = _review_order(settings, eligible[0], records, *posted, open_credits)
        except ValueError as exc:
            frappe.db.rollback()
            status, issues = "Review", [str(exc)]
        except Exception:
            frappe.db.rollback()
            status, issues = "Pending", [frappe.get_traceback()]
        if issues:
            reports = ", ".join(r.report_id for r in records)
            reviews.append(f"{oid} / {eligible[0].name} / {reports}: " + " | ".join(issues))
        outcomes[status].extend(pending)
        if status == "Checked":
            outcomes[status].extend(r.name for r in records if r.status == "Partial")
    # Only acknowledge the exact rows read above. A later report always
    # schedules a new evaluation, including when it carries only a fee correction.
    for status, names in outcomes.items():
        if names:
            frappe.db.sql("""
                UPDATE `tabAmazon AFN Settlement` SET status=%s, modified=%s
                 WHERE name IN %s AND (status='Pending' OR (status='Partial' AND %s='Checked'))
            """, (status, now_datetime(), tuple(names), status))
    for i in range(0, len(reviews), 25):
        frappe.log_error(title="Amazon AFN Settlement Fee Review", message="\n".join(reviews[i:i + 25]))
    frappe.db.commit()


def reconcile_pending():
    """Hourly long worker. Never create invoices, settlement payments or repair journals."""
    for settings in frappe.get_all("Amazon SP API Settings", filters={"is_active": 1, "enable_sync": 1},
                                   fields=["name", "company"]):
        try:
            _process_batch(settings)
        except Exception:
            frappe.db.rollback()
            frappe.log_error(title="Amazon AFN Fee Check Failed", message=frappe.get_traceback())
