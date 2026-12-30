"""AFN notifications. Never commit, roll back or change a financial document here."""

import hashlib
import json

import frappe
from frappe.utils import get_url_to_form, now_datetime


def link(doctype, name):
    return f"{doctype} {name}  {get_url_to_form(doctype, name)}"


def _digest(value):
    return hashlib.sha256(json.dumps(value, default=str, sort_keys=True).encode()).hexdigest()


def notify(key, title, details, action, reference, *, evidence=None, retry=False):
    """Serialize concurrent notifications with the same key in the caller's transaction.

    Fingerprint stable evidence only. Changing age, a new stack trace or a different
    site URL should not look like a new accounting discrepancy.
    """
    name = _digest(key)
    signature = _digest([title, evidence if evidence is not None else details])
    now = now_datetime()
    frappe.db.sql("""
        INSERT INTO `tabAmazon AFN Alert State`
            (name, creation, modified, owner, modified_by, docstatus, idx, signature, occurrences)
        VALUES (%s, %s, %s, %s, %s, 0, 0, '', 0)
        ON DUPLICATE KEY UPDATE name=name
    """, (name, now, now, frappe.session.user, frappe.session.user))
    previous, count = frappe.db.sql("""
        SELECT signature, occurrences FROM `tabAmazon AFN Alert State` WHERE name=%s FOR UPDATE
    """, (name,))[0]
    if previous == signature and (not retry or count >= 3):
        return
    count = count + 1 if previous == signature else 1
    if count in (1, 3):
        if count == 3:
            title += " (3 consecutive failures)"
        frappe.log_error(
            title=title, message=f"{details}\n\nNext step\n{action}",
            reference_doctype=reference[0], reference_name=reference[1],
        )
    frappe.db.sql("""
        UPDATE `tabAmazon AFN Alert State` SET signature=%s, occurrences=%s, modified=%s WHERE name=%s
    """, (signature, count, now, name))


def resolved(keys):
    """Rearm a resolved condition without removing its Error Log history."""
    names = tuple(sorted({_digest(key) for key in keys}))
    if names:
        # Avoid locking hundreds of absent primary keys on a normal successful run.
        active = frappe.db.sql("SELECT name FROM `tabAmazon AFN Alert State` WHERE name IN %s", (names,))
        if active:
            frappe.db.sql("DELETE FROM `tabAmazon AFN Alert State` WHERE name IN %s",
                          (tuple(row[0] for row in active),))


def sync_review(doc, method=None):
    """Mirror new, operator-actionable sync records. Never copy payloads into Error Log."""
    reason = doc.remarks or ""
    if not (reason.startswith(("AFN finance", "AFN order items", "Check the existing Amazon AFN",
                               "AFN separate-fee manual review")) or "AFN net-negative diagnostics" in reason):
        return
    oid = doc.amazon_order_id
    lines = [f"Amazon order {oid}", link(doc.doctype, doc.name), reason]
    for so in frappe.get_all("Sales Order", filters={"amazon_order_id": oid, "fulfillment_channel": "AFN"},
                             fields=["name", "company", "currency", "creation"], limit_page_length=5):
        lines.append(f"{so.company}  {so.currency}  Created {so.creation}  {link('Sales Order', so.name)}")
    if "fields" in reason:
        action = "Verify custom_amazon_fee_snapshot, custom_amazon_fee_status and custom_amazon_fee_last_retry on Sales Order before retrying import."
    elif "separate-fee" in reason or "net-negative" in reason:
        action = "Compare the fee snapshot with the linked fee journal and Amazon. Check for an existing posting before retry."
    else:
        action = ("Compare Amazon shipment quantities, principal, currency and charges with the Sales Order fee snapshot. "
                  "Verify the order link before an explicit importer retry. Do not force-submit an incomplete order.")
    # The importer already creates only one failure record per order and reason.
    frappe.log_error(title="Amazon AFN Order Review", message="\n".join(lines + ["", "Next step", action]),
                     reference_doctype=doc.doctype, reference_name=doc.name)


def invoice_review(invoice, message, failure):
    """Called only for a new or changed failure. Scope through the actual order links."""
    orders = frappe.db.sql("""
        SELECT DISTINCT so.name, so.amazon_order_id, so.company, so.currency
          FROM `tabSales Invoice Item` i JOIN `tabSales Order` so ON so.name=i.sales_order
         WHERE i.parent=%s AND so.fulfillment_channel='AFN'
    """, (invoice,), as_dict=True)
    lines = [link("Sales Invoice", invoice), link("Amazon Failed Invoice Record", failure)]
    if not orders:
        si = frappe.db.get_value("Sales Invoice", invoice,
                                 ["fulfillment_channel", "company", "currency", "amazon_order_id"], as_dict=True)
        if not message.startswith("AFN ") and (not si or si.fulfillment_channel != "AFN"):
            return
        if si:
            lines.append(f"{si.company}  {si.currency}  Amazon order {si.amazon_order_id}  Check missing order links.")
    lines.extend(f"{so.company}  {so.currency}  Amazon order {so.amazon_order_id}  {link('Sales Order', so.name)}"
                 for so in orders)
    lines.extend([message[:1500], "", "Next step",
                  "Verify one submitted source order, matching items, currency, charges, fee journal and advances. "
                  "Check submission status before retrying. Do not create a second invoice."])
    frappe.log_error(title="Amazon AFN Invoice Review", message="\n".join(lines),
                     reference_doctype="Sales Invoice", reference_name=invoice)


def settlement_review(settings, oid, orders, records, title, issues, *, retry=False):
    """Provide the exact documents and the signed amounts without dumping Frappe locals."""
    lines = [f"Company {settings.company} | Amazon order {oid}", link("Amazon SP API Settings", settings.name),
             title, *issues]
    for so in orders:
        lines.append(f"{link('Sales Order', so.name)}  {so.currency}  Status {so.docstatus}")
        if so.custom_amazon_fee_je:
            lines.append(f"Separate fees  {link('Journal Entry', so.custom_amazon_fee_je)}")
    if not orders:
        lines.append("No matching Sales Order found.")
    if any(issue.startswith(("5315-02 ", "5315-03 ")) for issue in issues):
        lines.append("5315-02 = fulfillment, 5315-03 = commission. Compare fees across all shipments. "
                     "An invoice created before the final shipment may omit fees. Base amounts use company currency.")
    invoices = frappe.db.sql("""
        SELECT s.name, s.currency, s.outstanding_amount, s.docstatus
          FROM `tabSales Invoice` s WHERE s.amazon_order_id=%s AND s.company=%s AND s.is_return=0
         ORDER BY s.name
    """, (oid, settings.company), as_dict=True)
    if orders:
        # An invoice may have lost the Amazon ID while retaining a source order link.
        linked = frappe.db.sql("""
            SELECT DISTINCT s.name, s.currency, s.outstanding_amount, s.docstatus
              FROM `tabSales Invoice Item` i JOIN `tabSales Invoice` s ON s.name=i.parent
             WHERE i.sales_order IN %s AND s.company=%s AND s.is_return=0
               AND COALESCE(s.amazon_order_id, '')<>%s ORDER BY s.name
        """, (tuple(o.name for o in orders), settings.company, oid), as_dict=True)
        for si in linked:
            lines.append(f"Missing or different Amazon order ID on linked invoice {si.name}. Verify before retry.")
        invoices.extend(linked)
    for si in invoices:
        lines.append(f"{link('Sales Invoice', si.name)}  Status {si.docstatus}  "
                     f"Outstanding {si.outstanding_amount or 0:.2f} {si.currency}")
    if not invoices:
        lines.append("No invoice with this Amazon order ID. Check invoice links through Sales Order items.")
    lines.append("Document status 0 = draft, 1 = submitted, 2 = cancelled. Amazon fees are signed.")
    for row in records:
        lines.extend([f"Report {row.report_id}  Captured {row.creation}  {row.currency}  "
                      f"Principal {row.principal:.2f}  Fulfillment {row.fulfillment:.2f}  "
                      f"Commission {row.commission:.2f}  Net {row.net:.2f}",
                      link("Journal Entry", row.journal_entry), link("Amazon AFN Settlement", row.name)])
    if retry:
        action = "Check the worker error and database availability. Pending rows retry automatically."
    elif "Partial" in title:
        action = "Compare remaining shipments with later reports and adjustments. Verify missing imports before any correction."
    elif "Pending" in title:
        action = ("Check the settlement journal and invoice submission, order ID and fee snapshot hold reason. "
                  "Check Amazon Failed Sync Record and Amazon Failed Invoice Record. The worker will retry.")
    else:
        action = ("Compare shipment events and reports with the invoice charges and any separate fee journal. "
                  "Verify customer, currency, existing allocations and remaining advances before correcting links. "
                  "Review requires manual follow-up. No automatic fee correction.")
    action += " Check for prior allocations before retrying. Do not duplicate the payment."
    reference = next((r for r in reversed(records) if r.get("status") == "Pending"), records[-1])
    notify((settings.name, oid, title), title, "\n".join(lines), action,
           ("Amazon AFN Settlement", reference.name),
           evidence=[issues, sorted(row.name for row in records), sorted(so.name for so in orders),
                     [(si.name, si.docstatus, si.outstanding_amount) for si in invoices]], retry=retry)
