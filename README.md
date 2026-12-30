# eSeller Suite (Forked and Enhanced for Amazon Integration with ERPNext)

This is a **forked and heavily modified version** of the original [efeone/eseller_suite](https://github.com/efeone/eseller_suite) repository. The original project is an e-commerce integration suite for ERPNext, but this fork focuses on **drastic improvements to Amazon Seller Central integrations**, including settlement reconciliation, FBA inventory syncing, and Amazon Pay processing. These changes make it more robust, idempotent, and suitable for high-volume Amazon sellers using ERPNext.

If you're looking for enhanced Amazon-SP-API-based tools for ERPNext (e.g., automated journal entries, refunds, inventory reconciliation, and payment transfers), this fork is optimized for that. It preserves core functionality from the original while overhauling key scripts for better error handling, performance, and compliance with Amazon's APIs.

## Key Changes from the Original Repo
This fork introduces **drastic modifications** to the core logic in several files, based on real-world usage and debugging. Highlights include:
- **amazon_process_settlement_report.py**: 
  - [Settlement fee classification](#settlement-fee-classification) supports legacy and current V2 fee labels, signed reversals and grouped diagnostics.
  - Enhanced idempotency for refunds and cancellations (e.g., handles concurrent cancellations, legacy adjustments, and stricter duplicate checks).
  - Improved handling of multi-currency settlements, exchange rates, and late document allocations.
  - Added queuing for journal entry finalization with rounding adjustments.
  - Better filtering and sorting of reports using `after_date` and internal settlement dates.
  - Decryption and decompression for encrypted reports.
  - Shortening of remarks in GL/Payment Ledger Entries to reduce database bloat.
- **amazon_sync_fba_inventory.py**:
  - Daily (scheduled at 8 AM) FBA inventory sync with aggregation across marketplaces.
  - Handles inbound inventory transfers and reconciliations, skipping non-stock items.
  - Improved error handling for negative stock, zero valuations, and batch/serial items.
  - Throttling to avoid API rate limits.
- **amazon_pay_process_settlement_report.py**:
  - Processes Amazon Pay settlements for fees and transfers.
  - Creates consolidated journal entries for pending fees and payment entries for net transfers.
  - Checks account balances before creating entries to prevent overdrafts.
  - Scheduled to run daily at 1 AM.
- **General Improvements**:
  - Better logging, debugging toggles, and timezone-aware scheduling.
  - Compatibility with ERPNext v14/v15 (tested on Python 3.12).
  - Removal of noisy errors and addition of retries for locked documents.
  - No external package installations required (uses ERPNext's built-in libs like pycryptodome).

These changes make the app more reliable for production use, especially for sellers dealing with refunds, multi-marketplace inventory, and automated accounting in ERPNext.

## Features
- **Amazon Settlement Reconciliation**: Automates processing of V2 settlement reports via Amazon's Reports API. Handles orders, refunds, fees, promotions, and creates/cancels Sales Invoices, Credit Notes, and Journal Entries in ERPNext.
- **FBA Inventory Sync**: Daily synchronization of Fulfillable By Amazon (FBA) inventory levels to ERPNext warehouses, including inbound transfers and stock reconciliations.
- **Amazon Pay Settlements**: Processes pay settlement reports to create journal entries for fees and payment entries for bank transfers.
- **Idempotency and Error Resilience**: Prevents duplicates, handles concurrent operations, and logs errors without crashing.
- **Scheduling**: Built-in hooks for daily/hourly runs via ERPNext's scheduler.
- **Multi-Currency Support**: Uses ERPNext's exchange rates for accurate accounting.
- **Debug Mode**: Toggleable for testing without affecting production schedules.

## Prerequisites
- ERPNext v14 or v15 installed and running.
- Amazon Seller Central account with SP-API access (including Reports, Inventory, and Finances roles).
- Custom fields/doctypes from the original eSeller Suite app (this fork assumes they're installed).
- Python libraries like `pycryptodome`, `requests`, `pytz` (already in ERPNext environments).

### ERPNext v15 Sales Invoice mapping

When [the eSeller Sales Order override](eseller_suite/eseller_suite/custom_script/sales_order/sales_order.py) handles invoice mapping, the third argument is the ERPNext mapping options dictionary or JSON string. A nonempty `filtered_children` list restricts eligible lines to those Sales Order Item names. Missing or empty lists retain all eligible lines. Invalid selections stop mapping. The public mapper checks permissions. Only the internal AFN submission path uses the private mapper with the permission override.

[Workflow Automation](https://github.com/caseclub/workflow_automation/blob/latest_release/workflow_automation/hooks.py) registers the same upstream route. Frappe uses the last registered override. Check which app handles the route on the staging site. This change leaves hook order unchanged.

On staging, map a submitted order with two billable lines and select one. Verify the invoice contains only that row, carries the Amazon fields and excludes fully billed rows. Repeat without filters and with insufficient permissions. Confirm an AFN submission still creates its draft. No migration or new fields are required.

### Stock Entry history on ERPNext v15

The FBA reconciliation trace reads the optional `Stock Entry.custom_wa_work_order` installed by [Workflow Automation](https://github.com/caseclub/workflow_automation/blob/latest_release/docs/features/manufacturing/README.md) for Material Transfer and Material Receipt. Older rows still use `work_order`. Conflicting links remain unresolved. Only a qualifying native Manufacture row can confirm finished output. The link does not change stock calculations, allocation, posting or scheduling.

This reader can ship before the Workflow Automation migration. Check the compact trace with legacy, migrated, conflicting and missing links on the same exact ledger child. Confirm that ordinary transfers never become verified manufacturing receipts.

### ERPNext v15 stock balance compatibility

Both [the Sales Order override](eseller_suite/eseller_suite/custom_script/sales_order/sales_order.py) and [the Amazon invoice helper](eseller_suite/eseller_suite/doctype/amazon_sp_api_settings/sales_order.py) import `get_stock_balance` from `erpnext.stock.utils`. Newer v15 releases no longer expose it through `stock_ledger`. Keep the item code, warehouse and invoice posting date together when checking stock. The submitting user needs the applicable Item and Warehouse permissions.

During a staging upgrade, check the migration log for skipped fixtures even if Bench finishes successfully. A failed Sales Order import can interrupt another app’s custom field sync. When WooCommerce Fusion is installed, compare its `fixtures/custom_field.json` entries with the restored Custom Field records by DocType, field name and field type.

## Installation
1. **Clone the Repository**:
   ```
   git clone https://github.com/caseclub/eseller_suite.git
   cd eseller_suite
   ```

2. **Install the App in ERPNext**:
   From your ERPNext bench directory:
   ```
   bench get-app https://github.com/caseclub/eseller_suite
   bench --site your-site-name install-app eseller_suite
   bench migrate
   ```

3. **Configure Amazon SP-API Settings**:
   - Go to ERPNext > Amazon SP API Settings > Create a new document.
   - Fill in your Amazon credentials: Access Key ID, Secret Key, Refresh Token, etc.
   - Set custom fields like warehouses (e.g., `afn_warehouse`, `custom_amazon_inbound_warehouse`), accounts (e.g., `custom_amazon_usd_clearing_account`), and marketplaces.
   - Enable scheduling in hooks.py (already included).

4. **Enable Scheduler**:
   Ensure ERPNext's background jobs are running: `bench start-scheduler`.

## Usage
### Running Manually (for Testing)
- Settlement Processing: `frappe.call("eseller_suite.eseller_suite.doctype.amazon_sp_api_settings.amazon_process_settlement_report.process_settlements")`
- FBA Inventory Sync: `frappe.call("eseller_suite.eseller_suite.doctype.amazon_sp_api_settings.amazon_sync_fba_inventory.process_fba_inventory")`
- Amazon Pay Settlements: `frappe.call("eseller_suite.eseller_suite.doctype.amazon_sp_api_settings.amazon_pay_process_settlement_report.process_settlement_reports")`

### Scheduled Runs
- Settlements: Runs daily via `run_daily_settlement_sync()` (processes newest reports).
- FBA Inventory: Runs hourly but executes only at 8 AM system time.
- Amazon Pay: Runs hourly but executes only at 1 AM system time.

### Debugging
- Set `DEBUG = True` in the scripts to enable verbose prints.
- Check ERPNext logs for errors (e.g., `frappe.log_error` calls).

### Customization
- Adjust `after_date` in settings to filter reports.
- Modify warehouse/account mappings in `get_currency_accounts_map()`.

### Amazon tax accounts

New orders and refund credit notes use the same company-specific mapping in `amazon_tax_accounts.py`. Under **2115 – Amazon Sales Tax Payable**, use active USD liability ledgers with these account numbers and names. Enter the number separately from Account Name. ERPNext supplies the company suffix.

| Account number | Account Name | Case Club setup |
| --- | --- | --- |
| 2115-01 | Amazon Tax | Existing |
| 2115-02 | Amazon MarketplaceFacilitatorTax-Principal | Existing |
| 2115-03 | Amazon GiftWrapTax | Existing |
| 2115-04 | Amazon ShippingTax | Existing |
| 2115-05 | Amazon LowValueGoodsTax-Principal | Add |
| 2115-06 | Amazon LowValueGoodsTax-Shipping | Add |
| 2115-07 | Amazon MarketplaceFacilitatorTax-Other | Add |
| 2115-08 | Amazon MarketplaceFacilitatorTax-Shipping | Add |
| 2115-09 | Amazon MarketplaceFacilitatorVAT-Principal | Add |
| 2115-10 | Amazon MarketplaceFacilitatorVAT-Shipping | Add |

Keep 5315-20 through 5315-25 for historical records. Create the six new ledgers between import runs, with the updated code active before imports resume. Older workers select accounts by name and can encounter both ledgers. There is no migration, balance transfer or reposting. A new refund uses the liability mapping even if the original sale predates rollout. Historical MFN repair skips differences involving these six new ledgers.

The order importer and credit note worker verify only the accounts a transaction uses. Missing, duplicate, disabled or misconfigured accounts and unrecognized tax or withholding labels defer the affected order or refund. Check **Amazon Tax Account Review** or **Amazon Settlement Refund Blocked** in Error Log. After correcting setup, retry the affected order from Amazon Failed Sync Record or let the settlement retry the refund. The separate MarketplaceFacilitatorRegulatoryFee-Principal credit keeps its existing regulatory fee account.

For regression review on an isolated bench, leave both the old and new ledgers present. Import an order with ShippingTax and MarketplaceFacilitatorTax-Shipping, then refund it. Verify opposite signed amounts in 2115-04 and 2115-08 on each document, unchanged totals and no new 5315-23 posting. Disable 2115-08 on the bench and confirm that this order defers while unrelated orders continue. Repeat with an unfamiliar withholding label and verify no expense account is created.

### Settlement fee classification

On the first pass, `amazon_process_settlement_report.py` uses `amazon_settlement_fees.py` to assign each row once. Orders, refunds and their retrocharges with an order ID stay in the receivable calculation. This includes shipping chargebacks and refund commissions. Refund retrocharges also participate in late allocation and AFN debit identification.

| Report detail | Posting |
| --- | --- |
| Monthly storage, inbound placement, removal return, disposal and liquidation | Existing Amazon SP API Settings links for each fee |
| Non-apparel and non-shoe customer returns processing by ASIN and period | 5315-29 Amazon Return Rate Adjustment |
| Subscription Fee | 5315-30 Amazon Subscription Fee |
| Inbound Defect Fee for shipments delivered to the wrong location | 5315-31 Amazon Inbound Defect Fee |
| Inbound Transportation Fee, including adjustments and reversals | Configured inbound transportation account |
| FBA Long Term Storage Fee (Base or Base fee) | Configured storage renewal billing account, shared with StorageRenewalBilling |
| COMPENSATED_CLAWBACK | Configured compensated clawback account, with 5315-17 Amazon Compensated-Clawback as fallback |
| Other inventory reimbursements and their reversals | Configured reimbursement account |

The processor recognizes specific FBAFees amount types with Base or Base fee descriptions, including removal IDs that resemble customer orders. Legacy fee descriptions retain the customer order ID guard. Fee credits reverse the same expense. For adjustments, reversals and wrong-location fees, the processor checks the other-transaction row against the expected amount type and description. Other defect reasons remain visible for review.

Numbered settlement fee lookups require the matching account name and an enabled, non-group USD expense account in the settlement company. They never create accounts. Before rollout, check these ledgers and the links in Amazon SP API Settings. To group long-term and monthly storage under 5315-13, point both storage renewal billing and storage fee to that account. No new custom fields are required.

Review **Amazon Settlement Fee Review** in Error Log for missing mappings, unknown activity or a nonzero miscellaneous balance. It summarizes up to 20 groups per report, including rows without order IDs and offsetting unknowns. Only the remaining balance posts to the configured miscellaneous account. The processor does not rebuild existing settlement journals.

For regression review, reconcile a new report against the payout in an isolated bench. Check that both fee formats use the same ledger, reversals reduce expenses, and a fully mapped USD report has no miscellaneous line. Check that a wrong-location charge reaches 5315-31 and that a missing defect account leaves only that charge for review. Repeat the report to verify that late allocation creates no second settlement journal.

### Amazon refund credit notes

For new credit notes, the first settlement pass and late allocation use the same checks. Only merchandise Principal rows determine the returned product amount and quantity. Amazon Tax and MarketplaceFacilitatorTax-Principal post separately to their existing company ledgers (2115-01 and 2115-02 at Case Club). Shipping, VAT, low-value goods tax, commissions and other signed charges stay separate, including offsets without a SKU. Missing tax or VAT ledgers require review. The worker does not create a tax ledger under fees.

New refunds reverse Amazon `Shipping` and `ShippingCharge` on **5315-01 Amazon ShippingCharge**, including refunds against older sales. The worker requires one active USD expense ledger with that number and name for the invoice company. If the original invoice identifies a different shipping account or the ledger fails validation, the refund waits for review. Keep the unnumbered `Amazon SHIPPING` account for historical postings. Existing credit notes stay unchanged.

On an isolated bench, refund a sale with a 47.44 shipping charge and a −47.44 chargeback. Verify −47.44 on 5315-01 and +47.44 on 5315-09, with no change to the refund total. Repeat with shipping tax, a promotion and a retry. Confirm a conflicting original shipping account blocks only that refund.

The worker uses the quantity on merchandise rows, preferring quantity-refunded over quantity-purchased. If omitted, it can use a full return, an exact unit count at the billed rate, or a partial refund of one billed unit. Ambiguous quantities and unmatched items require review. A partial monetary refund reduces the unit rate. When cents cannot divide evenly across units, two lines share the total (for example, two units at 33.33 and one at 33.34). These financial returns do not move stock.

The maximum difference is **0.01 in the invoice currency** (USD, CAD or MXN) per SKU, charge account, merchandise total and credit note total. The worker checks ERPNext's calculated values before submission and verifies them again before commit. The separate USD 1.00 journal rounding limit cannot override this check.

Check **Amazon Settlement Refund Blocked** in Error Log for the order, invoice, report and reason. Compare Amazon's signed refund rows with the original invoice and account mappings. The affected credit note stays unposted and the refund debit remains available for late allocation. Other orders can continue. A retry reuses the report's submitted credit note. No historical rebuild, migration or new fields are required.

For regression review in an isolated bench, refund a 100.00 item with a −8.00 tax and +8.00 facilitator offset. Confirm one returned unit, −100.00 merchandise, both tax entries and a −100.00 grand total. Repeat with no SKU on the offset, a partial and a multi-item refund, and a separate-fee invoice. Check both signs of 0.01 and 0.02 differences, a balanced total with a missing offset, and a retry with another open credit for the same order.

### Settlement rounding safeguard

The Amazon settlement worker allows up to **USD 1.00 per journal** across draft creation and final submission. It counts existing Round Off debits and credits by absolute value, plus the proposed adjustment in company currency. The limit also applies to balanced drafts awaiting submission. Ordinary Amazon fees and the miscellaneous fee balance are separate from rounding.

If the limit is exceeded, check **Amazon Settlement Rounding Blocked** in Error Log for the report ID, stage, amounts and any draft ID. The worker skips draft creation or rolls back finalization and leaves the existing draft unsubmitted. Reconcile the Amazon payout, refunds, fees and currency conversions before retrying. Scheduled processing may retry the report. Submitted journals remain unchanged.

In an isolated bench, check both signs at $1.00 and $1.01, a balanced draft with a large Round Off entry, and a $0.75 draft adjustment followed by a $0.26 exchange adjustment. Verify blocked cases leave an Error Log record and no submitted settlement.

## Configuration Tips
- **Timezones**: Set your system's timezone in ERPNext (System Settings > Time Zone) to match your business (e.g., 'America/New_York').
- **API Rate Limits**: Scripts include sleeps to avoid throttling; adjust if needed.
- **Currencies**: Ensure exchange rates are set in ERPNext for USD/CAD/MXN.
- **Warehouses**: Define FBA, inbound, and staging warehouses in settings.

## Known Issues & Limitations
- Requires "Inventory" role in Amazon SP-API for FBA sync.
- No support for installing additional packages (uses ERPNext's env).
- Tested on North American marketplaces; may need tweaks for others.
- If reports are encrypted, ensure `pycryptodome` is available.
- Setup does not install all required custom fields within the UI

## Contributing
Contributions are welcome! Fork this repo, make changes, and submit a pull request. Focus on:
- Adding support for more marketplaces or report types.
- Improving error handling or performance.
- Documentation updates.

Please follow the original repo's coding style and include tests.

## Credits
- Original repository: [efeone/eseller_suite](https://github.com/efeone/eseller_suite) by efeone.
- Built on ERPNext framework.
- Thanks to the ERPNext community for core utilities like exchange rate handling.

## License
This project is licensed under the GNU General Public License v3 (GPLv3). See the [LICENSE](LICENSE) file for details.
