# ERP Data Model — Operational Reference

**Author:** Dr. Tatianna Gilliam  
**Source:** Three years operating Sage 100 in regulated healthcare manufacturing — not vendor documentation  
**Context:** Tables, relationships, and data quirks encountered running ERP + Scanco WMS integration (2024)

---

## How to Read This Document

Vendor documentation describes how tables *should* work. This document describes how they *actually behave* in production — including the fields you cannot trust, the joins that look obvious but fail, and the exception patterns that show up in SQL dashboards.

If you have run Sage 100 with a WMS, you will recognize these problems. If you have only read the manual, this is the gap this project fills.

---

## Core Entity Map

| Canonical Entity | Sage 100 Table(s) | NetSuite Equivalent | SAP Equivalent |
|------------------|-------------------|---------------------|----------------|
| inventory_transactions | `IM_ItemTransaction` | `inventorybalance` / custom transaction records | `MSEG` / `MATDOC` |
| purchase_orders | `PO_PurchaseOrderHeader`, `PO_PurchaseOrderDetail` | `purchaseorder` | `EKKO` / `EKPO` |
| sales_orders | `SO_SalesOrderHeader`, `SO_SalesOrderDetail` | `salesorder` | `VBAK` / `VBAP` |
| item_master | `CI_Item` | `item` | `MARA` |
| vendor_master | `AP_Vendor` | `vendor` | `LFA1` |

---

## inventory_transactions (`IM_ItemTransaction`)

### What It Holds

Every inventory movement: receipts, issues, adjustments, transfers, and WMS-driven transactions. This is the table I watched daily during the Scanco integration — if barcode scans did not land here correctly, on-hand counts were wrong and production scheduling broke.

### Key Columns

| Column | Type | Notes |
|--------|------|-------|
| `TransactionKey` | varchar | Primary key. **Always use this** — not a composite of ItemCode + Date |
| `ItemCode` | varchar | FK to `CI_Item`. Trim whitespace — legacy entries have trailing spaces |
| `TransactionType` | varchar | `1`=Receipt, `2`=Issue, `3`=Adjust, `4`=Transfer, `5`=Sale. **Validate in pipeline** — custom mods add types |
| `Quantity` | decimal | Signed. Receipts positive, issues negative. WMS sometimes posts wrong sign |
| `WarehouseCode` | varchar | FK to warehouse. Multi-warehouse orgs: always filter by active warehouses |
| `TransactionDate` | datetime | Business date of transaction. **Not reliable for watermark** |
| `DateUpdated` | datetime | Last modification. **Watermark candidate** — see caveats below |

### Relationships

```
CI_Item (ItemCode) ←── IM_ItemTransaction (ItemCode)
IM_Warehouse (WarehouseCode) ←── IM_ItemTransaction (WarehouseCode)
PO_PurchaseOrderDetail ←── IM_ItemTransaction (via Receipt references)
```

### Operational Caveats (Learned in Production)

1. **`DateUpdated` is unreliable for watermark** when batch posting jobs run. A receipt posted today may carry yesterday's `DateUpdated` if the batch backfills. **Mitigation:** Use `TransactionKey` monotonic ranges or enable SQL Server CDC if available. Fallback: watermark on `DateUpdated` with 24-hour overlap window and dedup on load.

2. **WMS double-posting:** Scanco can post a transaction that Sage also posts manually. Duplicate `TransactionKey` is impossible (PK), but duplicate *business* transactions (same item, qty, date) happen. Dedup on `(ItemCode, TransactionDate, Quantity, TransactionType)` in staging.

3. **Voided transactions:** Sage marks some as voided with `TransactionType` override — they remain in the table. Filter `TransactionType NOT IN ('V', 'VOID')` or check `Comment` field for void markers (implementation-specific).

4. **After-hours batch volume:** 11 PM – 2 AM batch jobs spike row count. Schedule incremental sync outside this window or expect anomaly alerts.

---

## purchase_orders (`PO_PurchaseOrderHeader` + `PO_PurchaseOrderDetail`)

### Header Key Columns

| Column | Notes |
|--------|-------|
| `PurchaseOrderNo` | PK. Format: numeric string, zero-padded in reports but not always in table |
| `VendorNo` | FK to `AP_Vendor` |
| `OrderDate` | PO creation date |
| `OrderStatus` | `N`=New, `O`=Open, `C`=Closed, `X`=Cancelled. **Only sync Open and Closed** for analytics |
| `DateUpdated` | Watermark column |

### Detail Table (`PO_PurchaseOrderDetail`)

| Column | Notes |
|--------|-------|
| `PurchaseOrderNo` | FK to header |
| `LineKey` | Line sequence. Required for unique key |
| `ItemCode` | FK to `CI_Item` |
| `QuantityOrdered` | Original qty |
| `QuantityReceived` | Cumulative received. **Can exceed ordered** when over-receipts allowed |
| `DateUpdated` | Line-level watermark (preferred over header for incremental) |

### Operational Caveats

- **Partial receipts:** A PO line can receive across multiple days. Incremental sync on header `DateUpdated` misses line-level receipt changes. **Sync detail table with its own watermark.**
- **Drop-ship POs:** May not affect inventory — flag in transform for downstream filtering.
- **VendorNo changes:** Rare but happens during vendor merges. Historical POs retain old VendorNo.

---

## sales_orders (`SO_SalesOrderHeader` + `SO_SalesOrderDetail`)

### Header Key Columns

| Column | Notes |
|--------|-------|
| `SalesOrderNo` | PK |
| `CustomerNo` | FK to `AR_Customer` |
| `OrderDate` | Order entry date |
| `OrderStatus` | `H`=Hold, `O`=Open, `C`=Closed. Holds are common in regulated — do not filter out without business sign-off |
| `DateUpdated` | Watermark column |

### Detail Table (`SO_SalesOrderDetail`)

| Column | Notes |
|--------|-------|
| `SalesOrderNo` | FK to header |
| `LineKey` | Line sequence |
| `ItemCode` | FK to `CI_Item` |
| `QuantityOrdered` | Ordered qty |
| `QuantityShipped` | Shipped qty. Lags behind WMS ship confirm |
| `DateUpdated` | Line-level watermark |

### Scanco/WMS Integration Note

During the 2024 WMS implementation, the critical validation was: **does a ship confirm in Scanco update `QuantityShipped` and create an `IM_ItemTransaction` issue?** We built SQL exception dashboards checking:

```sql
-- Orders shipped in WMS but not reflected in ERP (simplified)
SELECT so.SalesOrderNo, sod.LineKey, sod.QuantityShipped, wms.ShippedQty
FROM SO_SalesOrderDetail sod
JOIN SO_SalesOrderHeader so ON sod.SalesOrderNo = so.SalesOrderNo
JOIN wms_ship_confirm wms ON ...
WHERE sod.QuantityShipped <> wms.ShippedQty
```

This project encodes that validation thinking in `data_quality_checks.py`.

---

## item_master (`CI_Item`)

### Key Columns

| Column | Notes |
|--------|-------|
| `ItemCode` | PK. **Case-sensitive in some configs** — normalize to upper in transform |
| `ItemCodeDesc` | Description. Unicode characters appear in medical device labeling |
| `ProductLine` | Product family. Used for manufacturing group reporting |
| `StandardUnitOfMeasure` | UOM. Each (EA), Case (CS), etc. WMS may use different UOM — conversion table required |
| `LotSerialTracking` | `N`=None, `L`=Lot, `S`=Serial. **Critical for regulated** — drives validation rules |
| `DateUpdated` | Watermark column |

### Operational Caveats

- **Inactive items:** `InactiveItem = 'Y'` — still in table, still referenced by historical transactions. Do not delete from cloud; flag as inactive.
- **Item code changes:** Rare. When they happen, old code remains on historical transactions. Maintain alias table.
- **Phantom items:** BOM components that are not stocked. Filter by `ItemType` if phantom items pollute inventory analytics.

---

## vendor_master (`AP_Vendor`)

### Key Columns

| Column | Notes |
|--------|-------|
| `VendorNo` | PK |
| `VendorName` | Legal name. May differ from DBA used in WMS |
| `TermsCode` | Payment terms FK |
| `DateUpdated` | Watermark column |

### Operational Caveats

- **Vendor merges:** Old VendorNo persists on historical POs. Analytics needs slowly-changing-dimension (SCD Type 2) logic for vendor attributes.
- **Inactive vendors:** `VendorStatus = 'I'` — still referenced by open POs.

---

## integration_outbox (Custom — Not Sage Native)

Created during Scanco integration to approximate event-driven behavior:

```sql
CREATE TABLE integration_outbox (
    outbox_id       INT IDENTITY(1,1) PRIMARY KEY,
    event_type      VARCHAR(50)  NOT NULL,
    source_table    VARCHAR(100) NOT NULL,
    entity_id       VARCHAR(50)  NOT NULL,
    created_at      DATETIME2    NOT NULL DEFAULT SYSUTCDATETIME(),
    processed       BIT          NOT NULL DEFAULT 0
);
```

Populated by SQL triggers on `IM_ItemTransaction`, `SO_SalesOrderHeader`, etc. FastAPI gateway polls every 30–60 seconds. This is the Sage 100 workaround documented in `integration-architecture.md`.

---

## Watermark Strategy by Table

| Table | Recommended Watermark | Fallback |
|-------|----------------------|----------|
| `IM_ItemTransaction` | `DateUpdated` with 24h overlap + dedup | `TransactionKey` range |
| `PO_PurchaseOrderDetail` | `DateUpdated` (line level) | Header `DateUpdated` |
| `SO_SalesOrderDetail` | `DateUpdated` (line level) | Header `DateUpdated` |
| `CI_Item` | `DateUpdated` | Full load weekly (small table) |
| `AP_Vendor` | `DateUpdated` | Full load weekly (small table) |

**Rule:** Watermark advances only after successful extract, validate, transform, load, and promote. Never on failure.

---

## Exception Dashboard Queries (Production Patterns)

These are the SQL patterns I built during ERP operations — now encoded as pipeline validation rules:

1. **Inventory without item master:** `IM_ItemTransaction.ItemCode NOT IN (SELECT ItemCode FROM CI_Item)`
2. **Open PO past due:** `PO_PurchaseOrderHeader.OrderStatus = 'O' AND RequiredDate < GETDATE()`
3. **Shipped > Ordered:** `SO_SalesOrderDetail.QuantityShipped > SO_SalesOrderDetail.QuantityOrdered`
4. **WMS-ERP quantity mismatch:** Join to WMS staging table (site-specific)

---

## Related Documents

- [`integration-architecture.md`](integration-architecture.md) — Extraction patterns
- [`design-decisions.md`](design-decisions.md) — ADR: watermark overlap window, outbox polling interval
