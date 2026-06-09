# 💳 Transaction Data ETL Pipeline

A modular, multi-source ETL pipeline built in pure Python that ingests raw payments data across three heterogeneous formats (CSV, JSON, XML), applies layered data quality transformations, joins them into an enriched transaction dataset, and materializes city-level aggregated analytics — all with structured logging at every stage.

---

## 📑 Table of Contents

- [Overview](#overview)
- [Pipeline Architecture](#pipeline-architecture)
- [Tech Stack](#tech-stack)
- [Repository Structure](#repository-structure)
- [Data Sources & Schema](#data-sources--schema)
- [Pipeline Phases](#pipeline-phases)
- [Outputs](#outputs)
- [How to Run](#how-to-run)
- [Design Decisions](#design-decisions)

---

## Overview

This project simulates a real-world payments data pipeline scenario where transactional data originates from multiple upstream systems in different formats. The pipeline:

- **Extracts** from three source types: flat files (CSV), semi-structured (JSON), and hierarchical (XML)
- **Transforms** each dataset through a reusable utility library (text normalization, date parsing, currency cleaning, deduplication, null imputation)
- **Enriches** transactions with customer and merchant metadata via defensive left joins
- **Loads** two output tables: a fully enriched transaction-level CSV and a city-level aggregate summary

---

## Pipeline Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    EXTRACTION LAYER                     │
├──────────────────┬──────────────────┬───────────────────┤
│  customers.csv   │ transactions.json│  merchants.xml    │
│  (pandas CSV)    │  (pandas JSON)   │  (xml.etree + DF) │
└────────┬─────────┴────────┬─────────┴──────────┬────────┘
         │                  │                     │
         ▼                  ▼                     ▼
┌─────────────────────────────────────────────────────────┐
│                  TRANSFORMATION LAYER                   │
│                                                         │
│  • standardize_text_columns()  → lowercase + strip      │
│  • standardize_date_column()   → uniform datetime       │
│  • clean_amount_column()       → strip currency chars   │
│  • impute_missing_values()     → fill nulls / blanks    │
│  • deduplicate_records()       → priority-sort + dedup  │
└──────────────────────────┬──────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────┐
│                   ENRICHMENT LAYER                      │
│                                                         │
│  transactions LEFT JOIN customers  (on customer_id)     │
│       enriched LEFT JOIN merchants (on merchant_id)     │
└──────────────────────────┬──────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────┐
│             AGGREGATION & LOAD LAYER                    │
│                                                         │
│  GROUP BY city → total_amount, total_count              │
│  ├── transformed_data.csv      (row-level enriched)     │
│  └── city_summary_metrics.csv  (city aggregates)        │
└─────────────────────────────────────────────────────────┘
                           │
                           ▼
                      log.txt  (timestamped execution log)
```

---

## Tech Stack

| Component          | Technology                              |
|--------------------|-----------------------------------------|
| Language           | Python 3.x                              |
| Data manipulation  | `pandas`                                |
| XML parsing        | `xml.etree.ElementTree` (stdlib)        |
| Date handling      | `datetime` (stdlib)                     |
| Logging            | Custom file + stdout logger             |
| Storage            | Local filesystem (CSV outputs)          |

No external dependencies beyond `pandas`. No orchestration framework required — the pipeline runs as a single Python script.

---

## Repository Structure

```
transaction-data-etl-pipeline/
│
├── datasource/
│   ├── customers.csv        # Source: customer profile data (CSV)
│   ├── transactions.json    # Source: raw transaction events (JSON)
│   └── merchants.xml        # Source: merchant reference data (XML)
│
├── etl_script.py            # Main pipeline script (all phases)
├── transformed_data.csv     # Output: enriched transaction dataset
├── city_summary_metrics.csv # Output: city-level aggregated metrics
├── log.txt                  # Output: timestamped pipeline execution log
├── .gitignore
└── README.md
```

---

## Data Sources & Schema

### `customers.csv`
| Column        | Type     | Description                          |
|---------------|----------|--------------------------------------|
| `customer_id` | string   | Primary key — unique customer ID     |
| `city`        | string   | Customer's registered city           |
| `segment`     | string   | Customer segment (e.g. retail, SME)  |
| `kyc_status`  | string   | KYC state: verified / pending / rejected |
| `email`       | string   | Customer email address               |
| `signup_date` | datetime | Account registration date            |

### `transactions.json`
| Column        | Type    | Description                               |
|---------------|---------|-------------------------------------------|
| `customer_id` | string  | FK → customers                            |
| `merchant_id` | string  | FK → merchants                            |
| `amount`      | mixed   | Transaction value (may include currency symbols) |
| `status`      | string  | Transaction status (e.g. success, failed) |
| `currency`    | string  | ISO currency code                         |

### `merchants.xml`
| Attribute / Tag | Type   | Description                         |
|-----------------|--------|-------------------------------------|
| `id`            | string | Primary key — merchant ID           |
| `name`          | string | Merchant name                       |
| `category`      | string | Business category                   |
| `mcc`           | string | Merchant Category Code              |
| `country`       | string | Country of operation                |
| `active`        | string | Active status flag                  |

---

## Pipeline Phases

### Phase 1 — Extraction
Three format-specific extractors load each source into a pandas DataFrame:
- `extract_from_csv()` — standard pandas CSV read
- `extract_from_json()` — pandas JSON read
- `extract_from_xml()` — custom `xml.etree.ElementTree` parser that iterates child nodes and builds a list of dicts before constructing a DataFrame

### Phase 2 — Customer Transformation
- Text columns (`city`, `segment`, `kyc_status`, `email`) normalized to lowercase and stripped of whitespace
- `signup_date` parsed from mixed-format strings into uniform `datetime` objects using `format="mixed"`
- Missing `email` and `kyc_status` values imputed with `"n/a"`
- **Deduplication logic**: when a `customer_id` appears multiple times, the record with the highest-priority `kyc_status` is kept. Records are sorted descending alphabetically (`verified` > `rejected` > `pending`), and `drop_duplicates(keep="first")` retains the best one

### Phase 3 — Merchant Transformation
- Column `id` renamed to `merchant_id` for join compatibility
- Text fields (`category`, `country`, `name`) normalized to lowercase and stripped

### Phase 4 — Transaction Transformation
- `amount` cleaned via regex (`[^\d.]` stripped) to remove currency symbols, commas, and letters, then cast to float
- `status` and `currency` normalized to lowercase

### Phase 5 — Enrichment (Joins)
Two sequential left joins preserve all transaction records:
```
transactions ──LEFT JOIN──▶ customers  (on customer_id)
     enriched ──LEFT JOIN──▶ merchants (on merchant_id)
```
Left joins ensure no transactions are dropped even when customer or merchant records are missing upstream.

### Phase 6 — Aggregation & Load
City-level summary computed via `groupby("city")`:
- `total_transaction_amount` — sum of all transaction amounts per city
- `total_transaction_count` — count of transactions per city
- Sorted descending by total amount

Both the enriched transaction table and the city summary are written to CSV. All phases are wrapped in `log_process()` which timestamps and writes to both stdout and `log.txt`.

---

## Outputs

### `transformed_data.csv`
Full enriched dataset joining transactions with customer and merchant attributes. One row per transaction.

### `city_summary_metrics.csv`
Aggregated city-level view. Sample output:

| city      | total_transaction_amount | total_transaction_count |
|-----------|--------------------------|-------------------------|
| mumbai    | 4,25,000.00              | 312                     |
| delhi     | 3,80,500.50              | 287                     |
| bangalore | 2,91,200.00              | 241                     |

### `log.txt`
Timestamped execution log capturing each phase. Example:
```
2025-06-09 14:22:01 - ETL Pipeline Execution Sparked.
2025-06-09 14:22:01 - Extraction Layer: Loading source datasets...
2025-06-09 14:22:01 - Extracted: 500 customers, 1200 transactions, 80 merchants.
2025-06-09 14:22:01 - Transformation Layer: Standardizing Customer data...
...
2025-06-09 14:22:02 - ETL Pipeline Completed Successfully. Outputs materialized.
```

---

## How to Run

**1. Clone the repository**
```bash
git clone https://github.com/rt1301/transaction-data-etl-pipeline.git
cd transaction-data-etl-pipeline
```

**2. Install dependencies**
```bash
pip install pandas
```

**3. Ensure source data is in place**
```
datasource/
├── customers.csv
├── transactions.json
└── merchants.xml
```

**4. Run the pipeline**
```bash
python etl_script.py
```

**5. Check outputs**
```bash
# Enriched transaction data
cat transformed_data.csv

# City-level aggregates
cat city_summary_metrics.csv

# Execution log
cat log.txt
```

---

## Design Decisions

**Reusable utility functions over inline transforms** — each transformation step (`standardize_text_columns`, `clean_amount_column`, etc.) is a standalone, parameterized function. This mirrors how production pipelines organize transformation logic for testability and reuse across multiple datasets.

**Defensive left joins** — using `how="left"` ensures transaction records are never silently dropped due to missing dimensional data. Downstream analytics can flag unmatched records rather than lose them entirely.

**KYC deduplication via priority sort** — rather than arbitrarily keeping any duplicate, the pipeline sorts `kyc_status` descending alphabetically so `verified` always wins over `rejected` or `pending`. This encodes a real-world business rule directly in the data flow.

**Mixed-format date parsing** — `pd.to_datetime(..., format="mixed")` handles date strings that don't conform to a single pattern, which is common in CSV exports from legacy systems.

**Append-mode logging** — `log.txt` opens in `"a"` (append) mode so multiple pipeline runs accumulate a full audit trail rather than overwriting previous runs.
