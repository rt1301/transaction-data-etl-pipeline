import xml.etree.ElementTree as ET
from datetime import datetime

import pandas as pd

# Define target paths
TRANSFORMED_DATA_PATH = "transformed_data.csv"
CITY_SUMMARY_PATH = "city_summary_metrics.csv"
LOG_FILE = "log.txt"

# =====================================================================
# PHASE 1: EXTRACTION UTILITIES
# =====================================================================


def extract_from_csv(file_path):
    return pd.read_csv(file_path)


def extract_from_json(file_path):
    return pd.read_json(file_path)


def extract_from_xml(file_path):
    # Optimizing your extraction with a clean, programmatic list append pattern
    rows = []
    tree = ET.parse(file_path)
    root = tree.getroot()
    for child in root:
        rows.append(
            {
                "id": child.attrib.get("id"),
                "name": child.find("name").text
                if child.find("name") is not None
                else None,
                "category": child.find("category").text
                if child.find("category") is not None
                else None,
                "mcc": child.find("mcc").text
                if child.find("mcc") is not None
                else None,
                "country": child.find("country").text
                if child.find("country") is not None
                else None,
                "active": child.find("active").text
                if child.find("active") is not None
                else None,
            }
        )
    return pd.DataFrame(rows)


# =====================================================================
# PHASE 2 & 3: REUSABLE TRANSFORMATION UTILITIES
# =====================================================================


def standardize_text_columns(df, columns):
    """Trims whitespace and applies lowercase normalization uniformly."""
    for column in columns:
        if column in df.columns:
            df[column] = df[column].astype(str).str.lower().str.strip()
    return df


def standardize_date_column(df, column):
    """Intelligently parses mixed text date patterns into uniform datetime objects."""
    if column in df.columns:
        df[column] = pd.to_datetime(df[column], errors="coerce", format="mixed")
    return df


def clean_amount_column(df, column):
    """Regex engine that strips non-numeric characters from mixed currency inputs."""
    if column in df.columns:
        df[column] = df[column].astype(str).str.replace(r"[^\d.]", "", regex=True)
        df[column] = pd.to_numeric(df[column], errors="coerce")
    return df


def impute_missing_values(df, columns, fallback_value="n/a"):
    """Gracefully fills empty values, blank strings, or string literal errors."""
    for column in columns:
        if column in df.columns:
            df[column] = df[column].fillna(fallback_value)
            df[column] = df[column].replace(["", "nan", "none"], fallback_value)
    return df


def deduplicate_records(df, key_column, sort_columns, ascending_rules):
    """Sorts data based on business validation rules, then removes duplicate primary keys."""
    df = df.sort_values(by=sort_columns, ascending=ascending_rules)
    df = df.drop_duplicates(subset=[key_column], keep="first")
    return df.sort_values(by=key_column).reset_index(drop=True)


# =====================================================================
# PHASE 4 & 5: PIPELINE ORCHESTRATION & SHAPING
# =====================================================================


def log_process(message):
    timestamp_format = "%Y-%m-%d %H:%M:%S"
    current_time = datetime.now().strftime(timestamp_format)
    print(f"{current_time} - {message}")
    with open(LOG_FILE, "a") as f:
        f.write(f"{current_time} - {message}\n")


def main():
    log_process("ETL Pipeline Execution Sparked.")

    # -----------------------------------------------------------------
    # 1. Extraction Layer
    # -----------------------------------------------------------------
    log_process("Extraction Layer: Loading source datasets...")
    df_csv = extract_from_csv("./datasource/customers.csv")
    df_json = extract_from_json("./datasource/transactions.json")
    df_xml = extract_from_xml("./datasource/merchants.xml")
    log_process(
        f"Extracted: {len(df_csv)} customers, {len(df_json)} transactions, {len(df_xml)} merchants."
    )

    # -----------------------------------------------------------------
    # 2. Transformation Layer: Customers
    # -----------------------------------------------------------------
    log_process("Transformation Layer: Standardizing Customer data...")
    df_csv = standardize_text_columns(
        df_csv, ["city", "segment", "kyc_status", "email"]
    )
    df_csv = standardize_date_column(df_csv, "signup_date")
    df_csv = impute_missing_values(df_csv, ["email", "kyc_status"])
    # Deduplicate: prioritize 'verified' over 'rejected'/'pending' via descending alphabetical sort
    df_csv = deduplicate_records(
        df_csv, "customer_id", ["customer_id", "kyc_status"], [True, False]
    )

    # -----------------------------------------------------------------
    # 3. Transformation Layer: Merchants
    # -----------------------------------------------------------------
    log_process("Transformation Layer: Standardizing Merchant data...")
    df_xml = df_xml.rename(columns={"id": "merchant_id"})
    df_xml = standardize_text_columns(df_xml, ["category", "country", "name"])

    # -----------------------------------------------------------------
    # 4. Transformation Layer: Transactions
    # -----------------------------------------------------------------
    log_process(
        "Transformation Layer: Processing and cleaning Transaction financials..."
    )
    df_json = clean_amount_column(df_json, "amount")
    df_json = standardize_text_columns(df_json, ["status", "currency"])

    # -----------------------------------------------------------------
    # 5. Enrichment Layer (Joins)
    # -----------------------------------------------------------------
    log_process("Enrichment Layer: Merging datasets via defensive Left Joins...")
    df_enriched = pd.merge(df_json, df_csv, on="customer_id", how="left")
    df_final = pd.merge(df_enriched, df_xml, on="merchant_id", how="left")

    # -----------------------------------------------------------------
    # 6. Aggregation & Materialization Layer (Loading)
    # -----------------------------------------------------------------
    log_process("Aggregation Layer: Generating high-level analytical tables...")
    df_city_metrics = (
        df_final.groupby("city")
        .agg(
            total_transaction_amount=("amount", "sum"),
            total_transaction_count=("amount", "count"),
        )
        .reset_index()
        .sort_values(by="total_transaction_amount", ascending=False)
    )

    log_process("Loading Layer: Saving final outputs to storage disk...")
    df_final.to_csv(TRANSFORMED_DATA_PATH, index=False)
    df_city_metrics.to_csv(CITY_SUMMARY_PATH, index=False)

    log_process("ETL Pipeline Completed Successfully. Outputs materialized.")


if __name__ == "__main__":
    main()
