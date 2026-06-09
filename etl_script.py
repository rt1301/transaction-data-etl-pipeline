import xml.etree.ElementTree as ET
from datetime import datetime

import numpy as np
import pandas as pd

transformed_file = "transformed_data.csv"
city_summary_file = "city_summary.csv"
log_file = "log.txt"


def extract_from_csv(file_path):
    df = pd.read_csv(file_path)
    return df


def extract_from_json(file_path):
    df = pd.read_json(file_path)
    return df


def extract_from_xml(file_path):
    df = pd.DataFrame(columns=["id", "name", "category", "mcc", "country", "active"])
    tree = ET.parse(file_path)
    root = tree.getroot()
    for child in root:
        id = child.attrib["id"]
        name = child.find("name").text
        category = child.find("category").text
        mcc = child.find("mcc").text
        country = child.find("country").text
        active = child.find("active").text
        df = pd.concat(
            [df, pd.DataFrame([[id, name, category, mcc, country, active]])],
            ignore_index=True,
        )
    return df


# Function to Standardize Text Columns (convert to lowercase, strip whitespace)
def standardize_text_columns(df, columns):
    # Transformation logic goes here
    for column in columns:
        df[column] = df[column].str.lower().str.strip()
    return df


# Function to Standardize Date Columns
def standardize_date_columns(df, columns):
    # Transformation logic goes here
    for column in columns:
        df[column] = pd.to_datetime(df[column], errors="coerce", format="mixed")
    return df


# Function to Fix Amount Column
def clean_amount_column(df, column):
    # Transformation logic goes here
    df[column] = df[column].astype(str).str.replace(r"[^\d.]", "", regex=True)
    df[column] = pd.to_numeric(df[column], errors="coerce")
    return df


# Function to Deduplicate Records
def deduplicate_records(df, key_column, sort_columns, ascending_rules):
    """
    Sorts a DataFrame to prioritize data quality rules, then removes duplicate keys.
    """
    # Order rows structurally based on our business rules
    df = df.sort_values(by=sort_columns, ascending=ascending_rules)

    # Drop duplicates, preserving the top-most (validated) record
    df = df.drop_duplicates(subset=[key_column], keep="first")

    # Re-sort cleanly by the primary key for the final presentation
    df = df.sort_values(by=key_column).reset_index(drop=True)
    return df


def impute_fallback_value(df, columns, fallback_value="n/a"):
    for column in columns:
        df[column] = df[column].fillna(fallback_value)
        df[column] = df[column].replace(["", "none", "nan"], fallback_value)
    return df


def enrich_transactions_data(df_transactions, df_customers, df_merchants):
    # Rename the id column in merchant table to merchant_id
    df_merchants = df_merchants.rename(columns={"id": "merchant_id"})

    # Merge transactions with customers
    df_enriched = df_transactions.merge(df_customers, on="customer_id", how="left")

    # Merge enriched transactions with merchants
    df_enriched = df_enriched.merge(df_merchants, on="merchant_id", how="left")
    return df_enriched


# Function to generate city wide aggregate metrics
def generate_city_aggregate_metrics(df_enriched):
    df_enriched["city"] = df_enriched["city"].fillna("Unknown")
    df_agg = (
        df_enriched.groupby("city")
        .agg(
            total_transaction_amount=("amount", "sum"),
            average_transaction_amount=("amount", "mean"),
            transaction_count=("amount", "count"),
        )
        .reset_index()
    )
    df_summary = df_agg.sort_values(by="total_transaction_amount", ascending=False)
    return df_summary


# Log Process
def log_process(message):
    timestamp_format = "%Y-%m-%d %H:%M:%S"
    current_time = datetime.now().strftime(timestamp_format)
    print(f"{current_time} - {message}")
    with open(log_file, "a") as f:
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
    print(df_csv.head())
    df_csv = standardize_text_columns(
        df_csv, ["city", "segment", "kyc_status", "email"]
    )
    df_csv = standardize_date_columns(df_csv, ["signup_date"])
    df_csv = impute_fallback_value(df_csv, ["email", "kyc_status"])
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
    df_final.to_csv(transformed_file, index=False)
    df_city_metrics.to_csv(city_summary_file, index=False)

    log_process("ETL Pipeline Completed Successfully. Outputs materialized.")


if __name__ == "__main__":
    main()
