import xml.etree.ElementTree as ET
from datetime import datetime

import numpy as np
import pandas as pd

transformed_file = "transformed_data.csv"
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


# Log Process
def log_process(message):
    timestamp_format = "%Y-%m-%d %H:%M:%S"
    current_time = datetime.now().strftime(timestamp_format)
    print(f"{current_time} - {message}")
    with open(log_file, "a") as f:
        f.write(f"{current_time} - {message}\n")


def main():
    log_process("ETL process started")
    df_csv = extract_from_csv("./datasource/customers.csv")
    df_json = extract_from_json("./datasource/transactions.json")
    df_xml = extract_from_xml("./datasource/merchants.xml")
    log_process("Data extracted from CSV")


if __name__ == "__main__":
    main()
