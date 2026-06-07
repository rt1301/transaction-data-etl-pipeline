import xml.etree.ElementTree as ET

import numpy as np
import pandas as pd
import requests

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
            [
                df,
                pd.DataFrame(
                    [[id, name, category, mcc, country, active]], ignore_index=True
                ),
            ]
        )

    return df
