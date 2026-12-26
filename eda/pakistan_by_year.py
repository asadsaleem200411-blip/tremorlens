"""Question: how many M5+ earthquakes hit the Pakistan region each year?"""
import io
from pathlib import Path

import pandas as pd
import requests

URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
params = {
    "format": "csv", "starttime": "2005-01-01", "endtime": "2026-01-01",
    "minmagnitude": 5,
    "minlatitude": 20, "maxlatitude": 38, "minlongitude": 60, "maxlongitude": 78,
}

response = requests.get(URL, params=params, timeout=60)
response.raise_for_status()  # stop on errors such as 429 or 500

df = pd.read_csv(io.StringIO(response.text))
df = df.dropna(subset=["id", "time", "mag"]).drop_duplicates(subset="id")

Path("data").mkdir(exist_ok=True)
df.to_csv("data/pakistan_m5.csv", index=False)

df = pd.read_csv("data/pakistan_m5.csv")
df["year"] = pd.to_datetime(df["time"], utc=True).dt.year
print(df.groupby("year").size())