"""Clean the events_clean table with pandas and save it to CSV.

Run from the project root:  python -m etl.export_csv
"""
from pathlib import Path

import pandas as pd

from etl.db import get_engine

OUTPUT = Path(__file__).resolve().parent.parent / "data" / "events_clean.csv"


def clean_events(df: pd.DataFrame) -> pd.DataFrame:
    """Drop rows missing key values and repeated event IDs; sort by time."""
    df = df.dropna(subset=["event_id", "event_time", "latitude", "longitude", "magnitude"])
    df = df.drop_duplicates(subset="event_id")
    return df.sort_values("event_time")


def export(df: pd.DataFrame, path: Path = OUTPUT) -> pd.DataFrame:
    cleaned = clean_events(df)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Overwrites the file, so running twice adds no duplicates.
    cleaned.to_csv(path, index=False)
    print(f"Rows in: {len(df)}, dropped: {len(df) - len(cleaned)}, out: {len(cleaned)}")
    return cleaned


if __name__ == "__main__":
    export(pd.read_sql("SELECT * FROM events_clean", get_engine()))
    print(f"Reloaded {len(pd.read_csv(OUTPUT))} rows from {OUTPUT}")
