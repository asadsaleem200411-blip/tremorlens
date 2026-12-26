import pandas as pd

from etl.export_csv import export


def test_export_cleans_and_does_not_duplicate(tmp_path):
    good = {"event_id": "a", "event_time": "2024-01-01", "latitude": 30.0,
            "longitude": 70.0, "magnitude": 5.0}
    df = pd.DataFrame([good, good, {**good, "event_id": "b", "magnitude": None}])
    path = tmp_path / "out.csv"

    export(df, path)
    export(df, path)

    assert pd.read_csv(path)["event_id"].tolist() == ["a"]
