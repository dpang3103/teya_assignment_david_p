"""
Feature definitions owned by the Data Science team.

`offline_features` is the reference definition of every feature `model.joblib` consumes:
the model was trained on exactly these values, so the online service must produce the
same values for the same events.

Usage:
    import pandas as pd
    from offline_features import offline_features

    events = pd.read_csv("transactions_sample.csv.gz", parse_dates=["timestamp", "arrival_ts"])
    features = offline_features(events)
"""

import pandas as pd

FEATURES = [
    "amount",
    "merchant_txn_count_5m",
    "merchant_amount_sum_5m",
    "merchant_decline_rate_5m",
    "terminal_txn_count_1m",
]


def _rolling_sum(
    df: pd.DataFrame, key: str, window: str, cols: list[str]
) -> pd.DataFrame:
    return (
        df.groupby(key, group_keys=False)[["timestamp", *cols]]
        .apply(lambda g: g.rolling(window, on="timestamp", closed="left")[cols].sum())
        .fillna(0.0)
    )


def offline_features(events: pd.DataFrame) -> pd.DataFrame:
    """Compute the model features for every event, by event time.

    Args:
        events: Transactions with at least the producer.py schema, `timestamp` as datetime.

    Returns:
        `events` sorted by `timestamp`, with one extra column per name in FEATURES.
    """
    df = events.sort_values("timestamp", kind="stable").reset_index(drop=True)
    df["_one"] = 1.0
    df["_declined"] = (df["status"] == "DECLINED").astype(float)

    merchant = _rolling_sum(df, "merchant_id", "5min", ["_one", "amount", "_declined"])
    terminal = _rolling_sum(df, "terminal_id", "1min", ["_one"])

    df["merchant_txn_count_5m"] = merchant["_one"]
    df["merchant_amount_sum_5m"] = merchant["amount"]
    df["merchant_decline_rate_5m"] = (merchant["_declined"] / merchant["_one"]).fillna(
        0.0
    )
    df["terminal_txn_count_1m"] = terminal["_one"]
    return df.drop(columns=["_one", "_declined"])
