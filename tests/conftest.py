from pathlib import Path

import pandas as pd
import pytest

from offline_features import offline_features

ROOT = Path(__file__).resolve().parents[1]


def to_event(row) -> dict:
    """A sample row as the JSON event the consumer receives from Kafka."""
    return {
        "transaction_id": row.transaction_id,
        "merchant_id": row.merchant_id,
        "terminal_id": row.terminal_id,
        "timestamp": row.timestamp.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "amount": float(row.amount),
        "currency": row.currency,
        "card_scheme": row.card_scheme,
        "status": row.status,
        "mcc": str(row.mcc),
    }


@pytest.fixture(scope="session")
def expected() -> pd.DataFrame:
    """offline_features() on the sample hour: the reference values, sorted by timestamp."""
    events = pd.read_csv(
        ROOT / "transactions_sample.csv.gz", parse_dates=["timestamp", "arrival_ts"]
    )
    return offline_features(events).set_index("transaction_id", drop=False)
