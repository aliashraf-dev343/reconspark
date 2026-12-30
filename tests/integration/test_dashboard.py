import json
from datetime import UTC, date, datetime

import pytest
from helpers import FIXTURES, ROOT, RULES, read_csv

from reconspark.pipelines.gold import build_gold
from reconspark.pipelines.silver import build_silver
from reconspark.storage.snapshots import current_snapshot

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest

DASHBOARD = ROOT / "dashboard"
ALL_DATES = (date(2026, 1, 1), date(2026, 1, 31))
ORDERS = read_csv(FIXTURES / "expected" / "as_of_2026-01-11" / "order_reconciliation.csv")


@pytest.fixture(scope="module")
def data_dir(spark, fixture_bronze, tmp_path_factory):
    data = tmp_path_factory.mktemp("dashboard")
    build_silver(spark, fixture_bronze, data / "silver", RULES, "run_1")
    as_of = datetime(2026, 1, 11, tzinfo=UTC)
    build_gold(spark, data / "silver", data / "gold", RULES, "run_1", as_of)
    return data


@pytest.fixture
def run(data_dir, monkeypatch):
    monkeypatch.syspath_prepend(str(DASHBOARD))
    from published_run import PublishedRun

    return PublishedRun.current(data_dir / "gold")


@pytest.fixture
def app(monkeypatch):
    monkeypatch.syspath_prepend(str(DASHBOARD))

    def start(data_dir) -> AppTest:
        monkeypatch.setenv("RECONSPARK_DATA_DIR", str(data_dir))
        return AppTest.from_file(str(DASHBOARD / "app.py"), default_timeout=60).run()

    return start


def figures(app: AppTest, name: str) -> list[str]:
    return [metric.value for metric in app.metric if metric.label == name]


def test_details_are_limited_to_the_largest_records(run):
    exposures = sorted((abs(int(row["payment_variance_cents"])) for row in ORDERS), reverse=True)
    records, matches = run.details("order_reconciliation", ALL_DATES, limit=3)
    assert matches == len(ORDERS)
    assert records["absolute_exposure_cents"].tolist() == exposures[:3]


def test_details_can_be_filtered(run):
    expected = {row["order_id"] for row in ORDERS if row["status"] == "OVERPAYMENT"}
    records, _ = run.details("order_reconciliation", ALL_DATES, statuses=["OVERPAYMENT"])
    assert set(records["order_id"]) == expected

    records, _ = run.details("settlement_reconciliation", ALL_DATES, providers=["PayPal"])
    assert set(records["provider"]) == {"PayPal"}

    records, _ = run.details("order_reconciliation", ALL_DATES, order_id="ORD-010")
    assert records["order_id"].tolist() == ["ORD-010"]

    # Orders are found through any of their payments.
    payment = run.details("settlement_reconciliation", ALL_DATES)[0].iloc[0]
    records, _ = run.details("order_reconciliation", ALL_DATES, payment_id=payment["payment_id"])
    assert records["order_id"].tolist() == [payment["order_id"]]

    _, matches = run.details("order_reconciliation", (date(2025, 1, 1), date(2025, 1, 2)))
    assert matches == 0


def test_the_dashboard_shows_the_published_results(app, data_dir):
    page = app(data_dir)
    assert not page.exception
    assert "synthetic" in page.info[0].value
    assert figures(page, "Orders") == [str(len(ORDERS))]
    matched = sum(row["status"] == "MATCHED" for row in ORDERS)
    pending = sum(row["status"] == "PENDING_PAYMENT" for row in ORDERS)
    assert figures(page, "Reconciliation rate")[0] == f"{matched / (len(ORDERS) - pending):.2%}"
    expected = sum(int(row["expected_amount_cents"]) for row in ORDERS)
    assert figures(page, "Expected payments") == [f"${expected / 100:,.2f}"]
    orphans = current_snapshot(data_dir / "gold").counts["orphan_payments"]["ORPHAN_PAYMENT"]
    assert figures(page, "Orphan payments") == [str(orphans)]


def test_filters_change_the_dashboard(app, data_dir):
    page = app(data_dir)
    all_captured = figures(page, "Captured")
    page.multiselect[0].select("PayPal").run()
    assert not page.exception
    assert figures(page, "Captured") != all_captured
    assert figures(page, "Orders") == [str(len(ORDERS))]

    page.multiselect[1].select("OVERPAYMENT").run()
    assert not page.exception
    # The status filter does not change the overview.
    assert figures(page, "Orders") == [str(len(ORDERS))]

    for name in ("settlement_reconciliation", "orphan_payments", "orphan_settlements"):
        page.selectbox[0].select(name).run()
        assert not page.exception


def test_missing_or_damaged_results_are_reported(app, tmp_path):
    assert "Run the pipeline first" in app(tmp_path).warning[0].value
    (tmp_path / "gold").mkdir()
    (tmp_path / "gold" / "CURRENT.json").write_text(json.dumps({}), encoding="utf-8")
    page = app(tmp_path)
    assert not page.exception
    assert "Cannot read" in page.error[0].value
