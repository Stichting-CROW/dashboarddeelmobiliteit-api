from datetime import datetime, timezone

from core.security import get_acl_user
from data_filter import DataFilter
from stats_v2.availability_stats import AvailabilityStats


class RecordingCursor:
    def __init__(self, conn):
        self.conn = conn
        self.rows = []

    def execute(self, query, params):
        self.conn.queries.append((query, params))
        if "GROUP BY bucket, time" in query:
            self.rows = self.conn.total_rows
        else:
            self.rows = self.conn.operator_rows

    def fetchall(self):
        return self.rows


class RecordingConn:
    def __init__(self, operator_rows=None, total_rows=None):
        self.operator_rows = operator_rows or []
        self.total_rows = total_rows or []
        self.queries = []

    def cursor(self):
        return RecordingCursor(self)

    def commit(self):
        pass


def build_filter(**args):
    base = {
        "zone_ids": "51856",
        "start_time": "2026-08-31T00:00:00Z",
        "end_time": "2026-09-01T00:00:00Z",
    }
    base.update(args)
    return DataFilter.build(base)


def bucket(day):
    return datetime(2026, 8, day, tzinfo=timezone.utc)


def test_totals_are_returned_next_to_values():
    conn = RecordingConn(
        operator_rows=[("check", bucket(31), 27), ("lime", bucket(31), 8)],
        total_rows=[(bucket(31), 29)],
    )

    result = AvailabilityStats().get_availability_stats(conn, build_filter(), "day", "operator", "MAX")

    assert result["totals"] == [{"time": datetime(2026, 8, 31), "total": 29}]
    # The per operator values are returned as well
    assert result["values"][0]["check"] == 27


def test_values_include_the_last_bucket():
    rows = [
        ("check", bucket(30), 7),
        ("lime", bucket(30), 3),
        ("check", bucket(31), 27),
        ("lime", bucket(31), 8),
    ]

    values = AvailabilityStats().populate_values(rows)

    assert values == [
        {"time": datetime(2026, 8, 30), "check": 7, "lime": 3},
        {"time": datetime(2026, 8, 31), "check": 27, "lime": 8},
    ]


def test_values_are_empty_without_rows():
    assert AvailabilityStats().populate_values([]) == []


def test_operator_values_sum_modalities_per_measurement_before_aggregating():
    conn = RecordingConn()

    AvailabilityStats().get_availability_stats(conn, build_filter(), "day", "operator", "MAX")

    query, _ = conn.queries[0]
    assert "GROUP BY system_id, bucket, time" in query
    assert "MAX(total)" in query
    assert "modality" not in query


def test_totals_sum_per_measurement_before_aggregating():
    conn = RecordingConn()

    AvailabilityStats().get_availability_totals(conn, build_filter(), "1 day", "MAX")

    query, params = conn.queries[0]
    assert "GROUP BY bucket, time" in query
    assert "MAX(total)" in query
    assert params["zone_ids"] == ("51856",)
    assert "operators" not in params
    assert "system_id IN" not in query


def test_totals_respect_operator_filter():
    conn = RecordingConn()

    AvailabilityStats().get_availability_totals(conn, build_filter(operators="check,lime"), "1 day", "MAX")

    query, params = conn.queries[0]
    assert "AND system_id IN %(operators)s" in query
    assert params["operators"] == ("check", "lime")


def test_totals_use_requested_aggregation_function():
    conn = RecordingConn()

    AvailabilityStats().get_availability_totals(conn, build_filter(), "1 hour", "AVG")

    query, _ = conn.queries[0]
    assert "AVG(total)" in query


def test_endpoint_response_contains_totals(client):
    class AdminACL:
        organisation_type = "ADMIN"
        operator_filters = set()
        municipality_filters = set()

        def is_authorized(self, d_filter):
            return True, None

    conn = RecordingConn(
        operator_rows=[("check", bucket(31), 4)],
        total_rows=[(bucket(31), 4)],
    )

    def _conn():
        yield conn

    from core.database import get_timescaledb_conn

    client.app.dependency_overrides[get_acl_user] = lambda: AdminACL()
    client.app.dependency_overrides[get_timescaledb_conn] = _conn

    response = client.get("/stats_v2/availability_stats", params={
        "zone_ids": "51856",
        "start_time": "2026-08-31T00:00:00Z",
        "end_time": "2026-09-01T00:00:00Z",
        "aggregation_level": "day",
        "aggregation_function": "MAX",
        "group_by": "operator",
    })

    assert response.status_code == 200
    body = response.json()["availability_stats"]
    assert body["totals"] == [{"time": "2026-08-31T00:00:00", "total": 4}]
