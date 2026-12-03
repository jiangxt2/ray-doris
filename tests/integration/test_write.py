from __future__ import annotations

import base64
import json
import sys
from collections.abc import Iterator
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from typing import Any
from urllib.parse import quote, urlencode, urlsplit

import pyarrow as pa
import pymysql
import pytest
import ray
from ray import cloudpickle

from ray_doris import (
    DorisAmbiguousWriteError,
    DorisConnection,
    DorisPermissionError,
    DorisTable,
    DorisTableCompatibilityError,
    write_doris,
)

pytestmark = pytest.mark.integration


@dataclass(frozen=True)
class _ResponseDropConnection(DorisConnection):
    proxy_port: int = 0

    def endpoint(self, table: DorisTable) -> str:
        path = urlsplit(super().endpoint(table)).path
        return f"http://127.0.0.1:{self.proxy_port}{path}"


@pytest.fixture
def response_drop_connection() -> Iterator[type[_ResponseDropConnection]]:
    """Ship the connection without pytest's module path on the Ray worker."""
    module = sys.modules[__name__]
    cloudpickle.register_pickle_by_value(module)
    try:
        yield _ResponseDropConnection
    finally:
        cloudpickle.unregister_pickle_by_value(module)


def _query(config: Any, sql: str) -> list[tuple[Any, ...]]:
    connection = pymysql.connect(
        host=config.host,
        port=config.mysql_port,
        user=config.user,
        password=config.password,
        database=config.database,
        autocommit=True,
        connect_timeout=10,
        read_timeout=30,
        write_timeout=30,
    )
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql)
            return list(cursor.fetchall())
    finally:
        connection.close()


def _from_pydict(values: dict[str, list[Any]]) -> ray.data.Dataset:
    return ray.data.from_arrow(pa.table(values))


def test_duplicate_stream_load_round_trips_rows_and_reports_doris_statistics(
    doris_config, caplog
) -> None:
    caplog.set_level("INFO", logger="ray_doris")
    result = write_doris(
        _from_pydict(
            {
                "id": [101, 102],
                "category": ["write-a", "write-b"],
                "score": [10, 20],
                "payload": ['{"source":"a"}', '{"source":"b"}'],
            }
        ),
        connection=doris_config.write_connection(),
        table=doris_config.write_table("write_events"),
        batch_rows=1,
    )
    assert result.status == "success"
    assert result.batches == 2
    assert result.attempted_rows == 2
    assert result.loaded_rows == 2
    assert result.filtered_rows == 0
    assert result.ray_num_rows == 2
    assert "Doris write completed status=success" in caplog.text
    assert "loaded_rows=2" in caplog.text
    assert _query(
        doris_config,
        "SELECT id, category, score FROM write_events WHERE id IN (101, 102) ORDER BY id",
    ) == [(101, "write-a", 10), (102, "write-b", 20)]


def test_lost_stream_load_response_exposes_the_committed_label(
    doris_config, response_drop_connection
) -> None:
    received_labels: list[str] = []
    doris_responses: list[dict[str, Any]] = []

    class DropResponse(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_PUT(self) -> None:
            self.close_connection = True
            self.connection.settimeout(15)
            label = self.headers["Label"]
            assert label is not None
            received_labels.append(label)
            payload = self.rfile.read(int(self.headers["Content-Length"]))
            headers = {
                name: value
                for name, value in self.headers.items()
                if name.lower() not in {"host", "connection"}
            }
            with closing(
                HTTPConnection(doris_config.be_host, doris_config.be_http_port, timeout=15)
            ) as upstream:
                upstream.request("PUT", self.path, body=payload, headers=headers)
                with upstream.getresponse() as response:
                    doris_responses.append(json.load(response))
            # Close the client connection after Doris has answered without returning its reply.

    dataset = _from_pydict(
        {
            "id": [103],
            "category": ["lost-response"],
            "score": [30],
            "payload": ['{"source":"fault"}'],
        }
    )
    with HTTPServer(("127.0.0.1", 0), DropResponse) as proxy:
        thread = Thread(target=proxy.serve_forever, daemon=True)
        thread.start()
        try:
            connection = response_drop_connection(
                host=doris_config.host,
                mysql_port=doris_config.mysql_port,
                username=doris_config.user,
                password=doris_config.password,
                proxy_port=proxy.server_port,
                request_timeout_seconds=30,
            )
            with pytest.raises(DorisAmbiguousWriteError) as captured:
                write_doris(
                    dataset, connection=connection, table=doris_config.write_table("write_events")
                )
        finally:
            proxy.shutdown()
            thread.join()

    label = captured.value.label
    assert label is not None
    assert received_labels == [label]
    assert [(reply["Status"], reply["Label"]) for reply in doris_responses] == [("Success", label)]

    authorization = base64.b64encode(
        f"{doris_config.user}:{doris_config.password}".encode()
    ).decode("ascii")
    database = quote(doris_config.database, safe="")
    query = urlencode({"label": label})
    with closing(HTTPConnection(doris_config.host, doris_config.http_port, timeout=15)) as fe:
        fe.request(
            "GET",
            f"/api/{database}/get_load_state?{query}",
            headers={"Authorization": f"Basic {authorization}"},
        )
        with fe.getresponse() as response:
            assert response.status == 200
            state = json.load(response)
    assert state["code"] == 0
    assert state["data"] == "VISIBLE"
    assert _query(doris_config, "SELECT id, category FROM write_events WHERE id = 103") == [
        (103, "lost-response")
    ]


def test_unique_key_upsert_replaces_the_existing_row(doris_config) -> None:
    connection = doris_config.write_connection()
    table = doris_config.write_table("unique_events")
    write_doris(
        _from_pydict({"id": [201], "category": ["old"], "score": [1], "payload": ['{"v":"old"}']}),
        connection=connection,
        table=table,
        operation="upsert",
    )
    result = write_doris(
        _from_pydict({"id": [201], "category": ["new"], "score": [2], "payload": ['{"v":"new"}']}),
        connection=connection,
        table=table,
        operation="upsert",
    )
    assert result.loaded_rows == 1
    assert _query(
        doris_config,
        "SELECT id, category, score FROM unique_events WHERE id = 201",
    ) == [(201, "new", 2)]


def test_merge_on_write_partial_update_preserves_omitted_columns(doris_config) -> None:
    connection = doris_config.write_connection()
    table = doris_config.write_table("partial_events")
    write_doris(
        _from_pydict({"id": [301], "category": ["old"], "score": [10], "payload": ['{"v":"old"}']}),
        connection=connection,
        table=table,
        operation="upsert",
    )
    result = write_doris(
        _from_pydict({"id": [301], "category": ["new"]}),
        connection=connection,
        table=table,
        operation="partial_update",
    )
    assert result.loaded_rows == 1
    assert _query(
        doris_config,
        "SELECT id, category, score, payload FROM partial_events WHERE id = 301",
    ) == [(301, "new", 10, '{"v":"old"}')]


def test_aggregate_key_stream_load_keeps_doris_aggregation_semantics(doris_config) -> None:
    result = write_doris(
        _from_pydict({"id": [401, 401], "score": [2, 3]}),
        connection=doris_config.write_connection(),
        table=doris_config.write_table("aggregate_events"),
    )
    assert result.loaded_rows == 2
    assert _query(doris_config, "SELECT id, score FROM aggregate_events WHERE id = 401") == [
        (401, 5)
    ]


def test_supported_scalar_types_round_trip_through_parquet_stream_load(doris_config) -> None:
    table = pa.table(
        {
            "id": pa.array([501], type=pa.int64()),
            "category": pa.array(["typed"], type=pa.string()),
            "amount": pa.array([Decimal("42.123456")], type=pa.decimal128(20, 6)),
            "created_at": pa.array(
                [datetime(2026, 2, 3, 4, 5, 6, 123456)], type=pa.timestamp("us")
            ),
            "event_date": pa.array([date(2026, 2, 3)], type=pa.date32()),
            "active": pa.array([True], type=pa.bool_()),
            "large_value": pa.array(
                [Decimal("170141183460469231731687303715884105727")],
                type=pa.decimal256(39, 0),
            ),
            "payload": pa.array(['{"source":"typed"}'], type=pa.string()),
        }
    )
    result = write_doris(
        ray.data.from_arrow(table),
        connection=doris_config.write_connection(),
        table=doris_config.write_table("records"),
    )
    assert result.loaded_rows == 1
    row = _query(
        doris_config,
        "SELECT category, amount, created_at, event_date, active, large_value "
        "FROM records WHERE id = 501",
    )[0]
    assert row[0] == "typed"
    assert row[1] == Decimal("42.123456")
    assert row[2] == datetime(2026, 2, 3, 4, 5, 6, 123456)
    assert row[3] == date(2026, 2, 3)
    assert row[4] in (1, True)
    assert str(row[5]) == "170141183460469231731687303715884105727"


def test_write_metadata_permission_is_rejected_before_upload(doris_config) -> None:
    with pytest.raises(DorisPermissionError):
        write_doris(
            _from_pydict({"id": [601], "category": ["denied"], "score": [1], "payload": ["{}"]}),
            connection=doris_config.write_connection(
                user=doris_config.reader_user,
                password=doris_config.reader_password,
            ),
            table=doris_config.write_table("write_events"),
        )
    assert _query(doris_config, "SELECT id FROM write_events WHERE id = 601") == []


def test_invalid_write_schema_fails_before_stream_load(doris_config) -> None:
    with pytest.raises(DorisTableCompatibilityError):
        write_doris(
            _from_pydict(
                {"id": [701], "category": ["bad"], "score": ["not-an-int"], "payload": ["{}"]}
            ),
            connection=doris_config.write_connection(),
            table=doris_config.write_table("write_events"),
        )
    assert _query(doris_config, "SELECT id FROM write_events WHERE id = 701") == []


def test_empty_dataset_has_zero_batches_and_no_metadata_requirement(doris_config) -> None:
    result = write_doris(
        ray.data.range(0),
        connection=doris_config.write_connection(),
        table=doris_config.write_table("write_events"),
    )
    assert result.status == "success"
    assert result.batches == 0
    assert result.attempted_rows == 0
