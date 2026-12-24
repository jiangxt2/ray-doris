from __future__ import annotations

import os
import time
from dataclasses import dataclass
from typing import Any

import pymysql
from _https_server import BACKEND_HTTPS_PORTS
from _observe_flight import BACKEND_ADDRESSES, counter_path

BUCKET_COUNT = 48
DATABASE = "ray_doris_slow_it"
DISTRIBUTED_TABLE = "distributed_records"
REPLICATED_TABLE = "replicated_records"
WRITE_TABLE = "distributed_write_records"
READER_USER = "ray_doris_reader"
READER_PASSWORD_ENV = "RAY_DORIS_READER_PASSWORD"


def _positive_env_int(name: str, default: int, maximum: int) -> int:
    raw_value = os.environ.get(name, str(default))
    try:
        value = int(raw_value)
    except ValueError as exc:
        raise RuntimeError(f"{name} must be an integer") from exc
    if not 1 <= value <= maximum:
        raise RuntimeError(f"{name} must be between 1 and {maximum}")
    return value


@dataclass(frozen=True)
class SlowITConfig:
    host: str
    mysql_port: int
    https_port: int
    stream_load_fault_port: int
    flight_port: int
    tls_ca: str
    row_count: int
    stress_seconds: int
    worker_ips: tuple[str, ...]
    database: str = DATABASE
    distributed_table: str = DISTRIBUTED_TABLE
    replicated_table: str = REPLICATED_TABLE
    write_table: str = WRITE_TABLE

    @classmethod
    def from_environment(cls) -> SlowITConfig:
        worker_ips = tuple(
            value.strip()
            for value in os.environ.get(
                "RAY_WORKER_IPS",
                "10.253.0.11,10.253.0.12,10.253.0.13",
            ).split(",")
            if value.strip()
        )
        if len(worker_ips) != 3:
            raise RuntimeError("RAY_WORKER_IPS must contain exactly three addresses")
        return cls(
            host=os.environ.get("DORIS_HOST", "fe"),
            mysql_port=int(os.environ.get("DORIS_MYSQL_PORT", "9030")),
            https_port=int(os.environ.get("DORIS_HTTPS_PORT", "18443")),
            stream_load_fault_port=int(os.environ.get("DORIS_STREAM_LOAD_FAULT_PORT", "18445")),
            flight_port=int(os.environ.get("DORIS_FLIGHT_PORT", "8070")),
            tls_ca=os.environ.get("DORIS_TLS_CA", "/tls/ca.pem"),
            row_count=_positive_env_int("RAY_DORIS_ROW_COUNT", 10_000, 50_000_000),
            stress_seconds=_positive_env_int(
                "RAY_DORIS_STRESS_SECONDS",
                5,
                86_400,
            ),
            worker_ips=worker_ips,
        )

    @property
    def expected_id_sum(self) -> int:
        return self.row_count * (self.row_count - 1) // 2

    def reader_kwargs(
        self,
        *,
        table: str,
        transport: str = "mysql",
        **kwargs: Any,
    ) -> dict[str, Any]:
        values: dict[str, Any] = {
            "table": f"{self.database}.{table}",
            "host": self.host,
            "mysql_port": self.mysql_port,
            "http_port": self.https_port,
            "http_scheme": "https",
            "flight_port": self.flight_port,
            "flight_scheme": "grpc",
            "user": READER_USER,
            "password_env": READER_PASSWORD_ENV,
            "transport": transport,
            "on_query_plan_error": "error",
            "connect_timeout": 30.0,
            "query_plan_timeout": 30.0,
            "http_ca_file": self.tls_ca,
            "client_kwargs": {
                "ssl": {
                    "ca": self.tls_ca,
                    "check_hostname": True,
                },
                "read_timeout": 180,
                "write_timeout": 180,
            },
            "flight_options": {
                "adbc.flight.sql.rpc.timeout_seconds.query": "180",
                "adbc.flight.sql.rpc.timeout_seconds.fetch": "180",
            },
        }
        values.update(kwargs)
        return values

    def write_connection(self):
        from ray_doris import DorisConnection

        return DorisConnection(
            host=self.host,
            http_port=self.https_port,
            mysql_port=self.mysql_port,
            http_secure=True,
            http_ca_file=self.tls_ca,
            mysql_ca_file=self.tls_ca,
            redirect_hosts=(self.host,),
            redirect_ports=tuple(BACKEND_HTTPS_PORTS.values()),
            redirect_policy="public",
            connect_timeout_seconds=30.0,
            request_timeout_seconds=180.0,
        )


def mysql_connection(config: SlowITConfig):
    return pymysql.connect(
        host=config.host,
        port=config.mysql_port,
        user="root",
        password="",
        charset="utf8mb4",
        autocommit=True,
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=30,
        read_timeout=180,
        write_timeout=180,
        ssl={"ca": config.tls_ca, "check_hostname": True},
    )


def _reader_password() -> str:
    password = os.environ.get(READER_PASSWORD_ENV)
    if not password:
        raise RuntimeError(f"{READER_PASSWORD_ENV} must be set to a non-empty test credential")
    if not password.isascii() or not password.isalnum():
        raise RuntimeError(f"{READER_PASSWORD_ENV} must contain only ASCII letters and digits")
    return password


def reader_mysql_connection(config: SlowITConfig):
    return pymysql.connect(
        host=config.host,
        port=config.mysql_port,
        user=READER_USER,
        password=_reader_password(),
        database=config.database,
        charset="utf8mb4",
        autocommit=True,
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=30,
        read_timeout=180,
        write_timeout=180,
        ssl={"ca": config.tls_ca, "check_hostname": True},
    )


def query_rows(config: SlowITConfig, sql: str) -> list[dict[str, Any]]:
    connection = mysql_connection(config)
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(sql)
            rows: list[dict[str, Any]] = []
            while True:
                batch = cursor.fetchmany(256)
                if not batch:
                    return rows
                rows.extend(batch)
        finally:
            cursor.close()
    finally:
        connection.close()


def flight_backend_traffic() -> dict[str, tuple[int, int]]:
    totals = dict.fromkeys(BACKEND_ADDRESSES, (0, 0))
    for worker in ("ray-worker-1", "ray-worker-2", "ray-worker-3"):
        counts = counter_path(worker).read_text(encoding="ascii").splitlines()
        for address, count in zip(BACKEND_ADDRESSES, counts, strict=True):
            connections, payload = count.split()
            total_connections, total_payload = totals[address]
            totals[address] = (total_connections + int(connections), total_payload + int(payload))
    return totals


def execute(config: SlowITConfig, sql: str) -> None:
    connection = mysql_connection(config)
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(sql)
        finally:
            cursor.close()
    finally:
        connection.close()


def alive_backends(config: SlowITConfig) -> list[dict[str, Any]]:
    return [
        row for row in query_rows(config, "SHOW BACKENDS") if str(row["Alive"]).lower() == "true"
    ]


def wait_for_backend_count(
    config: SlowITConfig,
    expected: int,
    *,
    timeout_seconds: int = 300,
) -> list[dict[str, Any]]:
    deadline = time.monotonic() + timeout_seconds
    last_error: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            rows = alive_backends(config)
            if len(rows) == expected and all(
                str(row.get(column, "")).strip() not in {"", "0", "0.000", "0.000 B"}
                for row in rows
                for column in ("AvailCapacity", "TotalCapacity")
            ):
                return rows
        except (OSError, pymysql.MySQLError, KeyError) as exc:
            last_error = exc
        time.sleep(2)
    raise RuntimeError(
        f"Doris did not report exactly {expected} alive backends with registered storage"
    ) from last_error


def configure_stream_load_endpoints(config: SlowITConfig) -> None:
    for backend in alive_backends(config):
        host = str(backend["Host"])
        heartbeat_port = int(backend["HeartbeatPort"])
        endpoint = f"{config.host}:{BACKEND_HTTPS_PORTS[host]}"
        execute(
            config,
            f"ALTER SYSTEM MODIFY BACKEND '{host}:{heartbeat_port}' SET "
            f"('tag.location' = 'default', 'tag.public_endpoint' = '{endpoint}')",
        )


def setup_tables(config: SlowITConfig) -> None:
    wait_for_backend_count(config, 3)
    configure_stream_load_endpoints(config)
    execute(config, f"DROP DATABASE IF EXISTS `{config.database}`")
    execute(config, f"CREATE DATABASE `{config.database}`")
    execute(
        config,
        f"""
        CREATE TABLE `{config.database}`.`{config.distributed_table}` (
            `id` BIGINT NOT NULL,
            `shard` INT NOT NULL,
            `payload` VARCHAR(128) NULL,
            `ray_worker` VARCHAR(64) NULL
        ) ENGINE=OLAP
        DUPLICATE KEY(`id`)
        DISTRIBUTED BY HASH(`id`) BUCKETS {BUCKET_COUNT}
        PROPERTIES ("replication_num" = "1")
        """,
    )
    reader_password = _reader_password()
    execute(config, f"DROP USER IF EXISTS '{READER_USER}'@'%'")
    execute(
        config,
        f"CREATE USER '{READER_USER}'@'%' IDENTIFIED BY '{reader_password}'",
    )
    execute(
        config,
        f"GRANT SELECT_PRIV ON internal.{config.database}.* TO '{READER_USER}'@'%'",
    )
    execute(
        config,
        f"""
        CREATE TABLE `{config.database}`.`{config.replicated_table}` (
            `id` BIGINT NOT NULL,
            `shard` INT NOT NULL,
            `payload` VARCHAR(128) NULL,
            `ray_worker` VARCHAR(64) NULL
        ) ENGINE=OLAP
        DUPLICATE KEY(`id`)
        DISTRIBUTED BY HASH(`id`) BUCKETS {BUCKET_COUNT}
        PROPERTIES ("replication_num" = "3")
        """,
    )
    execute(
        config,
        f"""
        CREATE TABLE `{config.database}`.`{config.write_table}` (
            `id` BIGINT NOT NULL,
            `shard` INT NOT NULL,
            `payload` VARCHAR(128) NULL,
            `ray_worker` VARCHAR(64) NULL
        ) ENGINE=OLAP
        DUPLICATE KEY(`id`)
        DISTRIBUTED BY HASH(`id`) BUCKETS {BUCKET_COUNT}
        PROPERTIES ("replication_num" = "3")
        """,
    )
    execute(
        config,
        f"""
        INSERT INTO `{config.database}`.`{config.distributed_table}`
        SELECT
            number,
            CAST(number % 1024 AS INT),
            CONCAT('payload-', CAST(number AS STRING)),
            NULL
        FROM numbers("number" = "{config.row_count}")
        """,
    )
    execute(
        config,
        f"""
        INSERT INTO `{config.database}`.`{config.replicated_table}`
        SELECT *
        FROM `{config.database}`.`{config.distributed_table}`
        """,
    )
    rows = query_rows(
        config,
        f"""
        SELECT COUNT(*) AS row_count, SUM(id) AS id_sum
        FROM `{config.database}`.`{config.distributed_table}`
        """,
    )
    if len(rows) != 1:
        raise RuntimeError("Doris fixture validation returned an unexpected row count")
    if int(rows[0]["row_count"]) != config.row_count:
        raise RuntimeError("Doris fixture row count is incomplete")
    if int(rows[0]["id_sum"]) != config.expected_id_sum:
        raise RuntimeError("Doris fixture checksum is incomplete")


def replica_distribution(
    config: SlowITConfig,
    table: str,
) -> list[dict[str, Any]]:
    return query_rows(
        config,
        f"SHOW REPLICA DISTRIBUTION FROM `{config.database}`.`{table}`",
    )
