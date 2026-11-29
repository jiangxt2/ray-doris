"""Small, explicit compatibility layer for supported Ray V1 releases."""

from __future__ import annotations

import inspect
import logging
from importlib import import_module
from typing import Any, Callable, Iterable, Mapping, Optional

import pyarrow as pa
import ray
from packaging.version import InvalidVersion, Version
from ray.data.block import BlockAccessor, BlockMetadata
from ray.data.datasource import Datasink, Datasource, ReadTask
from ray.data.datasource.partitioning import Partitioning, PartitionStyle

from ray_doris._errors import DorisConfigurationError, _NativeReadNotApplicableError

_MIN_RAY_VERSION = Version("2.57.0")
_RAY_VERSION = ray.__version__
logger = logging.getLogger(__name__)


def _accepts_positional(method: Any, count: int) -> bool:
    if not callable(method):
        return False
    try:
        inspect.signature(method).bind(*([None] * count))
    except (TypeError, ValueError):
        return False
    return True


def supports_projection_pushdown() -> bool:
    """Check the public projection and block selection interfaces."""
    for name, count in (
        ("supports_projection_pushdown", 1),
        ("get_projection_map", 1),
        ("apply_projection", 2),
    ):
        method = getattr(Datasource, name, None)
        if not _accepts_positional(method, count):
            return False
    return _accepts_positional(getattr(BlockAccessor, "select", None), 2)


def project_empty_block(block: pa.Table) -> pa.Table:
    """Use Ray's public block API to preserve native empty-projection row counts."""
    selected = BlockAccessor.for_block(block).select([])
    return BlockAccessor.for_block(selected).to_arrow()


def ensure_supported_ray_version() -> None:
    """Require the package's minimum Ray version before network access."""
    try:
        release = Version(_RAY_VERSION)
    except InvalidVersion as exc:
        raise DorisConfigurationError(
            f"Ray >=2.57.0 required; invalid version {_RAY_VERSION!r}"
        ) from exc
    if release < _MIN_RAY_VERSION:
        raise DorisConfigurationError(
            f"ray-doris requires Ray >=2.57.0; found Ray {_RAY_VERSION!r}"
        )


def ensure_native_ray_version() -> None:
    """Check public reader capabilities within the package compatibility window."""
    ensure_supported_ray_version()
    required = {
        "paths",
        "filesystem",
        "columns",
        "partitioning",
        "file_extensions",
        "concurrency",
        "override_num_blocks",
        "ray_remote_args",
    }
    if not required <= inspect.signature(ray.data.read_parquet).parameters.keys():
        raise _NativeReadNotApplicableError("Ray lacks required public Parquet reader parameters")
    if (
        not {"batch_format", "batch_size", "concurrency"}
        <= inspect.signature(ray.data.Dataset.map_batches).parameters.keys()
    ):
        raise _NativeReadNotApplicableError("Ray lacks required public batch mapping parameters")


def ensure_iceberg_ray_version() -> None:
    """Require the public Iceberg reader and batch mapping contracts."""
    ensure_supported_ray_version()
    ensure_iceberg_stream_context(ray.data.DataContext.get_current())
    reader = getattr(ray.data, "read_iceberg", None)
    required = {
        "table_identifier",
        "snapshot_id",
        "selected_fields",
        "catalog_kwargs",
        "override_num_blocks",
        "ray_remote_args",
    }
    if not callable(reader) or not required <= inspect.signature(reader).parameters.keys():
        raise _NativeReadNotApplicableError("Ray lacks the required Iceberg reader contract")
    if (
        not {"batch_format", "batch_size"}
        <= inspect.signature(ray.data.Dataset.map_batches).parameters.keys()
    ):
        raise _NativeReadNotApplicableError("Ray lacks the required public batch mapper")


def ensure_iceberg_stream_context(context: Any) -> None:
    """Reject Ray settings that can replay or discard source blocks."""
    if (
        not hasattr(context, "raise_original_map_exception")
        or getattr(context, "max_errored_blocks", 0) != 0
        or getattr(context, "retried_map_errors", False)
    ):
        logger.warning("Iceberg native read is unavailable with this Ray error policy")
        raise _NativeReadNotApplicableError("Ray error handling requires Doris execution")


def native_uses_datasource_v2() -> bool:
    """Identify the configured reader or the supported legacy public signature."""
    ensure_native_ray_version()
    context = ray.data.DataContext.get_current()
    if hasattr(context, "use_datasource_v2"):
        value = context.use_datasource_v2
        if not isinstance(value, bool):
            raise _NativeReadNotApplicableError(
                "Ray reader selection is not a known boolean setting"
            )
        return value
    if "ignore_missing_paths" not in inspect.signature(ray.data.read_parquet).parameters:
        return False
    raise _NativeReadNotApplicableError("Ray reader generation cannot be established")


def native_parquet_options(
    *, base_dir: str, filesystem: Any, partitioning: Optional[Partitioning]
) -> dict[str, Any]:
    """Adapt public parameters without leaking new kwargs to legacy Arrow."""
    ensure_native_ray_version()
    options: dict[str, Any] = {}
    if "ignore_missing_paths" in inspect.signature(ray.data.read_parquet).parameters:
        options["ignore_missing_paths"] = False
    elif partitioning is None:
        # Legacy readers cannot combine projected columns with partitioning=None.
        # An explicit empty scheme retains projection without discovering parent keys.
        ensure_native_partitioning()
        partitioning = Partitioning(
            PartitionStyle.HIVE,
            base_dir=base_dir,
            field_names=[],
            field_types={},
            filesystem=filesystem,
        )
    options["partitioning"] = partitioning
    return options


def ensure_native_partitioning() -> None:
    """Require typed partition metadata only for partitioned sources."""
    if (
        not {"base_dir", "field_names", "field_types", "filesystem"}
        <= inspect.signature(Partitioning).parameters.keys()
    ):
        raise _NativeReadNotApplicableError("Ray lacks required typed Hive partitioning parameters")


def make_read_task(
    read_fn: Callable[[], Iterable[pa.Table]],
    metadata: BlockMetadata,
    schema: Optional[pa.Schema],
    per_task_row_limit: Optional[int],
) -> ReadTask:
    """Construct a ReadTask without hiding version or read-function TypeErrors."""
    ensure_supported_ray_version()
    parameters = inspect.signature(ReadTask).parameters
    kwargs: dict[str, Any] = {"read_fn": read_fn, "metadata": metadata}
    if "schema" not in parameters:
        raise DorisConfigurationError(
            "installed Ray ReadTask lacks required schema support within the "
            "Ray >=2.57.0 dependency range"
        )
    kwargs["schema"] = schema
    if "per_task_row_limit" in parameters:
        kwargs["per_task_row_limit"] = per_task_row_limit
    elif per_task_row_limit is not None:
        raise DorisConfigurationError(
            "this Ray version does not support non-null per_task_row_limit"
        )
    return ReadTask(**kwargs)


def supports_native_predicates() -> bool:
    """Check the public predicate hooks and expression nodes used by the compiler."""
    ensure_supported_ray_version()
    for name, count in (
        ("supports_predicate_pushdown", 1),
        ("get_current_predicate", 1),
        ("apply_predicate", 2),
    ):
        method = getattr(Datasource, name, None)
        if not _accepts_positional(method, count):
            return False
    try:
        nodes = import_module("ray.data.expressions")
    except ModuleNotFoundError as exc:
        if exc.name == "ray.data.expressions":
            return False
        raise
    if not all(
        isinstance(getattr(nodes, name, None), type)
        for name in ("BinaryExpr", "ColumnExpr", "LiteralExpr", "Operation", "UnaryExpr")
    ):
        return False
    return all(
        hasattr(nodes.Operation, name)
        for name in (
            "EQ",
            "NE",
            "LT",
            "LE",
            "GT",
            "GE",
            "AND",
            "OR",
            "NOT",
            "IS_NULL",
            "IS_NOT_NULL",
        )
    )


def validate_datasink_signature() -> None:
    """Validate the installed public Datasink signature against the release matrix."""
    ensure_supported_ray_version()
    parameters = inspect.signature(Datasink.on_write_start).parameters
    if "schema" not in parameters:
        raise DorisConfigurationError(
            "installed Ray Datasink.on_write_start signature does not match the supported "
            f"Ray {_RAY_VERSION} compatibility contract"
        )


def prepare_write_remote_args(
    ray_remote_args: Optional[Mapping[str, Any]],
) -> dict[str, Any]:
    """Freeze write task options and reject configurations that can replay side effects."""
    args = dict(ray_remote_args) if ray_remote_args is not None else {}
    for name in ("max_retries", "max_task_retries"):
        if name not in args:
            continue
        value = args[name]
        if isinstance(value, bool) or not isinstance(value, int) or value != 0:
            raise DorisConfigurationError(
                "Doris writes require Ray write task retry options to be exactly zero"
            )
    if args.get("retry_exceptions"):
        raise DorisConfigurationError(
            "Doris writes do not support Ray exception retries because a request may already "
            "have reached Doris"
        )
    args["max_retries"] = 0
    return args
