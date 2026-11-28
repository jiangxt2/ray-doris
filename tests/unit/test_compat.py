from types import SimpleNamespace
from typing import Iterable
from unittest.mock import Mock

import pyarrow as pa
import pytest
from ray.data.block import BlockMetadata

from ray_doris import _compat
from ray_doris._errors import DorisConfigurationError


def metadata() -> BlockMetadata:
    return BlockMetadata(num_rows=None, size_bytes=None, exec_stats=None, input_files=None)


@pytest.fixture
def predicate_hooks(monkeypatch):
    class PredicateSource:
        def supports_predicate_pushdown(self):
            return False

        def get_current_predicate(self):
            return None

        def apply_predicate(self, predicate_expr):
            return self

    monkeypatch.setattr(_compat, "Datasource", PredicateSource)
    return PredicateSource


@pytest.mark.parametrize("version", ["2.57.0", "2.60.0", "3.0.0rc1"])
def test_native_predicate_capability_depends_on_public_hooks(
    monkeypatch, predicate_hooks, version
) -> None:
    monkeypatch.setattr(_compat, "_RAY_VERSION", version)
    assert _compat.supports_native_predicates()
    monkeypatch.setattr(predicate_hooks, "apply_predicate", lambda self, wrong: self)
    assert _compat.supports_native_predicates()
    monkeypatch.setattr(predicate_hooks, "apply_predicate", lambda self, value, extra: self)
    assert not _compat.supports_native_predicates()
    monkeypatch.delattr(predicate_hooks, "apply_predicate")
    assert not _compat.supports_native_predicates()


def test_native_predicate_capability_requires_expression_nodes(
    monkeypatch, predicate_hooks
) -> None:
    monkeypatch.setattr(_compat, "import_module", lambda name: object())
    assert not _compat.supports_native_predicates()


def test_native_predicate_capability_requires_operations(monkeypatch, predicate_hooks) -> None:
    nodes = SimpleNamespace(
        BinaryExpr=type("BinaryExpr", (), {}),
        ColumnExpr=type("ColumnExpr", (), {}),
        LiteralExpr=type("LiteralExpr", (), {}),
        UnaryExpr=type("UnaryExpr", (), {}),
        Operation=type("Operation", (), {}),
    )
    monkeypatch.setattr(_compat, "import_module", lambda name: nodes)
    assert not _compat.supports_native_predicates()


def test_missing_expression_module_disables_predicates(monkeypatch, predicate_hooks) -> None:
    def missing_module(name):
        raise ModuleNotFoundError(name=name)

    monkeypatch.setattr(_compat, "import_module", missing_module)
    assert not _compat.supports_native_predicates()


def test_unrelated_expression_import_error_is_not_suppressed(monkeypatch, predicate_hooks) -> None:
    def missing_dependency(name):
        raise ModuleNotFoundError(name="other_dependency")

    monkeypatch.setattr(_compat, "import_module", missing_dependency)
    with pytest.raises(ModuleNotFoundError) as error:
        _compat.supports_native_predicates()
    assert error.value.name == "other_dependency"


def read_fn() -> Iterable[pa.Table]:
    return [pa.table({"id": [1]})]


@pytest.mark.parametrize(
    "version",
    [
        "2.57.0",
        "2.58.0",
        "2.58.99",
        "2.59.0",
        "2.59.0+vendor.1",
        "2.58.0+vendor.1",
        "2.60.0",
        "3.0.0",
        "2.58.0.dev0",
        "2.58.0.post1",
    ],
)
def test_supported_ray_version_window(monkeypatch, version) -> None:
    monkeypatch.setattr(_compat, "_RAY_VERSION", version)
    _compat.ensure_supported_ray_version()


@pytest.mark.parametrize(
    "version",
    [
        "2.49.2",
        "2.56.1",
        "2.56.99",
        "2.49.2rc1",
        "2.57.0rc1",
        "2.58.0garbage",
        "unknown",
    ],
)
def test_unsupported_ray_version_fails_fast(monkeypatch, version) -> None:
    monkeypatch.setattr(_compat, "_RAY_VERSION", version)
    with pytest.raises(DorisConfigurationError, match=r">=2\.57\.0"):
        _compat.ensure_supported_ray_version()


def test_installed_read_task_matches_supported_contract() -> None:
    expected_metadata = metadata()
    expected_schema = pa.schema([("id", pa.int64())])

    task = _compat.make_read_task(read_fn, expected_metadata, expected_schema, None)

    assert task.metadata is expected_metadata
    assert task.schema == expected_schema
    blocks = list(task.read_fn())
    assert len(blocks) == 1
    assert isinstance(blocks[0], pa.Table)
    assert blocks[0].equals(pa.table({"id": [1]}))


def test_make_read_task_supports_ray_249_signature_fixture(monkeypatch) -> None:
    constructor = Mock()

    def read_task(read_fn, metadata, schema=None):
        constructor(read_fn=read_fn, metadata=metadata, schema=schema)
        return "task"

    monkeypatch.setattr(_compat, "ReadTask", read_task)
    assert _compat.make_read_task(read_fn, metadata(), pa.schema([]), None) == "task"
    constructor.assert_called_once()


def test_make_read_task_supports_current_signature_fixture(monkeypatch) -> None:
    constructor = Mock()

    def read_task(read_fn, metadata, schema=None, per_task_row_limit=None):
        constructor(
            read_fn=read_fn,
            metadata=metadata,
            schema=schema,
            per_task_row_limit=per_task_row_limit,
        )
        return "task"

    monkeypatch.setattr(_compat, "ReadTask", read_task)
    assert _compat.make_read_task(read_fn, metadata(), pa.schema([]), 10) == "task"
    assert constructor.call_args.kwargs["per_task_row_limit"] == 10


def test_make_read_task_rejects_signature_without_schema(monkeypatch) -> None:
    def read_task(read_fn, metadata):
        return None

    monkeypatch.setattr(_compat, "ReadTask", read_task)
    with pytest.raises(DorisConfigurationError, match=r"ReadTask.*>=2\.57\.0"):
        _compat.make_read_task(read_fn, metadata(), pa.schema([]), None)


def test_make_read_task_rejects_non_null_limit_on_old_ray(monkeypatch) -> None:
    def read_task(read_fn, metadata, schema=None):
        return None

    monkeypatch.setattr(_compat, "ReadTask", read_task)
    with pytest.raises(DorisConfigurationError, match="per_task_row_limit"):
        _compat.make_read_task(read_fn, metadata(), pa.schema([]), 1)


def test_make_read_task_does_not_retry_internal_type_error(monkeypatch) -> None:
    calls = 0

    def read_task(read_fn, metadata, schema=None):
        nonlocal calls
        calls += 1
        raise TypeError("constructor bug")

    monkeypatch.setattr(_compat, "ReadTask", read_task)
    with pytest.raises(TypeError, match="constructor bug"):
        _compat.make_read_task(read_fn, metadata(), pa.schema([]), None)
    assert calls == 1


@pytest.mark.parametrize("version", ["2.57.0", "2.60.0", "3.0.0rc1"])
def test_projection_capability_requires_public_signature(monkeypatch, version) -> None:
    class ProjectionSource:
        def supports_projection_pushdown(self):
            return False

        def get_projection_map(self):
            return None

        def apply_projection(self, projection_map):
            return self

    class Accessor:
        def select(self, columns):
            return columns

    monkeypatch.setattr(_compat, "Datasource", ProjectionSource)
    monkeypatch.setattr(_compat, "BlockAccessor", Accessor)
    monkeypatch.setattr(_compat, "_RAY_VERSION", version)
    assert _compat.supports_projection_pushdown()
    monkeypatch.delattr(Accessor, "select")
    assert not _compat.supports_projection_pushdown()
    monkeypatch.setattr(Accessor, "select", lambda self, columns: columns, raising=False)
    monkeypatch.setattr(ProjectionSource, "apply_projection", lambda self, changed: self)
    assert _compat.supports_projection_pushdown()
    monkeypatch.setattr(ProjectionSource, "apply_projection", lambda self, value, extra: self)
    assert not _compat.supports_projection_pushdown()
    monkeypatch.delattr(ProjectionSource, "apply_projection")
    assert not _compat.supports_projection_pushdown()
