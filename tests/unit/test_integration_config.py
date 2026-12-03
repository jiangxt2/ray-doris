"""Verify the published-port and direct-backend integration fixtures."""

from unittest.mock import Mock

import pytest
from tests.integration import conftest as integration


@pytest.mark.parametrize("host", ["127.0.0.1", "test-frontend"])
def test_backend_defaults_to_frontend_host(monkeypatch, host):
    monkeypatch.setenv("DORIS_HOST", host)
    monkeypatch.delenv("DORIS_BE_HOST", raising=False)
    monkeypatch.delenv("DORIS_BE_HTTP_PORT", raising=False)

    config = integration._config_from_environment()
    connection = config.write_connection()

    assert config.be_host == host
    assert connection.redirect_hosts == (host,)
    assert connection.redirect_ports == (18040,)


def test_direct_backend_redirect_keeps_frontend_metadata_endpoint(monkeypatch):
    monkeypatch.setenv("DORIS_HOST", "127.0.0.1")
    monkeypatch.setenv("DORIS_BE_HOST", "172.16.127.3")
    monkeypatch.setenv("DORIS_BE_HTTP_PORT", "8040")
    config = integration._config_from_environment()
    connection = config.write_connection()
    connect = Mock(side_effect=AssertionError("Direct redirects must not alter backend tags"))
    monkeypatch.setattr(integration, "_connect", connect)

    integration._configure_stream_load_endpoint(config)

    assert connection.host == "127.0.0.1"
    assert connection.redirect_hosts == ("172.16.127.3",)
    assert connection.redirect_ports == (8040,)
    connect.assert_not_called()


def test_published_backend_port_configures_public_redirect(monkeypatch):
    monkeypatch.setenv("DORIS_HOST", "127.0.0.1")
    monkeypatch.delenv("DORIS_BE_HOST", raising=False)
    monkeypatch.setenv("DORIS_BE_HTTP_PORT", "18040")
    config = integration._config_from_environment()
    cursor = Mock()
    cursor.description = [("Host",), ("HeartbeatPort",)]
    cursor.fetchall.return_value = [("172.16.127.3", 9050)]
    connection = Mock()
    connection.cursor.return_value = cursor
    monkeypatch.setattr(integration, "_connect", Mock(return_value=connection))

    integration._configure_stream_load_endpoint(config)

    assert cursor.execute.call_args.args == (
        "ALTER SYSTEM MODIFY BACKEND '172.16.127.3:9050' SET "
        "('tag.location' = 'default', 'tag.public_endpoint' = '127.0.0.1:18040')",
    )
    cursor.close.assert_called_once_with()
    connection.close.assert_called_once_with()
