import logging
import socket
from unittest.mock import MagicMock

import pytest

from ..consumer import prefect_consumer
from ..consumer.prefect_consumer import EndstationFilter, configure_logger, get_arg_parser


def test_arg_parser():
    "Test that CLI arguments are assigned as expected"
    args = ["arg_0", "arg_1"]
    arg_parser = get_arg_parser()
    parsed_args = arg_parser.parse_args(args)

    assert parsed_args.endstation == "arg_0"
    assert parsed_args.deployment_name == "arg_1"
    assert parsed_args.kafka_config_file == "/etc/bluesky/kafka.yml"


def test_configure_logger_without_loki_url(monkeypatch):
    "Test that a regular StreamHandler is used when LOKI_URL is not set"
    monkeypatch.delenv("LOKI_URL", raising=False)
    mock_loki_handler = MagicMock()
    monkeypatch.setattr(prefect_consumer, "LokiLoggerHandler", mock_loki_handler)

    logger = logging.getLogger(prefect_consumer.__name__)
    original_handlers = list(logger.handlers)
    original_level = logger.level
    logger.handlers.clear()
    logger.setLevel(logging.NOTSET)
    try:
        configured_logger = configure_logger()
        assert configured_logger is logger
        assert configured_logger.getEffectiveLevel() == logging.INFO
        assert len(configured_logger.handlers) == 1
        assert isinstance(configured_logger.handlers[0], logging.StreamHandler)
        mock_loki_handler.assert_not_called()
    finally:
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)


@pytest.mark.parametrize(
    "loki_host, expected_host",
    [
        (None, socket.getfqdn()),
        ("custom-host.example.com", "custom-host.example.com"),
    ],
)
def test_configure_logger_with_loki_url(monkeypatch, loki_host, expected_host):
    "Test that LokiLoggerHandler is used at INFO level when LOKI_URL is set"
    monkeypatch.setenv("LOKI_URL", "https://loki.example.com/loki/api/v1/push")
    monkeypatch.setenv("LOKI_ENVIRONMENT", "production")
    monkeypatch.setenv("LOKI_PUSH_SECRET", "test-secret")
    if loki_host is None:
        monkeypatch.delenv("LOKI_HOST", raising=False)
    else:
        monkeypatch.setenv("LOKI_HOST", loki_host)
    fake_handler = logging.NullHandler()
    mock_loki_handler = MagicMock(return_value=fake_handler)
    monkeypatch.setattr(prefect_consumer, "LokiLoggerHandler", mock_loki_handler)

    logger = logging.getLogger(prefect_consumer.__name__)
    original_handlers = list(logger.handlers)
    original_level = logger.level
    logger.handlers.clear()
    logger.setLevel(logging.NOTSET)
    try:
        configured_logger = configure_logger()
        assert configured_logger is logger
        assert configured_logger.getEffectiveLevel() == logging.INFO
        assert configured_logger.handlers == [fake_handler]
        mock_loki_handler.assert_called_once()
        _, kwargs = mock_loki_handler.call_args
        assert kwargs["url"] == "https://loki.example.com/loki/api/v1/push"
        assert kwargs["labels"] == {
            "service_name": "bluesky-prefect2-kafka-consumer",
            "deployment_environment_name": "production",
            "host": expected_host,
        }
        assert "label_keys" not in kwargs
        assert kwargs["additional_headers"] == {"loki-push-secret": "test-secret"}
    finally:
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)


def test_endstation_filter():
    "Test that EndstationFilter attaches endstation to log records"
    log_filter = EndstationFilter("test-endstation")
    record = logging.LogRecord(
        name=prefect_consumer.__name__,
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="test message",
        args=(),
        exc_info=None,
    )

    assert log_filter.filter(record) is True
    assert record.endstation == "test-endstation"
