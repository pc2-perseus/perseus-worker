import logging
from typing import Any

import pytest

import handlers
import main
from handlers.BaseHandler import BaseHandler


class AHandler(BaseHandler):
    path = "a"

    @classmethod
    async def handle_request(cls, payload: dict[str, Any], dev_mode: bool = False):
        return {}


class AAgainHandler(AHandler):  # inherits path "a" -> duplicate
    pass


class SlashHandler(AHandler):
    path = "/with/slashes/"


class BaseForOthers(BaseHandler):  # like ZIMAPIHandler: no path
    @classmethod
    async def handle_request(cls, payload: dict[str, Any], dev_mode: bool = False):
        return {}


class EmptyPathHandler(AHandler):
    path = "/"


class NonStringPathHandler(AHandler):
    path = 42


class SyncHandler(BaseHandler):
    path = "sync"

    @classmethod
    def handle_request(cls, payload: dict[str, Any], dev_mode: bool = False):
        return {}


class AbstractHandler(BaseHandler):
    path = "abstract"


class NotAHandler:
    path = "not-a-handler"


def test_valid_handlers_are_registered():
    registry, problems = main.build_handler_registry([AHandler, SlashHandler])
    assert registry == {"a": AHandler, "with/slashes": SlashHandler}
    assert problems == []


def test_classes_without_path_and_foreign_classes_are_ignored():
    registry, problems = main.build_handler_registry(
        [BaseHandler, BaseForOthers, NotAHandler]
    )
    assert registry == {}
    assert problems == []


def test_duplicate_paths_register_none_of_the_handlers():
    registry, problems = main.build_handler_registry([AHandler, AAgainHandler])
    assert registry == {}
    assert len(problems) == 1
    assert "path 'a' is declared by several handlers" in problems[0]
    assert "AHandler" in problems[0] and "AAgainHandler" in problems[0]


def test_duplicate_does_not_affect_other_handlers():
    registry, _ = main.build_handler_registry([AHandler, AAgainHandler, SlashHandler])
    assert registry == {"with/slashes": SlashHandler}


@pytest.mark.parametrize(
    "cls, message",
    [
        (EmptyPathHandler, "invalid path '/'"),
        (NonStringPathHandler, "invalid path 42"),
        (SyncHandler, "handle_request has to be 'async'"),
        (AbstractHandler, "handle_request is not implemented"),
    ],
)
def test_invalid_handlers_are_reported(cls, message):
    registry, problems = main.build_handler_registry([cls])
    assert registry == {}
    assert len(problems) == 1
    assert problems[0].endswith(message)
    assert cls.__qualname__ in problems[0]


def test_worker_registry_contains_echo_handler():
    assert main.HANDLER_REGISTRY["echo"].__name__ == "EchoHandler"


def test_no_loop_variables_leak_into_handlers_package():
    assert not hasattr(handlers, "obj")
    assert sorted(handlers.__all__) == sorted(
        c.__name__ for c in handlers.HANDLER_CLASSES
    )


def test_startup_log_reports_problems(monkeypatch, caplog):
    monkeypatch.setattr(handlers, "FAILED_MODULES", {"handlers.Broken": "Traceback\nX"})
    monkeypatch.setattr(main, "HANDLER_PROBLEMS", ["handlers.Dup: duplicate"])
    with caplog.at_level(logging.INFO, logger=main.logger.name):
        main.log_handler_status()
    text = caplog.text
    assert "Handler module handlers.Broken could not be imported" in text
    assert "Handler not registered: handlers.Dup: duplicate" in text
    assert "Registered handlers: /echo (EchoHandler)" in text
    assert "HANDLER SETUP INCOMPLETE: 2 problem(s)" in caplog.records[-1].getMessage()
    assert caplog.records[-1].levelno == logging.ERROR


def test_startup_log_without_problems(caplog):
    with caplog.at_level(logging.INFO, logger=main.logger.name):
        main.log_handler_status()
    assert "HANDLER SETUP INCOMPLETE" not in caplog.text
    assert all(r.levelno < logging.ERROR for r in caplog.records)
