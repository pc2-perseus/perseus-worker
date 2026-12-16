import sys
import textwrap

import pytest

import handlers

PACKAGE = "fake_handlers_for_discovery"


@pytest.fixture
def fake_package(tmp_path, monkeypatch):
    pkg = tmp_path / PACKAGE
    (pkg / "sub_ok").mkdir(parents=True)
    (pkg / "sub_broken").mkdir()
    (pkg / "__init__.py").write_text("")
    (pkg / "good.py").write_text(
        textwrap.dedent(
            """
            from handlers.BaseHandler import BaseHandler

            class GoodHandler(BaseHandler):
                path = "good"

                @classmethod
                async def handle_request(cls, payload, dev_mode=False):
                    return {}
            """
        )
    )
    (pkg / "broken.py").write_text(
        "raise NameError(\"name 'require' is not defined\")\n"
    )
    (pkg / "syntax.py").write_text("def broken(:\n")
    (pkg / "sub_ok" / "__init__.py").write_text("from .inner import InnerClass\n")
    (pkg / "sub_ok" / "inner.py").write_text("class InnerClass:\n    pass\n")
    (pkg / "sub_broken" / "__init__.py").write_text("import does_not_exist_xyz\n")
    (pkg / "sub_broken" / "never_reached.py").write_text("class Never:\n    pass\n")

    monkeypatch.syspath_prepend(str(tmp_path))
    yield pkg
    for name in [m for m in sys.modules if m.startswith(PACKAGE)]:
        del sys.modules[name]


def test_broken_modules_do_not_prevent_other_handlers(fake_package):
    classes, failed = handlers.discover_handler_classes(
        [str(fake_package)], PACKAGE + "."
    )
    names = {c.__name__ for c in classes}
    assert {"GoodHandler", "InnerClass"} <= names
    assert "Never" not in names
    assert set(failed) == {
        f"{PACKAGE}.broken",
        f"{PACKAGE}.syntax",
        f"{PACKAGE}.sub_broken",
    }
    assert "NameError: name 'require' is not defined" in failed[f"{PACKAGE}.broken"]
    assert "SyntaxError" in failed[f"{PACKAGE}.syntax"]
    assert "does_not_exist_xyz" in failed[f"{PACKAGE}.sub_broken"]


def test_classes_imported_from_other_modules_are_not_counted_twice(fake_package):
    classes, _ = handlers.discover_handler_classes([str(fake_package)], PACKAGE + ".")
    names = [c.__name__ for c in classes]
    assert names.count("InnerClass") == 1
    assert "BaseHandler" not in names  # only imported in good.py
