"""
Discovers all handler classes in this package (modules and subpackages).

A module that cannot be imported does not prevent the other handlers from
being loaded. It is recorded in FAILED_MODULES (module name -> traceback) and
reported by the worker at startup.
"""

import importlib
import inspect
import pkgutil
import sys
import traceback
from collections.abc import Iterable

__all__ = []


def _format_import_error() -> str:
    """
    Formats the exception currently being handled without the frames of the
    import machinery, so that the log shows only the frames of the handler.
    """
    exc = sys.exc_info()[1]
    te = traceback.TracebackException.from_exception(exc)
    te.stack = traceback.StackSummary.from_list(
        [
            frame
            for frame in te.stack
            if not frame.filename.startswith("<frozen")
            and "importlib" not in frame.filename
            and "pkgutil" not in frame.filename
            and frame.filename != __file__
        ]
    )
    return "".join(te.format())


def discover_handler_classes(
    path: Iterable[str], prefix: str
) -> tuple[list[type], dict[str, str]]:
    """
    Imports all modules below `path` and returns the classes defined in them
    together with the modules that could not be imported (name -> traceback).
    """
    classes: list[type] = []
    failed: dict[str, str] = {}

    def on_error(name: str):
        # called by walk_packages if a subpackage cannot be imported
        failed[name] = _format_import_error()

    for module_info in pkgutil.walk_packages(path, prefix, onerror=on_error):
        name = module_info.name
        try:
            module = importlib.import_module(name)
        except Exception:
            failed[name] = _format_import_error()
            continue
        for _, cls in inspect.getmembers(module, inspect.isclass):
            if cls.__module__ == name:
                classes.append(cls)

    return classes, failed


HANDLER_CLASSES, FAILED_MODULES = discover_handler_classes(__path__, __name__ + ".")


def _export(classes: list[type]):
    # keep classes accessible as handlers.<ClassName> (backward compatibility)
    for cls in classes:
        globals()[cls.__name__] = cls
        __all__.append(cls.__name__)


_export(HANDLER_CLASSES)
