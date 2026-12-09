from __future__ import annotations

import pytest

from pcrawl.log import uninstall_root_logger_handler, uninstall_stdout_logger


@pytest.fixture(autouse=True)
def _restore_logging_state():
    yield
    uninstall_root_logger_handler()
    uninstall_stdout_logger()
