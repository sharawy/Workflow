import pytest


@pytest.fixture(autouse=True)
def reset_structlog_context() -> None:
    import structlog
    structlog.contextvars.clear_contextvars()
    yield  # type: ignore[misc]
    structlog.contextvars.clear_contextvars()
