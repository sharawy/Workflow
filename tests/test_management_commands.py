from unittest.mock import MagicMock

import pytest
from django.core.management import call_command


@pytest.mark.django_db
def test_run_worker_command_starts_loop(mocker: MagicMock) -> None:
    mock_loop = mocker.patch(
        "workflow_engine.management.commands.run_worker.run_worker_loop"
    )
    mocker.patch("workflow_engine.management.commands.run_worker.django.db.close_old_connections")

    call_command("run_worker")

    mock_loop.assert_called_once()
    # worker_id passed positionally, e.g. "worker-abcdef12"
    assert mock_loop.call_args[0][0].startswith("worker-")


@pytest.mark.django_db
def test_run_orchestrator_command_starts_loop(mocker: MagicMock) -> None:
    mock_loop = mocker.patch(
        "workflow_engine.management.commands.run_orchestrator.run_orchestrator_loop"
    )
    mocker.patch(
        "workflow_engine.management.commands.run_orchestrator.django.db.close_old_connections"
    )

    call_command("run_orchestrator")

    mock_loop.assert_called_once_with()

