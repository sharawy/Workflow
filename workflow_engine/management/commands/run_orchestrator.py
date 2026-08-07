import django.db
from django.core.management.base import BaseCommand

from workflow_engine.orchestrator import run_orchestrator_loop


class Command(BaseCommand):
    help = "Start the workflow orchestrator event loop"

    def handle(self, *args: object, **options: object) -> None:
        django.db.close_old_connections()
        run_orchestrator_loop()
