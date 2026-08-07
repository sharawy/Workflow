import uuid

import django.db
from django.core.management.base import BaseCommand

from workflow_engine.worker import run_worker_loop


class Command(BaseCommand):
    help = "Start a workflow task worker"

    def handle(self, *args: object, **options: object) -> None:
        django.db.close_old_connections()
        worker_id = f"worker-{uuid.uuid4().hex[:8]}"
        self.stdout.write(f"Starting worker {worker_id}")
        run_worker_loop(worker_id)
