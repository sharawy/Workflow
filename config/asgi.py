"""
ASGI config for the Workflow Engine project.

Exposes the ASGI callable as a module-level variable named ``application``.
Not currently used to serve the app (the API is fully synchronous DRF views,
so gunicorn + the WSGI app in config/wsgi.py is the simpler, sufficient
choice) — provided for completeness / future use (e.g. websockets, async
views) via an ASGI server such as uvicorn or daphne.

https://docs.djangoproject.com/en/4.2/howto/deployment/asgi/
"""
import os

from django.core.asgi import get_asgi_application

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

application = get_asgi_application()

