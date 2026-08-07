"""
WSGI config for the Workflow Engine project.

Exposes the WSGI callable as a module-level variable named ``application``.
This is what production WSGI servers (gunicorn, uWSGI, mod_wsgi, ...) talk to.
`manage.py runserver` is Django's single-threaded development server and is
not intended for production use — see docker-compose.yml, which runs this
module via gunicorn for the `api` service.

https://docs.djangoproject.com/en/4.2/howto/deployment/wsgi/
"""
import os

from django.core.wsgi import get_wsgi_application

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

application = get_wsgi_application()

