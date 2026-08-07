from config.settings import *  # noqa: F401, F403

DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.sqlite3",
        "NAME": ":memory:",
    }
}

# Manifest-based static storage requires `manage.py collectstatic` to have run
# (done in docker-compose before gunicorn starts). Unit test runs don't do that,
# so fall back to the plain filesystem storage to avoid manifest-lookup errors.
STORAGES = {
    "default": {"BACKEND": "django.core.files.storage.FileSystemStorage"},
    "staticfiles": {"BACKEND": "django.contrib.staticfiles.storage.StaticFilesStorage"},
}

