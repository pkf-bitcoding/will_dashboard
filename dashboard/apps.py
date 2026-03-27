import os

from django.apps import AppConfig


class DashboardConfig(AppConfig):
    name = 'dashboard'

    def ready(self):
        # Only start in the reloader child process (RUN_MAIN=true) to avoid double startup
        if os.environ.get("RUN_MAIN") == "true":
            from main import start_scheduler
            start_scheduler()
