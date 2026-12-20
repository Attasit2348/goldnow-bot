import os

bind = f"0.0.0.0:{os.environ.get('PORT', '5000')}"
workers = 1
threads = int(os.environ.get("GUNICORN_THREADS", "4"))
worker_class = "gthread"
timeout = 120
graceful_timeout = 30
keepalive = 5
preload_app = False
accesslog = "-"
errorlog = "-"


def worker_exit(server, worker):
    try:
        import app as app_module
        app_module.flush_backup_on_shutdown()
    except Exception:
        pass
