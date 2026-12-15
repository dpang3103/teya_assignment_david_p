# Python 3.11: the version the service and its tests were verified with.
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
# constraints.txt pins every transitive dependency: the model is a pickle and must be loaded
# with the scikit-learn/numpy/scipy it was verified with.
COPY requirements.txt constraints.txt ./
RUN pip install -r requirements.txt -c constraints.txt

COPY model.joblib ./
COPY service/ ./service/

RUN useradd --system --uid 10001 app
USER app

EXPOSE 8000
ENV MODEL_PATH=/app/model.joblib

HEALTHCHECK --interval=5s --timeout=3s --start-period=15s --retries=3 \
  CMD ["python", "-c", "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/health/ready', timeout=2).status == 200 else 1)"]

# Exec form, so uvicorn receives SIGTERM directly (tini forwards it: compose `init: true`).
# One worker on purpose: the feature state lives in this process.
CMD ["uvicorn", "service.app:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--timeout-graceful-shutdown", "10"]
