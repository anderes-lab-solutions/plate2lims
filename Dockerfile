FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app/server:/app \
    PORT=8080

RUN useradd --create-home --shell /usr/sbin/nologin appuser

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY server ./server
COPY config ./config

USER appuser

CMD ["sh", "-c", "uvicorn server.cloudrun_app:app --host 0.0.0.0 --port ${PORT:-8080}"]
