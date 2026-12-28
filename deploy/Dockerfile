FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /srv
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY app ./app
RUN useradd -r -u 10001 app && chown -R app /srv
USER app
EXPOSE 8000
# one process per worker; replicas (compose --scale) give the horizontal part, see docs/load-balancing.md
ENV WEB_CONCURRENCY=2
CMD ["sh", "-c", "exec uvicorn app.main:app_factory --factory --host 0.0.0.0 --port 8000 --workers ${WEB_CONCURRENCY} --no-access-log --timeout-keep-alive 75"]
