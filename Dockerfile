FROM python:3.12.14-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY experiments/requirements.txt requirements-persistence.txt requirements-redis.txt requirements-web.txt ./
RUN pip install --no-cache-dir -r requirements.txt -r requirements-persistence.txt -r requirements-redis.txt -r requirements-web.txt
COPY finnet/ ./finnet/
COPY experiments/ ./experiments/

CMD ["python", "-m", "experiments.durable_monitoring_check", "--seconds", "20", "--interval", "5"]
