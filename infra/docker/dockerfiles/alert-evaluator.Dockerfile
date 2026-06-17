FROM python:3.13-slim

WORKDIR /app

# System dependencies for python packages if needed
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    python3-dev \
    && rm -rf /var/lib/apt/lists/*

# Install dependencies
COPY infra/docker/requirements/alert-evaluator.txt .
RUN pip install --no-cache-dir -r alert-evaluator.txt

# Copy service code
COPY services/alert_evaluator/ ./services/alert_evaluator/

ENV PYTHONPATH=/app

CMD ["python", "services/alert_evaluator/main.py"]
