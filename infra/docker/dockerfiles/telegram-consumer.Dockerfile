FROM python:3.11-slim

WORKDIR /app

COPY infra/docker/requirements/telegram-consumer.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY services/telegram_consumer/ telegram_consumer/

CMD ["python", "-u", "telegram_consumer/main.py"]
