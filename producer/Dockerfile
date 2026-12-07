FROM python:3.13-slim

# Print logs immediately (no stdout buffering) so `docker compose logs` is live
ENV PYTHONUNBUFFERED=1

# Same client version as the course TDs
RUN pip install --no-cache-dir confluent-kafka==2.16.1

WORKDIR /app
COPY producer.py .

CMD ["python", "producer.py"]
