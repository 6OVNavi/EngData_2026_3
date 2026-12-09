FROM python:3.11-slim-bookworm
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
ENV LAKE=/work/lakehouse KAFKA=kafka:9092 PYTHONUNBUFFERED=1
WORKDIR /work
