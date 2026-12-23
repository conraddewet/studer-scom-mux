FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

COPY scomproxy /app/scomproxy
COPY tests /app/tests

CMD ["python", "-m", "scomproxy"]
