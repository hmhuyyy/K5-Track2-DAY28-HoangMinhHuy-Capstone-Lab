FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

COPY services/pipeline/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY services/__init__.py /app/services/__init__.py
COPY services/data_gen /app/services/data_gen
COPY services/pipeline /app/services/pipeline

EXPOSE 8000
CMD ["uvicorn", "services.pipeline.app:app", "--host", "0.0.0.0", "--port", "8000"]
