FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

COPY services/research_agent/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY services/__init__.py /app/services/__init__.py
COPY services/shared /app/services/shared
COPY services/research_agent /app/services/research_agent

EXPOSE 8000
CMD ["uvicorn", "services.research_agent.app:app", "--host", "0.0.0.0", "--port", "8000"]
