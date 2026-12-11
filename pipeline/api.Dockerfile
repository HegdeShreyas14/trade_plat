# syntax=docker/dockerfile:1
# The submissions API. Build from the repository root:
#   docker build -f pipeline/api.Dockerfile -t trade-plat/api .
FROM python:3.11-slim

WORKDIR /app

# Install dependencies first so this layer is cached separately from source
COPY pipeline/requirements.txt ./pipeline/requirements.txt
RUN pip install --no-cache-dir -r pipeline/requirements.txt

COPY pipeline/ ./pipeline/

CMD ["python3", "-u", "-m", "uvicorn", "pipeline.api:app", "--host", "0.0.0.0", "--port", "8000"]
