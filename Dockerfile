FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY config/ config/
COPY core/ core/
COPY cache/ cache/
COPY routing/ routing/
COPY health/ health/
COPY services/ services/
COPY tests/ tests/
COPY run_demo.py pytest.ini .
COPY docker/healthcheck.py docker/

ENV PYTHONUNBUFFERED=1
CMD ["python3", "core/prod_balancer.py"]
