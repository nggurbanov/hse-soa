FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    CASS_DRIVER_NO_CYTHON=1

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

COPY services/warehouse-consumer/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY services/warehouse-consumer/app ./app
COPY scripts/check_cl.py ./scripts/check_cl.py

EXPOSE 8088

CMD ["python", "-m", "app.main"]
