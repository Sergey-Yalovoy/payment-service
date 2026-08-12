FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    POETRY_VIRTUALENVS_CREATE=false

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --upgrade pip wheel
COPY pyproject.toml poetry.lock ./
RUN pip install poetry
RUN poetry install --no-root

COPY . .

# Default command runs the API; overridden by docker-compose for the consumer
# and migrate services.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
