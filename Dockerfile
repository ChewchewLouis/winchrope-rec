FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/opt/winch/src

WORKDIR /opt/winch

COPY pyproject.toml requirements.txt ./
COPY src ./src
COPY data ./data
COPY tests ./tests
COPY docs ./docs

EXPOSE 8000

CMD ["python3", "-m", "winchrope_rec.cli", "serve", "--listen", "0.0.0.0", "--port", "8000"]
