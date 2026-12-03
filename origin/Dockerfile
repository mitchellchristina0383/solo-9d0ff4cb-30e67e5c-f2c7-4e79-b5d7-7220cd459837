FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

EXPOSE 8001

# 单进程即可：样例源站无共享状态；闸门/计数都在进程内 asyncio 中。
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8001"]
