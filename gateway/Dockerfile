FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

EXPOSE 8000

# 关键：网关的“同语言并发复验单飞”基于单进程 asyncio.Future 实现，
# 因此这里固定 1 个 worker；水平扩展需要把单飞锁放到 Redis 等共享存储（见 README 未完成项）。
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
