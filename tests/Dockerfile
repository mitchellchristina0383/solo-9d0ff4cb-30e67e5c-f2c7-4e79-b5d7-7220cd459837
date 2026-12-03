FROM python:3.11-slim

WORKDIR /tests

# 自测脚本仅使用 Python 标准库，无需安装依赖。
COPY concurrency_check.py .

CMD ["python", "concurrency_check.py"]
