FROM python:3.11-slim

WORKDIR /app

# 系统依赖（部分库需要编译工具的情况保底）
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Hugging Face Spaces 默认监听 7860；其他平台会注入 PORT 覆盖
ENV PORT=7860
EXPOSE 7860

CMD ["python", "app.py"]
