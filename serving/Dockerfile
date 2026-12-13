# Image của service fastapi (dịch vụ dự báo, cổng 8000). Mã serving/ được chép vào image,
# nên sửa mã serving xong phải build lại: docker compose up -d --build fastapi
FROM python:3.12-slim

WORKDIR /app

# Cài đặt curl cho container healthcheck và libgomp cho LightGBM
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    libgomp1 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# MLflow 2.14 cần module pkg_resources, mà setuptools từ bản 81 đã bỏ, nên ghim setuptools bản cũ.
RUN pip install --no-cache-dir "setuptools<81"

# Copy mã nguồn serving theo cấu trúc package serving/app
COPY ./app ./serving/app
ENV PYTHONPATH="/app"

EXPOSE 8000

HEALTHCHECK --interval=10s --timeout=5s --retries=5 \
    CMD curl -f http://localhost:8000/ready || exit 1

CMD ["uvicorn", "serving.app.main:app", "--host", "0.0.0.0", "--port", "8000"]
