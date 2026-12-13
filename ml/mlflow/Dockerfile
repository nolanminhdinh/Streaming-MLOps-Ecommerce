# Dockerfile cho MLflow Tracking Server
# Kết nối PostgreSQL (Backend Store) và MinIO (Artifact Store)

FROM python:3.12-slim

WORKDIR /mlflow

# Cài đặt các thư viện cần thiết cho MLflow, PostgreSQL và MinIO S3
RUN pip install --no-cache-dir \
    mlflow==2.14.1 \
    psycopg2-binary==2.9.9 \
    boto3==1.34.131

# MLflow 2.14 cần module pkg_resources, mà setuptools từ bản 81 đã bỏ, nên ghim setuptools bản cũ.
# MLflow 2.14 cũng không chạy với SQLAlchemy 2.1, nên giữ bản 2.0.31 đã kiểm thử.
RUN pip install --no-cache-dir "setuptools<81" "SQLAlchemy==2.0.31"

EXPOSE 5000

HEALTHCHECK --interval=10s --timeout=5s --retries=10 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:5000/health', timeout=3)" || exit 1

# Khởi chạy MLflow Server với backend PostgreSQL và S3 artifact store
CMD ["sh", "-c", "mlflow server \
    --backend-store-uri ${MLFLOW_BACKEND_STORE_URI:-postgresql://ecom:ecom_password@postgres:5432/ecom_warehouse} \
    --default-artifact-root ${MLFLOW_DEFAULT_ARTIFACT_ROOT:-s3://ecom-raw-lake/mlflow/} \
    --host 0.0.0.0 \
    --port 5000"]
