# Image của cổng điều hành (service portal, http://localhost:8060); mã nguồn mount chỉ đọc khi chạy.
FROM python:3.12-slim
WORKDIR /workspace
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt "setuptools<81"
ENV PYTHONPATH=/workspace PYTHONUNBUFFERED=1
CMD ["uvicorn", "portal.app:app", "--host", "0.0.0.0", "--port", "8060", "--no-server-header"]
