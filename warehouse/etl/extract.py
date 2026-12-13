"""Bước 1 của ETL (Extract): đọc các tệp Parquet đơn hàng thô từ MinIO.

Đầu vào: bucket `ecom-raw-lake` trên MinIO, thư mục
         raw/orders/platform=<sàn>/year=<năm>/month=<tháng>/day=<ngày>/*.parquet
         (do ingestion/consumer_to_minio.py ghi).
Đầu ra:  một bảng pandas gộp các dòng của mọi tệp được đọc, mỗi dòng có thêm
         _source_object (tệp gốc) và _source_row (số thứ tự dòng trong tệp) để truy vết.
"""

import io
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Optional

import pandas as pd
import pyarrow.parquet as pq
from dotenv import load_dotenv
from minio import Minio
from minio.error import S3Error

load_dotenv()

# ─── Cấu hình ───
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT_HOST", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET_RAW", "ecom-raw-lake")
MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"

logger = logging.getLogger("etl.extract")


def build_minio_client() -> Minio:
    """Tạo kết nối tới MinIO theo cấu hình trong biến môi trường."""
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=MINIO_SECURE,
    )


def list_parquet_files(
    client: Minio,
    bucket: str = MINIO_BUCKET,
    prefix: str = "raw/orders/",
    target_date: Optional[datetime] = None,
    metadata: Optional[dict] = None,
) -> list[str]:
    """Liệt kê tên các tệp .parquet trong MinIO dưới thư mục prefix.

    target_date: nếu có thì chỉ lấy thư mục của ngày đó (ở cả ba nhóm sàn shopee, tiktok, unknown).
    metadata: nếu truyền một dict vào, hàm ghi thêm thời điểm sửa đổi và kích thước của từng tệp
              (worker dùng để tính tệp chờ lâu nhất).
    """
    def collect(objects):
        """Lọc lấy tệp .parquet và ghi lại thông tin phụ nếu được yêu cầu."""
        names = []
        for obj in objects:
            if not obj.object_name.endswith(".parquet"):
                continue
            names.append(obj.object_name)
            if metadata is not None:
                modified = getattr(obj, "last_modified", None)
                metadata[obj.object_name] = {"last_modified": modified.timestamp() if isinstance(modified, datetime) else None,
                                             "size": getattr(obj, "size", None)}
        return names
    if target_date:
        # Duyệt thư mục ngày đó của cả ba nhóm sàn.
        all_files = []
        for platform in ["shopee", "tiktok", "unknown"]:
            day_prefix = (
                f"{prefix}platform={platform}/"
                f"year={target_date.year:04d}/"
                f"month={target_date.month:02d}/"
                f"day={target_date.day:02d}/"
            )
            objects = client.list_objects(bucket, prefix=day_prefix, recursive=True)
            all_files.extend(collect(objects))
        return all_files
    else:
        objects = client.list_objects(bucket, prefix=prefix, recursive=True)
        return collect(objects)


def read_parquet_from_minio(client: Minio, bucket: str, object_name: str) -> pd.DataFrame:
    """Đọc một tệp Parquet từ MinIO thành bảng pandas.

    Nếu tệp là dạng dự phòng (mỗi dòng là một chuỗi JSON trong cột _raw_payload_json, do consumer ghi
    khi dữ liệu có kiểu lẫn lộn) thì giải chuỗi JSON thành từng cột. Gắn thêm tên tệp nguồn, số thứ tự
    dòng, và tên sàn lấy từ đường dẫn tệp.
    """
    try:
        response = client.get_object(bucket, object_name)
        try:
            data = response.read()
        finally:
            response.close()
            response.release_conn()

        buf = io.BytesIO(data)
        table = pq.read_table(buf)
        df = table.to_pandas()
        if "_raw_payload_json" in df:
            df = pd.DataFrame([json.loads(value) for value in df["_raw_payload_json"]])
        df["_source_object"] = object_name
        df["_source_row"] = range(len(df))

        # Lấy tên sàn từ đường dẫn, ví dụ ".../platform=shopee/..." -> "shopee".
        if "platform=" in object_name:
            platform = object_name.split("platform=")[1].split("/")[0]
            df["_platform"] = platform

        logger.debug("Đọc %s: %d rows", object_name, len(df))
        return df

    except S3Error as e:
        logger.error("Lỗi đọc %s: %s", object_name, e)
        raise


from concurrent.futures import ThreadPoolExecutor


def extract(
    target_date: Optional[datetime] = None,
    bucket: str = MINIO_BUCKET,
    client: Optional[Minio] = None,
    object_names: Optional[list[str]] = None,
) -> pd.DataFrame:
    """Đọc nhiều tệp Parquet cùng lúc từ MinIO rồi gộp thành một bảng.

    Tham số:
        target_date: chỉ đọc các tệp của ngày này (None = mọi tệp).
        bucket: tên bucket trên MinIO.
        client: kết nối MinIO dùng lại nếu đã có.
        object_names: danh sách tệp cụ thể cần đọc (worker truyền các tệp mới); nếu có thì bỏ qua target_date.
    Trả về bảng rỗng nếu không có tệp nào.
    """
    client = client or build_minio_client()

    files = list_parquet_files(client, bucket, target_date=target_date) if object_names is None else object_names
    if not files:
        logger.warning("Không tìm thấy file Parquet nào cho ngày %s", target_date)
        return pd.DataFrame()

    logger.info("Tìm thấy %d file Parquet để extract", len(files))

    dfs = []
    # Đọc song song nhiều tệp (tối đa 16 luồng) vì phần lớn thời gian là chờ mạng.
    max_workers = min(16, max(2, len(files)))
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [executor.submit(read_parquet_from_minio, client, bucket, f) for f in files]
        for fut in futures:
            df = fut.result()
            if not df.empty:
                dfs.append(df)

    if not dfs:
        return pd.DataFrame()

    result = pd.concat(dfs, ignore_index=True)
    logger.info(
        "Extract hoàn tất: %d rows từ %d files (ngày: %s)",
        len(result), len(dfs),
        target_date.strftime("%Y-%m-%d") if target_date else "tất cả",
    )
    return result


def extract_orders(
    client: Optional[Minio] = None,
    target_date: Optional[datetime] = None,
    bucket: str = MINIO_BUCKET,
    object_names: Optional[list[str]] = None,
) -> pd.DataFrame:
    """Tên gọi khác của extract(), giữ lại để các nơi gọi cũ vẫn chạy."""
    return extract(client=client, target_date=target_date, bucket=bucket, object_names=object_names)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    # Chạy thử: đọc các tệp của ngày hôm nay (ngày theo UTC) và in vài dòng đầu.
    today = datetime.now(timezone.utc)
    df = extract(target_date=today)
    print(f"Extracted {len(df)} rows")
    if not df.empty:
        print(df.head())
        print(df.dtypes)
