"""Khóa dùng chung để hai tác vụ ghi kho không chạy chồng lên nhau.

ETL định kỳ của pipeline-worker, nạp lại dữ liệu (backfill) và các migration sửa dữ liệu đều lấy
cùng một khóa "advisory lock" của PostgreSQL (khóa theo một con số do ứng dụng tự đặt). Ai lấy
được khóa thì chạy; ai không lấy được thì dừng ngay và không thay đổi gì.
"""
from contextlib import contextmanager
from sqlalchemy import text

# Con số định danh khóa; mọi tác vụ ghi kho phải dùng đúng số này.
PIPELINE_LOCK_KEY = 2026110801


class PipelineBusy(RuntimeError):
    """Báo lỗi khi một tác vụ khác đang giữ khóa."""
    pass


@contextmanager
def pipeline_lock(engine):
    """Dùng với `with pipeline_lock(engine):` để chạy đoạn mã bên trong khi đang giữ khóa.

    Không lấy được khóa thì báo PipelineBusy (không chờ). Ra khỏi khối with thì nhả khóa,
    kể cả khi bên trong có lỗi.
    """
    with engine.connect() as connection:
        acquired = connection.execute(text("SELECT pg_try_advisory_lock(:key)"), {"key": PIPELINE_LOCK_KEY}).scalar_one()
        if not acquired:
            raise PipelineBusy("Another ETL/backfill is running; no checkpoint or data has been changed")
        try:
            yield
        finally:
            connection.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": PIPELINE_LOCK_KEY})

