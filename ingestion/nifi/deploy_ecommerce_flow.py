"""Dựng sẵn một luồng xử lý đơn hàng trên Apache NiFi bằng REST API của NiFi.

NiFi nằm NGOÀI phạm vi nghiệm thu của đồ án (chạy riêng bằng docker-compose.nifi.yml); tệp này
chỉ dùng cho phần trình diễn NiFi. Luồng gồm 6 bước nối tiếp:
  1. Đọc đơn từ Kafka topic ecom.orders.raw (nhóm đọc riêng nifi-ecom-orders-consumer).
  2. Lấy vài trường từ JSON (mã đơn, sàn, tổng tiền, thời gian tạo).
  3. Rẽ nhánh theo sàn Shopee / TikTok.
  4. Đặt tên tệp đích trên MinIO: raw/nifi/orders/platform=<sàn>/ingest_date=<ngày>/<mã đơn>-<uuid>.json
  5. Ghi tệp vào MinIO.
  6. Ghi log để theo dõi.
Chạy: python ingestion/nifi/deploy_ecommerce_flow.py (NiFi phải đang chạy ở localhost:8080).
Lưu ý: tệp này XÓA mọi processor và kết nối đang có trên màn hình chính của NiFi trước khi dựng lại.
"""
import sys
import os
import httpx
from dotenv import load_dotenv

load_dotenv()

NIFI_BASE_URL = "http://localhost:8080/nifi-api"

def deploy():
    """Xóa luồng cũ trên NiFi, tạo 6 processor, cấu hình từng cái rồi nối chúng lại; trả về các processor đã tạo."""
    client = httpx.Client(base_url=NIFI_BASE_URL, timeout=30.0)
    
    # 1. Lấy mã của nhóm xử lý gốc (màn hình chính của NiFi).
    resp = client.get("/process-groups/root")
    resp.raise_for_status()
    root_group = resp.json()
    root_id = root_group["id"]
    print(f"Connected to NiFi. Root Process Group ID: {root_id}")

    # 2. Xóa các kết nối và processor đang có để dựng lại từ đầu.
    flow_resp = client.get(f"/flow/process-groups/{root_id}")
    flow_resp.raise_for_status()
    flow_data = flow_resp.json().get("processGroupFlow", {}).get("flow", {})
    
    existing_conns = flow_data.get("connections", [])
    for conn in existing_conns:
        cid = conn["id"]
        cver = conn["revision"]["version"]
        client.delete(f"/connections/{cid}?version={cver}")
    
    existing_procs = flow_data.get("processors", [])
    for proc in existing_procs:
        pid = proc["id"]
        pver = proc["revision"]["version"]
        # Processor đang chạy thì phải dừng trước mới xóa được.
        try:
            client.put(f"/processors/{pid}/run-status", json={
                "revision": {"version": pver},
                "state": "STOPPED"
            })
        except Exception:
            pass
        client.delete(f"/processors/{pid}?version={pver}")

    print("Canvas cleared for fresh pipeline deployment.")

    # 3. Khai báo 6 processor: loại, tên hiển thị, vị trí trên màn hình, thuộc tính, và các nhánh kết quả
    #    tự bỏ đi (autoTerminated) vì không nối tới đâu.
    processors_def = [
        {
            "key": "kafka",
            "type": "org.apache.nifi.processors.kafka.pubsub.ConsumeKafka_2_6",
            "name": "1. ConsumeKafka (ecom.orders.raw)",
            "x": 100.0,
            "y": 200.0,
            "properties": {
                "bootstrap.servers": "kafka:9092",
                "topic": "ecom.orders.raw",
                "group.id": "nifi-ecom-orders-consumer",
                "auto.offset.reset": "earliest",
                "key-attribute-encoding": "utf-8",
                "message-header-encoding": "UTF-8"
            },
            "autoTerminated": []
        },
        {
            "key": "json",
            "type": "org.apache.nifi.processors.standard.EvaluateJsonPath",
            "name": "2. EvaluateJsonPath (Extract Fields)",
            "x": 480.0,
            "y": 200.0,
            "properties": {
                "Destination": "flowfile-attribute",
                "Return Type": "auto-detect",
                "shopee_order_id": "$.order_sn",
                "tiktok_order_id": "$.order_id",
                "platform": "$._platform",
                "total_amount": "$.total_amount",
                "shopee_created_at": "$.create_time",
                "tiktok_created_at": "$.created_time"
            },
            "autoTerminated": ["failure", "unmatched"]
        },
        {
            "key": "route",
            "type": "org.apache.nifi.processors.standard.RouteOnAttribute",
            "name": "3. RouteOnAttribute (Branch Shopee/TikTok)",
            "x": 860.0,
            "y": 200.0,
            "properties": {
                "Routing Strategy": "Route to Property name",
                "shopee": "${platform:equals('shopee')}",
                "tiktok": "${platform:equals('tiktok')}"
            },
            "autoTerminated": ["unmatched"]
        },
        {
            "key": "update",
            "type": "org.apache.nifi.processors.attributes.UpdateAttribute",
            "name": "4. UpdateAttribute (MinIO S3 Key)",
            "x": 1240.0,
            "y": 200.0,
            "properties": {
                "s3.bucket": os.getenv("MINIO_BUCKET_RAW", "ecom-raw-lake"),
                "filename": "raw/nifi/orders/platform=${platform}/ingest_date=${now():format('yyyy-MM-dd', 'Asia/Ho_Chi_Minh')}/${shopee_order_id:isEmpty():ifElse(${tiktok_order_id},${shopee_order_id})}-${uuid}.json",
                "mime.type": "application/json"
            },
            "autoTerminated": []
        },
        {
            "key": "s3",
            "type": "org.apache.nifi.processors.aws.s3.PutS3Object",
            "name": "5. PutS3Object (MinIO Data Lake)",
            "x": 1620.0,
            "y": 200.0,
            "properties": {
                "Bucket": "${s3.bucket}",
                "Object Key": "${filename}",
                "Endpoint Override URL": "http://minio:9000",
                "Access Key": "minioadmin",
                "Secret Key": "minioadmin",
                "Signer Override": "AWSS3V4SignerType",
                "use-path-style-access": "true",
                "Region": "us-east-1",
                "Content Type": "application/json"
            },
            "autoTerminated": ["failure"]
        },
        {
            "key": "log",
            "type": "org.apache.nifi.processors.standard.LogAttribute",
            "name": "6. LogAttribute (Provenance & Metrics)",
            "x": 2000.0,
            "y": 200.0,
            "properties": {
                "Log Level": "info",
                "Log Payload": "false",
                "Attributes to Log": "order_id,platform,total_amount,s3.bucket,filename"
            },
            "autoTerminated": ["success"]
        }
    ]

    created_procs = {}

    for p in processors_def:
        # Tạo processor (lúc đầu chưa có cấu hình).
        create_resp = client.post(f"/process-groups/{root_id}/processors", json={
            "revision": {"version": 0},
            "component": {
                "type": p["type"],
                "name": p["name"],
                "position": {"x": p["x"], "y": p["y"]}
            }
        })
        create_resp.raise_for_status()
        p_data = create_resp.json()
        pid = p_data["id"]
        pver = p_data["revision"]["version"]
        
        # Gắn thuộc tính và các nhánh tự bỏ đi cho processor vừa tạo.
        config_update = {
            "revision": {"version": pver},
            "component": {
                "id": pid,
                "config": {
                    "properties": p["properties"],
                    "autoTerminatedRelationships": p["autoTerminated"]
                }
            }
        }
        update_resp = client.put(f"/processors/{pid}", json=config_update)
        if update_resp.status_code != 200:
            print(f"Error configuring processor {p['name']}: {update_resp.text}")
            update_resp.raise_for_status()

        created_procs[p["key"]] = update_resp.json()
        print(f"Created & configured: {p['name']}")

    # 4. Nối các processor theo thứ tự 1 -> 2 -> ... -> 6; mỗi kết nối chỉ chuyển các nhánh kết quả được liệt kê.
    connections_def = [
        ("kafka", "json", ["success"], "1 -> 2: Raw Kafka Order"),
        ("json", "route", ["matched"], "2 -> 3: Extracted Attributes"),
        ("route", "update", ["shopee", "tiktok"], "3 -> 4: Shopee & TikTok Orders"),
        ("update", "s3", ["success"], "4 -> 5: Tagged MinIO FlowFile"),
        ("s3", "log", ["success"], "5 -> 6: Stored Data Lake Provenance")
    ]

    for src_key, dest_key, rels, conn_name in connections_def:
        src_id = created_procs[src_key]["id"]
        dest_id = created_procs[dest_key]["id"]
        conn_resp = client.post(f"/process-groups/{root_id}/connections", json={
            "revision": {"version": 0},
            "component": {
                "name": conn_name,
                "source": {
                    "id": src_id,
                    "groupId": root_id,
                    "type": "PROCESSOR"
                },
                "destination": {
                    "id": dest_id,
                    "groupId": root_id,
                    "type": "PROCESSOR"
                },
                "selectedRelationships": rels
            }
        })
        if conn_resp.status_code != 201:
            print(f"Error creating connection {conn_name}: {conn_resp.text}")
            conn_resp.raise_for_status()
        print(f"Connected: {conn_name} (relationships: {rels})")

    print("\nSUCCESS: Entire streaming pipeline has been drawn and connected on the NiFi Canvas!")
    return created_procs

if __name__ == "__main__":
    deploy()
