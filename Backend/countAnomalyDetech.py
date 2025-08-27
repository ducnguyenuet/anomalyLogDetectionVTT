from concurrent.futures import ThreadPoolExecutor, as_completed
from getFromELS import get_unique_values, get_log_hourly_filter, fetch_index_with_field, get_logs_chunked, get_unique_values_from_classify, get_logs, get_doc_by_window_name
from elasticsearch import Elasticsearch, helpers
from statistics import mean, stdev
from collections import defaultdict
from elasticsearch.helpers import bulk
from elasticsearch.helpers import scan
from dateutil import parser
import math
import numpy as np
import json
import random
import string
from collections import Counter
from datetime import datetime, timedelta
import csv
import time 
import json 
import os 
import random 
from drain3 import TemplateMiner
from drain3.file_persistence import FilePersistence
from drain3.template_miner_config import TemplateMinerConfig

es = Elasticsearch("http://localhost:9200")
BASE_TEMP_DIR = r"E:\app\user\VDT-SE_P2\VlogDetection\Database"

def get_temp_file_path(window_name: str) -> str:
    """Tạo đường dẫn file temp dựa trên window_name"""
    file_name = f"{window_name}_temp_memory.json"
    return os.path.join(BASE_TEMP_DIR, file_name)


# def save_temp_table_data(table_data, window_name: str):
#     """Lưu dữ liệu bảng vào file {window_name}temp_memory.json"""
#     file_path = get_temp_file_path(window_name)
#     os.makedirs(os.path.dirname(file_path), exist_ok=True)
#     with open(file_path, "w", encoding="utf-8") as f:
#         json.dump(table_data, f, default=str, ensure_ascii=False, indent=4)

def save_temp_table_data(table_data, window_name: str):
    """Lưu dữ liệu bảng vào file {window_name}_temp_memory.json"""
    file_path = get_temp_file_path(window_name)
    os.makedirs(os.path.dirname(file_path), exist_ok=True)

    # Chuyển tuple key -> string key chỉ chứa cluster_id
    serializable_data = {
        str(k[0]): v for k, v in table_data.items()
    }

    with open(file_path, "w", encoding="utf-8") as f:
        json.dump(serializable_data, f, default=str, ensure_ascii=False, indent=4)
        
def clear_temp_table_data(window_name: str):
    """Xóa dữ liệu file {window_name}_temp_memory.json nếu tồn tại"""
    file_path = get_temp_file_path(window_name)
    if os.path.exists(file_path):
        os.remove(file_path)

# def clear_temp_table_data(window_name: str):
#     """Xóa dữ liệu file {window_name}temp_memory.json nếu tồn tại"""
#     file_path = get_temp_file_path(window_name)
#     if os.path.exists(file_path):
#         os.remove(file_path)

def extract_log_templates(index, window_size, target_field, window_name):
    output_file=f"{window_name}templates.json"
    now = datetime.now()
    now = datetime(2025, 7, 31, 0, 0)
    start_date = (now - timedelta(days=window_size)).isoformat()
    end_date = now.isoformat()

    query = {
        "query": {
            "range": {
                "timestamp": {
                    "gte": start_date,
                    "lte": end_date
                }
            }
        },
        "_source": [target_field]
    }

    # Cấu hình Drain
    config = TemplateMinerConfig()
    config.load("drain3.ini")
    persistence = FilePersistence(f"{window_name}_drain3_state.json")
    template_miner = TemplateMiner(persistence, config)

    # Dùng helpers.scan để đọc dữ liệu lớn (scroll API)
    results = helpers.scan(
        client=es,
        index=index,
        query=query,
        scroll="5m",
        size=10000  # mỗi lần lấy 500 doc
    )

    count = 0
    for doc in results:
        src = doc.get("_source", {})
        log_line = src.get(target_field)
        if log_line:
            template_miner.add_log_message(log_line)
            count += 1
            if count % 1000 == 0:
                print(f"Đã xử lý {count} log...")

    # Lấy tất cả template hiện có
    templates = []
    for cluster in template_miner.drain.clusters:
        templates.append({
            "cluster_id": cluster.cluster_id,
            "template": cluster.get_template(),
            "size": cluster.size
        })

    # Lưu ra file
    with open(output_file, "w", encoding="utf-8") as f:
        json.dump(templates, f, ensure_ascii=False, indent=2)

    print(f"✅ Đã xử lý {count} log và lưu {len(templates)} template vào {output_file}")
    return templates



def aggregate_logs_by_template(index, window_size, target_field, window_name):
    # 1. Xác định khoảng thời gian
    now = datetime.now()
    now = datetime(2025, 7, 31, 0, 0)
    now = datetime(now.year, now.month, now.day, 0, 0, 0)  # dừng ở 0h hôm nay
    start_date = (now - timedelta(days=window_size)).isoformat()
    end_date = now.isoformat()

    query = {
        "query": {
            "range": {
                "timestamp": {
                    "gte": start_date,
                    "lt": end_date
                }
            }
        },
        "_source": [target_field, "timestamp"]
    }

    # 2. Load Drain đã huấn luyện (từ state file)
    config = TemplateMinerConfig()
    config.load("drain3.ini")
    persistence = FilePersistence(f"{window_name}_drain3_state.json")
    template_miner = TemplateMiner(persistence, config)

    # 3. Scan ES
    results = helpers.scan(
        client=es,
        index=index,
        query=query,
        scroll="5m",
        size=10000
    )

    # 4. Gom nhóm
    stats = defaultdict(int)
    total_logs = 0
    for doc in results:
        src = doc.get("_source", {})
        log_line = src.get(target_field)
        ts = src.get("timestamp")

        if not log_line or not ts:
            continue

        try:
            ts_dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        except Exception:
            continue

        date = ts_dt.date().isoformat()
        start_hour = ts_dt.hour

        # match vào template đã có
        result = template_miner.match(log_line)
        if not result:
            continue

        cluster_id = result.cluster_id
        template = result.get_template()

        key = (date, start_hour, cluster_id, template)
        stats[key] += 1
        total_logs += 1

    # 5. Ghi vào Elasticsearch thay vì CSV
    index_name = f"{window_name}_all_time"

    # Nếu index chưa tồn tại thì tạo
    if not es.indices.exists(index=index_name):
        es.indices.create(index=index_name, body={
            "mappings": {
                "properties": {
                    "date": {"type": "date"},
                    "start_hour": {"type": "integer"},
                    "cluster_id": {"type": "keyword"},
                    "template": {"type": "text"},
                    "count": {"type": "long"}
                }
            }
        })
        print(f"🆕 Đã tạo index {index_name}")

    # Chuẩn bị dữ liệu để insert
    bulk_docs = []
    for (date, start_hour, cluster_id, template), count in stats.items():
        bulk_docs.append({
            "_index": index_name,
            "_source": {
                "date": date,
                "start_hour": start_hour,
                "cluster_id": cluster_id,
                "template": template,
                "count": count
            }
        })

    if bulk_docs:
        helpers.bulk(es, bulk_docs)
        print(f"📥 Đã lấy {total_logs} log từ Elasticsearch")
        print(f"✅ Đã insert {len(bulk_docs)} bản ghi vào {index_name}")
    else:
        print("⚠️ Không có dữ liệu để insert.")

    return index_name

def fill_data_all_time(index, start_time, end_time, target_field, window_name):
   

    query = {
        "query": {
            "range": {
                "timestamp": {
                    "gte": start_time,
                    "lt": end_time
                }
            }
        },
        "_source": [target_field, "timestamp"]
    }

    # 2. Load Drain đã huấn luyện (từ state file)
    config = TemplateMinerConfig()
    config.load("drain3.ini")
    persistence = FilePersistence(f"{window_name}_drain3_state.json")
    template_miner = TemplateMiner(persistence, config)

    # 3. Scan ES
    results = helpers.scan(
        client=es,
        index=index,
        query=query,
        scroll="5m",
        size=10000
    )

    # 4. Gom nhóm
    stats = defaultdict(int)
    total_logs = 0
    for doc in results:
        src = doc.get("_source", {})
        log_line = src.get(target_field)
        ts = src.get("timestamp")

        if not log_line or not ts:
            continue

        try:
            ts_dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        except Exception:
            continue

        date = ts_dt.date().isoformat()
        start_hour = ts_dt.hour

        # match vào template đã có
        result = template_miner.match(log_line)
        if not result:
            continue

        cluster_id = result.cluster_id
        template = result.get_template()

        key = (date, start_hour, cluster_id, template)
        stats[key] += 1
        total_logs += 1

    # 5. Ghi vào Elasticsearch thay vì CSV
    index_name = f"{window_name}_all_time"

    # Nếu index chưa tồn tại thì tạo
    if not es.indices.exists(index=index_name):
        es.indices.create(index=index_name, body={
            "mappings": {
                "properties": {
                    "date": {"type": "date"},
                    "start_hour": {"type": "integer"},
                    "cluster_id": {"type": "keyword"},
                    "template": {"type": "text"},
                    "count": {"type": "long"}
                }
            }
        })
        print(f"🆕 Đã tạo index {index_name}")

    # Chuẩn bị dữ liệu để insert
    bulk_docs = []
    for (date, start_hour, cluster_id, template), count in stats.items():
        bulk_docs.append({
            "_index": index_name,
            "_source": {
                "date": date,
                "start_hour": start_hour,
                "cluster_id": cluster_id,
                "template": template,
                "count": count
            }
        })

    if bulk_docs:
        helpers.bulk(es, bulk_docs)
        print(f"📥 Đã lấy {total_logs} log từ Elasticsearch")
        print(f"✅ Đã insert {len(bulk_docs)} bản ghi vào {index_name}")
    else:
        print("⚠️ Không có dữ liệu để insert.")

    return index_name

def update_count_reference_window_index(
    index_name: str,
    target_field: str,
    drain_use: int
):
    index = "detect_anomaly_frequency_by_seasonality"

    # Mapping cho index
    mapping = {
        "mappings": {
            "properties": {
                "window_name": {"type": "keyword"},
                "index_name": {"type": "keyword"},
                "target_field": {"type": "keyword"},
                "drain_use": {"type": "integer"}
            }
        }
    }

    # Tạo index nếu chưa tồn tại
    if not es.indices.exists(index=index):
        es.indices.create(index=index, body=mapping)

    # Kiểm tra xem document đã tồn tại chưa
    query = {
        "bool": {
            "must": [
                {"term": {"index_name": index_name}},
                {"term": {"target_field": target_field}},
                {"term": {"drain_use": drain_use}}
            ]
        }
    }

    result = es.search(index=index, query=query, size=1)

    # Nếu đã tồn tại document thì không làm gì cả
    if result["hits"]["total"]["value"] > 0:
        print("đã tồn tại")
        return

    # Tạo window_name ngẫu nhiên
    window_name = ''.join(random.choices(string.ascii_lowercase + string.digits, k=16))
    window_name = "test" 

    # Tạo document mới
    doc = {
        "window_name": window_name,
        "index_name": index_name,
        "target_field": target_field,
        "drain_use": drain_use,
    }

    # Gửi document lên index
    es.index(index=index, document=doc)
    return window_name
    
def aggregate_daily_logs(window_size, window_name):
    # 1. Xác định khoảng thời gian (tính đến hôm qua)
    today = datetime.now()
    today = datetime(today.year, today.month, today.day, 0, 0, 0)  # dừng ở 0h hôm nay
    start_date = (today - timedelta(days=window_size)).isoformat()
    end_date = today.isoformat()

    # 2. Index nguồn & đích
    src_index = f"{window_name}_all_time"
    dst_index = f"{window_name}_all_dates"

    # 3. Query log từ index nguồn
    query = {
        "query": {
            "range": {
                "date": {
                    "gte": start_date,
                    "lt": end_date
                }
            }
        },
        "_source": ["date", "start_hour", "cluster_id", "template", "count"]
    }

    results = helpers.scan(
        client=es,
        index=src_index,
        query=query,
        scroll="5m",
        size=10000
    )

    # 4. Gom nhóm: cộng tổng 24h trong ngày
    daily_stats = defaultdict(int)
    total_docs = 0
    for doc in results:
        src = doc.get("_source", {})
        date = src.get("date")
        cluster_id = src.get("cluster_id")
        template = src.get("template")
        count = src.get("count", 0)

        if not date or not cluster_id or not template:
            continue

        key = (date, cluster_id, template)
        daily_stats[key] += count
        total_docs += 1

    print(f"📥 Đã lấy {total_docs} bản ghi từ {src_index}")

    # 5. Nếu index đích chưa tồn tại thì tạo
    if not es.indices.exists(index=dst_index):
        es.indices.create(index=dst_index, body={
            "mappings": {
                "properties": {
                    "date": {"type": "date"},
                    "cluster_id": {"type": "keyword"},
                    "template": {"type": "text"},
                    "count": {"type": "long"}
                }
            }
        })
        print(f"🆕 Đã tạo index {dst_index}")

    # 6. Chuẩn bị dữ liệu để insert
    bulk_docs = []
    for (date, cluster_id, template), total_count in daily_stats.items():
        bulk_docs.append({
            "_index": dst_index,
            "_source": {
                "date": date,
                "cluster_id": cluster_id,
                "template": template,
                "count": total_count
            }
        })

    if bulk_docs:
        helpers.bulk(es, bulk_docs)
        print(f"✅ Đã insert {len(bulk_docs)} bản ghi tổng hợp ngày vào {dst_index}")
    else:
        print("⚠️ Không có dữ liệu để insert.")

    return dst_index


def create_detection(index, window_size, target_field):
    # cập nhật cửa số tham chiếu 
    window_name = update_count_reference_window_index(index, target_field)
    # Lấy tất cả các log trong window_size sau đó thực hiện drain và lưu lại các template
    extract_log_templates(index, window_size, target_field, window_name)
    # duyệt lại một lần nữa để gom nhóm các log theo template, ngày, khung giờ , cluted id
    aggregate_logs_by_template(index, window_size, target_field, window_name)
    # cuối cùng là tổng hợp lại theo ngày, gộp các giờ lại thành ngày. 
    aggregate_daily_logs(window_size, window_name)

def get_reference_hourly_data(window_name, start_hour, window_size):

    # 1. Xác định khoảng thời gian (tính đến hôm qua)
    today = datetime.now()
    today = datetime(2025, 7, 31, 0, 0)
    today = datetime(today.year, today.month, today.day, 0, 0, 0)
    start_date = (today - timedelta(days=window_size)).isoformat()
    end_date = today.isoformat()

    print(f"📅 Khoảng thời gian: {start_date} đến {end_date}, start_hour={start_hour}")
    # 2. Index nguồn
    src_index = f"{window_name}_all_time"

    # 3. Query Elasticsearch
    query = {
        "query": {
            "bool": {
                "must": [
                    {"term": {"start_hour": start_hour}},
                    {
                        "range": {
                            "date": {
                                "gte": start_date,
                                "lt": end_date
                            }
                        }
                    }
                ]
            }
        },
        "_source": ["date", "cluster_id", "count"]
    }

    results = helpers.scan(
        client=es,
        index=src_index,
        query=query,
        scroll="5m",
        size=10000
    )

    # 4. Gom dữ liệu: cluster_id -> list(count)
    counts_by_cluster = defaultdict(list)
    total_docs = 0
    for doc in results:
        src = doc.get("_source", {})
        cluster_id = src.get("cluster_id")
        count = src.get("count")

        if cluster_id is None or count is None:
            continue

        counts_by_cluster[cluster_id].append(count)
        total_docs += 1

    print(f"📥 Đã lấy {total_docs} bản ghi từ {src_index} với start_hour={start_hour}")

    # 5. Tính threshold: mean + std
    thresholds = {}
    for cluster_id, counts in counts_by_cluster.items():
        if counts:
            mean_val = np.mean(counts)
            std_val = np.std(counts)
            thresholds[cluster_id] = mean_val + std_val

    print(f"✅ Đã tính threshold cho {len(thresholds)} cluster_id")
    return thresholds

def count_anomaly_detech_real_time(window_name, index, window_size, stop):
    last_alert_minute = -1  # lần cuối alert, ban đầu -1
    alert_points = [15, 30, 45]

    # Load Drain đã huấn luyện
    config = TemplateMinerConfig()
    config.load("drain3.ini")
    persistence = FilePersistence(f"{window_name}_drain3_state.json")
    template_miner = TemplateMiner(persistence, config)

    # Thời gian hiện tại
    current_day = datetime.now().date().isoformat()
    current_hour = datetime.now().hour

    # Lấy threshold tham chiếu ban đầu
    hourly_reference_window = get_reference_hourly_data(window_name, current_hour, window_size)

    # Table dữ liệu: key = (cluster_id, template)
    table_data = defaultdict(lambda: {
        "cluster_id": None,
        "template": None,
        "count": 0,
        "anomaly_level": 0
    })

    last_end_time = datetime.now()

    index_all_time = f"{window_name}_all_time"

    print("🚀 Bắt đầu theo dõi realtime...")

    while True:
        now = datetime.now()

        # Nếu sang ngày mới
        if now.date().isoformat() != current_day:
            current_day = now.date().isoformat()

        # Nếu sang giờ mới
        if now.hour != current_hour:
            # Flush dữ liệu vào ES
            bulk_docs = []
            for (cluster_id, template), row in table_data.items():
                bulk_docs.append({
                    "_index": index_all_time,
                    "_source": {
                        "date": current_day,
                        "start_hour": current_hour,
                        "cluster_id": cluster_id,
                        "template": template,
                        "count": row["count"],
                        "anomaly_level": row["anomaly_level"]
                    }
                })

            if bulk_docs:
                helpers.bulk(es, bulk_docs)
                print(f"✅ Đã lưu {len(bulk_docs)} records vào {index_all_time} (hour={current_hour})")

            # Reset bảng
            send_time = datetime.now()
            send_alert(table_data, send_time, window_name)
            last_alert_minute = -1
            clear_temp_table_data(window_name)
            table_data.clear()
            current_hour = now.hour
            hourly_reference_window = get_reference_hourly_data(window_name, current_hour, window_size)

        # Lấy log mới trong vòng 1 phút
        start_time = (last_end_time - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%S")
        last_end_time = datetime.now()
        end_time = last_end_time.strftime("%Y-%m-%dT%H:%M:%S")

        query = {
            "query": {
                "range": {
                    "timestamp": {"gte": start_time, "lt": end_time}
                }
            },
            "_source": ["message", "timestamp"]  # giả sử log nằm trong field "message"
        }

        results = helpers.scan(client=es, index=index, query=query, scroll="3m", size=10000)

        fetched = 0
        for doc in results:
            src = doc.get("_source", {})
            log_line = src.get("message")
            if not log_line:
                continue

            fetched += 1
            result = template_miner.match(log_line)
            if not result:
                continue

            cluster_id = result.cluster_id
            template = result.get_template()

            key = (cluster_id, template)
            table_data[key]["cluster_id"] = cluster_id
            table_data[key]["template"] = template
            table_data[key]["count"] += 1

            threshold = hourly_reference_window.get(cluster_id, 1)
            anomaly_level = min(int(table_data[key]["count"] / threshold), 7)
            table_data[key]["anomaly_level"] = anomaly_level
            
        save_temp_table_data(table_data, window_name)

        print(f"📥 [{now}] Đã lấy {fetched} log mới")
        for ap in alert_points:
            if last_alert_minute < ap <= current_minute:
                send_time = datetime.now()
                send_alert(table_data, send_time, window_name)
                print(f"[🔔] Cảnh báo mốc {ap} phút lúc {now}")
                last_alert_minute = ap

        # Ngủ 60 giây rồi chạy tiếp
        next_minute = (datetime.datetime.now().replace(second=0, microsecond=0) 
                   + datetime.timedelta(minutes=1))
        sleep_time = (next_minute - datetime.datetime.now()).total_seconds()
        time.sleep(max(0, sleep_time))
        if stop():
            print(f"[STOP] Realtime detection stopped for window: {window_name}")
            break
            
        
def send_alert(table_data, send_time, window_name):
    """
    Duyệt table_data, kiểm tra điều kiện cảnh báo và lưu vào {window_name}_alert.json
    """

    alerts = []
    file_path = f"{window_name}_alert.json"

    for key, row in table_data.items():
        cluster_id = row.get("cluster_id")
        template = row.get("template")
        count = row.get("count", 0)
        anomaly_level = row.get("anomaly_level", 0)

        # Điều kiện alert
        if (count >= 10 and anomaly_level > 2) or (count < 10 and anomaly_level > 4):
            alert_record = row.copy()
            alert_record["time"] = send_time.strftime("%Y-%m-%d %H:%M:%S")
            alert_record["alert_message"] = (
                f"Số lượng log có template '{template}' tăng đột biến "
                f"với {count} lần xuất hiện gấp {anomaly_level} lần bình thường."
            )
            alerts.append(alert_record)

    if alerts:
        # Nếu file đã tồn tại thì load để append
        if os.path.exists(file_path):
            try:
                with open(file_path, "r", encoding="utf-8") as f:
                    existing = json.load(f)
            except json.JSONDecodeError:
                existing = []
        else:
            existing = []

        existing.extend(alerts)

        # Ghi lại file
        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(existing, f, ensure_ascii=False, indent=4, default=str)

        print(f"[🔔] Đã ghi {len(alerts)} alert vào {file_path}")

def test_count_anomaly_detech(window_name, index, window_size, start_time_str, duration_minutes):

    # Load Drain đã huấn luyện
    config = TemplateMinerConfig()
    config.load("drain3.ini")
    persistence = FilePersistence(f"{window_name}_drain3_state.json")
    template_miner = TemplateMiner(persistence, config)

    # Parse thời gian đầu vào
    start_time = datetime.fromisoformat(start_time_str)
    end_time = start_time + timedelta(minutes=duration_minutes)

    current_day = start_time.date().isoformat()
    current_hour = start_time.hour

    # Lấy threshold cho giờ này
    hourly_reference_window = get_reference_hourly_data(window_name, current_hour, window_size)

    # Table dữ liệu: key = (cluster_id, template)
    table_data = defaultdict(lambda: {
        "cluster_id": None,
        "template": None,
        "count": 0,
        "anomaly_level": 0
    })

    index_all_time = f"{window_name}_all_time"

    print(f"🚀 Bắt đầu test log từ {start_time} đến {end_time}")

    # Lấy log trong khoảng thời gian chỉ định
    query = {
        "query": {
            "range": {
                "timestamp": {"gte": start_time.isoformat(), "lt": end_time.isoformat()}
            }
        },
        "_source": ["message", "timestamp"]
    }

    results = helpers.scan(client=es, index=index, query=query, scroll="3m", size=10000)

    fetched = 0
    for doc in results:
        src = doc.get("_source", {})
        log_line = src.get("message")
        if not log_line:
            continue

        fetched += 1
        result = template_miner.match(log_line)
        if not result:
            continue

        cluster_id = result.cluster_id
        template = result.get_template()

        key = (cluster_id, template)
        table_data[key]["cluster_id"] = cluster_id
        table_data[key]["template"] = template
        table_data[key]["count"] += 1

        threshold = hourly_reference_window.get(cluster_id, 1)
        anomaly_level = min(int(table_data[key]["count"] / threshold), 7)
        table_data[key]["anomaly_level"] = anomaly_level
        
    save_temp_table_data(table_data, window_name)

    # Lưu dữ liệu vào ES (flush 1 lần luôn)
    # bulk_docs = []
    # for (cluster_id, template), row in table_data.items():
    #     bulk_docs.append({
    #         "_index": index_all_time,
    #         "_source": {
    #             "date": current_day,
    #             "start_hour": current_hour,
    #             "cluster_id": cluster_id,
    #             "template": template,
    #             "count": row["count"],
    #             "anomaly_level": row["anomaly_level"]
    #         }
    #     })

    # if bulk_docs:
    #     helpers.bulk(es, bulk_docs)
    #     print(f"✅ Đã lưu {len(bulk_docs)} records vào {index_all_time}")
    # else:
    #     print("⚠️ Không có log nào trong khoảng thời gian test")

    print(f"📥 Đã phân tích xong {fetched} log trong khoảng {duration_minutes} phút.")

def get_count_window_name(
    index_name: str,
    target_field: str,
    drain_use: int
) -> str | None:
    index = "detect_anomaly_frequency_by_seasonality"

    # Kiểm tra index có tồn tại không
    if not es.indices.exists(index=index):
        return None

    # Truy vấn document với các trường đã cho
    query = {
        "bool": {
            "must": [
                {"term": {"index_name": index_name}},
                {"term": {"target_field": target_field}},
                {"term": {"drain_use": drain_use}}
            ]
        }
    }

    result = es.search(index=index, query=query, size=1)

    hits = result.get("hits", {}).get("hits", [])
    if hits:
        return hits[0]["_source"].get("window_name")

    return None

# def get_trend_chart_data(window_name, current_hour, window_size, cluster_id):
#     """
#     Lấy dữ liệu trend chart cho 1 cluster_id và 1 giờ cụ thể trong window_size ngày gần nhất.
#     Truy cập vào index {window_name}_all_time, lọc theo cluster_id và start_hour.
#     Trả về danh sách [{date, count}, ...].
#     """

#     # Tên index
#     all_time_index = f"{window_name}_all_time"

#     # Xác định khoảng thời gian (ngày hôm nay giả sử là ngày 15 => lấy từ 1 -> 14)
#     now = datetime.now()
#     now = datetime(2025, 7, 31, 0, 0, 0)

#     end_date_dt = (now - timedelta(days=1)).date()  # hôm qua
#     start_date_dt = end_date_dt - timedelta(days=window_size - 1)

#     # ISO string cho ES
#     start_date = start_date_dt.isoformat()
#     end_date = end_date_dt.isoformat()

#     # Query Elasticsearch
#     query = {
#         "query": {
#             "bool": {
#                 "must": [
#                     {"term": {"cluster_id": cluster_id}},
#                     {"term": {"start_hour": current_hour}},
#                     {"range": {
#                         "date": {
#                             "gte": start_date,
#                             "lte": end_date
#                         }
#                     }}
#                 ]
#             }
#         },
#         "_source": ["date", "count"],
#         "size": window_size * 24  # dư ra để tránh thiếu
#     }

#     try:
#         resp = es.search(index=all_time_index, body=query)
#         hits = resp.get("hits", {}).get("hits", [])

#         results = []
#         for h in hits:
#             src = h["_source"]
#             results.append({
#                 "date": src.get("date"),
#                 "count": src.get("count", 0)
#             })

#         print(f"✅ Lấy {len(results)} records từ {all_time_index} cho cluster_id={cluster_id}, hour={current_hour}")
#         return results

#     except Exception as e:
#         print(f"❌ Lỗi khi query {all_time_index}: {e}")
#         return []

def get_trend_chart_data(window_name, current_hour, window_size, cluster_id):
    """
    Lấy dữ liệu trend chart cho 1 cluster_id và 1 giờ cụ thể trong window_size ngày gần nhất.
    Truy cập vào index {window_name}_all_time, lọc theo cluster_id và start_hour.
    Trả về danh sách [{date, count}, ...], đảm bảo đủ ngày liên tục, ngày thiếu => count=0.
    """

    # Tên index
    all_time_index = f"{window_name}_all_time"

    # Xác định khoảng thời gian
    now = datetime.now()
    now = datetime(2025, 7, 31, 0, 0, 0)  # test cố định

    end_date_dt = (now - timedelta(days=1)).date()  # hôm qua
    start_date_dt = end_date_dt - timedelta(days=window_size - 1)

    start_date = start_date_dt.isoformat()
    end_date = end_date_dt.isoformat()

    # Query Elasticsearch
    query = {
        "query": {
            "bool": {
                "must": [
                    {"term": {"cluster_id": cluster_id}},
                    {"term": {"start_hour": current_hour}},
                    {"range": {
                        "date": {
                            "gte": start_date,
                            "lte": end_date
                        }
                    }}
                ]
            }
        },
        "_source": ["date", "count"],
        "size": window_size * 24
    }

    try:
        resp = es.search(index=all_time_index, body=query)
        hits = resp.get("hits", {}).get("hits", [])

        # Map ngày -> count
        count_by_date = {}
        for h in hits:
            src = h["_source"]
            d = src.get("date")
            c = src.get("count", 0)
            count_by_date[d] = count_by_date.get(d, 0) + c  # nếu nhiều record 1 ngày thì cộng lại

        # Đảm bảo đủ ngày liên tục
        results = []
        current_date = start_date_dt
        while current_date <= end_date_dt:
            d_str = current_date.isoformat()
            results.append({
                "date": d_str,
                "count": count_by_date.get(d_str, 0)
            })
            current_date += timedelta(days=1)

        # Sắp xếp theo ngày
        results.sort(key=lambda x: x["date"])

        print(f"✅ Lấy {len(results)} records (đã fill ngày thiếu) từ {all_time_index} cho cluster_id={cluster_id}, hour={current_hour}")
        return results

    except Exception as e:
        print(f"❌ Lỗi khi query {all_time_index}: {e}")
        return []

def count_anomaly_detech_real_time2(window_name, index, window_size, stop):
    print(f"[START] Realtime anomaly detection started for window: {window_name}")

    try:
        while True:
            print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Checking window '{window_name}' with index '{index}' and window size {window_size}")
            # Mô phỏng xử lý dữ liệu/anomaly detection ở đây...
            
            time.sleep(5)  # chờ 15 giây rồi lặp lại
            if stop():
                print(f"[STOP] Realtime detection stopped for window: {window_name}")
                break
    except KeyboardInterrupt:
        print(f"[STOP] Realtime detection stopped for window: {window_name}")

    

if __name__ == "__main__":
    # extract_log_templates(
    #     index="full_log_description",  # Thay thế bằng tên index của bạn
    #     window_size=14,  # Số ngày để xem xét
    #     target_field="message",  # Trường chứa log message
    #     output_file="templates.json"  # Tên file lưu kết quả
    # )
    
    # aggregate_logs_by_template(
    #     index="full_log_description",  # Thay thế bằng tên index của bạn
    #     window_size=14,  # Số ngày để xem xét   
    #     target_field="message",  # Trường chứa log message
    #     window_name="test" 
    # )
     
    # update_count_reference_window_index(
    #     index_name="full_log_description",
    #     target_field="message",
    #     drain_use=1
    # )    
    
    # get_reference_data = get_reference_hourly_data(
    #     window_name="test",
    #     start_hour=0,  # Giờ bắt đầu (0-23
    #     window_size=14  # Số ngày để xem xét
    # )
    
    # test_count_anomaly_detech(
    #     window_name="test",
    #     index="full_log_description",
    #     window_size=14,
    #     start_time_str="2025-07-31T00:00:00",
    #     duration_minutes=30
    # )
    
    # x = get_count_window_name(
    #     index_name="full_log_description",
    #     target_field="message",
    #     drain_use=1
    # )
    # print(x)
    
    result = get_trend_chart_data(
        window_name="test",
        current_hour=0,
        window_size=14,
        cluster_id="575"
    )
    print(result)
