from elasticsearch import Elasticsearch
from datetime import datetime, timedelta
from elasticsearch.helpers import scan
import numpy as np
import json

es = Elasticsearch("http://localhost:9200")  

INDEX = "2_weeks_index" 
DEFAULT_INDICES = [
    ".reporting-2025-07-27",
    ".apm-agent-configuration",
    ".reporting-2025-07-20",
    ".geoip_databases",
    ".kibana",
    ".reporting",
    ".apm",
    ".tasks",
    ".geoip",
    ".async-search",
    ".apm-custom-link"
]

def get_logs(index, start_time, end_time):
    query = {
        "size": 10000,
        "query": {
            "range": {
                "@timestamp": {
                    "gte": start_time,
                    "lt": end_time
                }
            }
        }
    }
    res = es.search(index=index, body=query)
    return [h["_source"] for h in res["hits"]["hits"]]

def get_unique_values(index, field):
    keyword_field = f"{field}.keyword"
    query = {
        "size": 0,  # không lấy log, chỉ lấy aggregation
        "aggs": {
            "unique_values": {
                "terms": {
                    "field": keyword_field,
                    "size": 10000  # số lượng unique tối đa
                }
            }
        }
    }
    response = es.search(index=index, body=query)
    buckets = response["aggregations"]["unique_values"]["buckets"]
    return [bucket["key"] for bucket in buckets]     

def get_unique_values_from_classify(index, field, date_list):
    keyword_field = f"{field}.keyword"

    # Tạo danh sách filter theo ngày
    date_filters = []
    for day in date_list:
        day_str = str(day).strip()
        date_filters.append({
            "range": {
                "date": {
                    "gte": f"{day_str}",
                    "lte": f"{day_str}"
                }
            }
        })

    # Query Elasticsearch
    query = {
        "size": 0,  # không lấy log, chỉ lấy aggregation
        "query": {
            "bool": {
                "should": date_filters,
                "minimum_should_match": 1
            }
        },
        "aggs": {
            "unique_values": {
                "terms": {
                    "field": keyword_field,
                    "size": 10000
                }
            }
        }
    }

    response = es.search(index=index, body=query)
    buckets = response["aggregations"]["unique_values"]["buckets"]
    return [bucket["key"] for bucket in buckets]


def get_log_hourly_filter(index_name, field_name, field_value, start_date, end_date, hour):

    start_dt = datetime.strptime(start_date, "%Y-%m-%d")
    end_dt = datetime.strptime(end_date, "%Y-%m-%d")

    all_logs = []

    while start_dt <= end_dt:
        hour_start = start_dt.replace(hour=hour, minute=0, second=0, microsecond=0)
        hour_end = hour_start + timedelta(hours=1)

        query = {
            "bool": {
                "must": [
                    {
                        "range": {
                            "@timestamp": {
                                "gte": hour_start.isoformat() + "Z",
                                "lt": hour_end.isoformat() + "Z"
                            }
                        }
                    },
                    {
                        "term": {
                            f"{field_name}.keyword": field_value
                        }
                    }
                ]
            }
        }

        # Dùng scan để lấy toàn bộ log matching (rất nhanh)
        results = scan(
            client=es,
            index=index_name,
            query={"query": query},
            size=1000
        )

        for hit in results:
            all_logs.append(hit["_source"])

        start_dt += timedelta(days=1)

    return all_logs

def fetch_index_with_field(index_name, fields=None, query=None):
    
    # Nếu có fields thì build _source include, nếu không thì lấy tất cả
    body = {
        "_source": {"includes": fields} if fields else True
    }

    # Thêm query nếu có
    if query:
        body["query"] = query

    results = scan(
        client=es,
        index=index_name,
        query=body,
        size=1000,  # mỗi batch tối đa 1000 document
        scroll='2m',  # thời gian giữ context
        preserve_order=False,
        clear_scroll=True
    )

    return [hit["_source"] for hit in results]

def get_logs_chunked(index, start_time, end_time, process_logs_fn, chunk_size=1000):
    
    query = {
        "query": {
            "range": {
                "@timestamp": {
                    "gte": start_time.isoformat(),
                    "lte": end_time.isoformat()
                }
            }
        }
    }

    print(f"[🔍] Đang quét log từ {start_time} đến {end_time} theo từng chunk {chunk_size}...")

    logs = scan(
        client=es,
        index=index,
        query=query,
        scroll="2m",
        size=chunk_size
    )

    chunk = []
    count = 0
    for log in logs:
        chunk.append(log["_source"])
        if len(chunk) >= chunk_size:
            count += len(chunk)
            print(f"[🔄] Đã lấy {count} log, xử lý batch {len(chunk)}...")
            process_logs_fn(chunk)
            chunk = []

    if chunk:
        count += len(chunk)
        print(f"[🔄] Xử lý batch cuối cùng ({len(chunk)}) log. Tổng cộng: {count}")
        process_logs_fn(chunk)

def fetch_fields(index_name):
    try:
        # Lấy mapping của index
        mapping = es.indices.get_mapping(index=index_name)
        properties = mapping[index_name]["mappings"].get("properties", {})

        # Đệ quy để lấy tất cả các field bao gồm cả nested
        def extract_fields(properties, parent=""):
            fields = []
            for field, info in properties.items():
                full_field = f"{parent}.{field}" if parent else field
                fields.append(full_field)
                if "properties" in info:
                    fields.extend(extract_fields(info["properties"], full_field))
            return fields

        all_fields = extract_fields(properties)
        return all_fields

    except Exception as e:
        print(f"[❌] Lỗi khi lấy fields từ index '{index_name}': {e}")
        return []

def fetch_indices():
    all_indices = es.indices.get_alias(index="*")
    filtered_indices = [
        name for name in all_indices
        if not any(name.startswith(prefix) for prefix in DEFAULT_INDICES)
    ]
    return filtered_indices

def fetch_reference_window_names():
    try:
        response = es.search(
            index="reference_window",
            body={
                "_source": ["window_name"],  # chỉ lấy trường window_name
                "size": 100,  # tối đa số document lấy về
                "query": {
                    "match_all": {}
                }
            }
        )

        hits = response.get("hits", {}).get("hits", [])
        window_names = set()  # dùng set để loại trùng

        for hit in hits:
            source = hit.get("_source", {})
            name = source.get("window_name")
            if name:
                window_names.add(name)

        return list(window_names)

    except Exception as e:
        print(f"[❌] Lỗi khi lấy reference window names: {e}")
        return []

def build_hourly_map(logs, score_field):
    hourly_map = {i: 0 for i in range(24)}
    for log in logs:
        src = log.get("_source", {})
        hour = src.get("start_hour")
        if hour is not None and isinstance(hour, int) and 0 <= hour <= 23:
            hourly_map[hour] = src.get(score_field, 0)
    return hourly_map


def fetch_hourly_anomaly_api(window_name, refreshKey):
    # --- 1. Lấy từ {selectedIndex}_hourly_aggreagtion ---
    ref_index = "reference_window"

    query = {
        "size": 1,
        "query": {
            "match": {
                "window_name": window_name
            }
        }
    }

    response = es.search(index=ref_index, body=query)
    hits = response["hits"]["hits"]

    if not hits:
        print(f"[ERROR] Không tìm thấy window_name = {window_name} trong index '{ref_index}'")
        return None

    # Lấy thông tin từ document đầu tiên khớp
    doc = hits[0]["_source"]
    selectedIndex = doc.get("index_name")
    start_day = doc.get("start_day")
    end_day = doc.get("end_day")
    start_day_formatted = datetime.strptime(start_day, "%d/%m/%Y").strftime("%Y-%m-%d")
    end_day_formatted = datetime.strptime(end_day, "%d/%m/%Y").strftime("%Y-%m-%d")
    
    agg_index = f"{selectedIndex}_{start_day_formatted}_to_{end_day_formatted}_hourly_aggregation"
    agg_logs = list(scan(
        client=es,
        index=agg_index,
        query={"query": {"match_all": {}}},
        size=1000
    ))
    hourly_mean_map = build_hourly_map(agg_logs, "anomaly_score_hourly_mean")

    # --- 2. Tính threshold ---
    non_zero_means = [v for v in hourly_mean_map.values() if v != 0]
    if len(non_zero_means) > 4:
        non_zero_means = sorted(non_zero_means)[2:-2]
    mean_val = np.mean(non_zero_means) if non_zero_means else 0
    threshold = round(1.5 * mean_val, 3)

    # --- 3. Lấy từ {refreshKey}_hourly_anomaly ---
    anomaly_index = f"{refreshKey}_hourly_anomaly"
    anomaly_logs = list(scan(
        client=es,
        index=anomaly_index,
        query={"query": {"match_all": {}}},
        size=1000
    ))

    anomaly_map = {i: {} for i in range(24)}
    for log in anomaly_logs:
        src = log.get("_source", {})
        hour = src.get("start_hour")
        if hour is not None and isinstance(hour, int) and 0 <= hour <= 23:
            anomaly_map[hour] = src

    hourly_anomaly_details = []
    for h in range(24):
        log = anomaly_map.get(h, {})
        anomaly_fields = {
            k: v for k, v in log.items()
            if k.endswith("_anomaly_score") and k != "total_anomaly_score"
        }
        top3 = sorted(anomaly_fields.items(), key=lambda x: -x[1])[:3]
        hourly_anomaly_details.append({
            "start_hour": h,
            "top_3_anomaly_scores": [{"field": k, "value": v} for k, v in top3],
            "total_anomaly_score": log.get("total_anomaly_score", 0)
        })

    # --- Chuẩn bị kết quả ---
    result = {
        "hourly_anomaly_score_threshold": [
            {"start_hour": h, "value": hourly_mean_map[h]}
            for h in range(24)
        ],
        "threshold": threshold,
        "hourly_top_anomalies": hourly_anomaly_details
    }

    # --- In ra console ---
    print("\n[📊 anomaly_score_hourly_mean theo giờ]")
    for item in result["hourly_anomaly_score_threshold"]:
        print(f"Giờ {item['start_hour']:>2}: {item['value']}")

    print(f"\n[⚠️  Ngưỡng cảnh báo anomaly_score_hourly_mean * 1.5]: {result['threshold']}\n")

    print("[🔍 Top 3 trường *_anomaly_score (trừ total_anomaly_score) mỗi giờ]:")
    for entry in result["hourly_top_anomalies"]:
        print(f"Giờ {entry['start_hour']:>2}:")
        for score in entry["top_3_anomaly_scores"]:
            print(f"   {score['field']}: {score['value']}")
        print(f"   👉 total_anomaly_score: {entry['total_anomaly_score']}\n")

    return result

def fetch_classify_api(refreshKey, window_name, classify):
    # 1. Lấy thông tin từ reference_window
    ref_index = "reference_window"
    query = {
        "size": 1,
        "query": {
            "match": {
                "window_name": window_name
            }
        }
    }

    response = es.search(index=ref_index, body=query)
    hits = response["hits"]["hits"]

    if not hits:
        print(f"[ERROR] Không tìm thấy window_name = {window_name} trong index '{ref_index}'")
        return None

    doc = hits[0]["_source"]
    selectedIndex = doc.get("index_name")
    start_day = doc.get("start_day")
    end_day = doc.get("end_day")
    classify_field = doc.get("classify_field")

    # Format ngày
    start_day_formatted = datetime.strptime(start_day, "%d/%m/%Y").strftime("%Y-%m-%d")
    end_day_formatted = datetime.strptime(end_day, "%d/%m/%Y").strftime("%Y-%m-%d")

    # 2. Truy cập vào index classify
    classify_index = f"{selectedIndex}_{start_day_formatted}_to_{end_day_formatted}_classify"
    classify_query = {
        "query": {
            "match": {
                classify_field: classify
            }
        }
    }

    classify_logs = list(scan(
        client=es,
        index=classify_index,
        query=classify_query
    ))

    start_hour_thresholds = []
    threshold_global_value = None

    for log in classify_logs:
        src = log["_source"]
        if "start_hour" in src and "threshold" in src:
            start_hour_thresholds.append({
                "start_hour": src["start_hour"],
                "threshold": src["threshold"]
            })
        if threshold_global_value is None and "threshold_global" in src:
            threshold_global_value = src["threshold_global"]

    # 3. Truy cập vào refreshKey_hourly_anomaly để lấy anomaly_score của classify
    anomaly_index = f"{refreshKey}_hourly_anomaly"
    field_name = f"{classify}_anomaly_score"
    anomaly_query = {
        "query": {
            "exists": {
                "field": field_name
            }
        }
    }

    anomaly_logs = list(scan(
        client=es,
        index=anomaly_index,
        query=anomaly_query
    ))

    anomaly_scores = []
    for log in anomaly_logs:
        src = log["_source"]
        if all(k in src for k in ("start_hour", "day", field_name)):
            anomaly_scores.append({
                "start_hour": src["start_hour"],
                "day": src["day"],
                "anomaly_score": src[field_name]
            })

    # 4. Tổng hợp kết quả
    result = {
        "thresholds_by_hour": start_hour_thresholds,
        "threshold_global": threshold_global_value,
        "classify_anomaly_scores": anomaly_scores
    }

    print(result)
    return result

def get_doc_by_window_name(strategy, window_name):
    
    strategy = strategy.lower()
    strategy = strategy.replace(" ", "_")
    query = {
        "query": {
            "term": {
                "window_name": window_name  # dùng keyword để match chính xác
            }
        }
    }

    try:
        resp = es.search(index=strategy, body=query, size=1)
        hits = resp.get("hits", {}).get("hits", [])

        if not hits:
            return None  # Không tìm thấy doc nào

        # Trả về _source để dễ lấy thông tin các trường
        return hits[0]["_source"]

    except Exception as e:
        print(f"❌ Lỗi khi tìm doc: {e}")
        return None

if __name__ == "__main__":
    # Ví dụ sử dụng
    # index = "version1_classify"
    # field = "methodCode"
    # date_list = [
    #     "2025-07-01",
    #     "2025-07-02",
    #     "2025-07-03"
    # ]
    # date_list = [datetime.strptime(d, "%Y-%m-%d").date() for d in date_list]
    # unique_values = get_unique_values_from_classify(index, field, date_list)
    # print(unique_values[:3])
    result = get_doc_by_window_name(
        strategy = "detect_anomaly_value_by_classification_and_seasonality",
        window_name = "58dt44360128u02o"
    )
    print(result)
    print("classify_field:", result.get("classify_field"))
    
    