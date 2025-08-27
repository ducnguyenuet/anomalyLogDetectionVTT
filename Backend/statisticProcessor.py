from concurrent.futures import ThreadPoolExecutor, as_completed
from getFromELS import get_unique_values, get_log_hourly_filter, fetch_index_with_field, get_logs_chunked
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


from datetime import datetime

es = Elasticsearch("http://localhost:9200")
MAX_WORKERS = 64
MAX_RETRIES = 3

def threshold_1_determine(index, window_name, field_classify, start_date, end_date, target_field, drain_use):
    num_days = (datetime.strptime(end_date, "%Y-%m-%d") - datetime.strptime(start_date, "%Y-%m-%d")).days + 1

    try:
        unique_values = get_unique_values(index, field_classify)
        print(f"🔍 Đang xử lý {len(unique_values)} giá trị duy nhất cho trường '{field_classify}'...")

        all_result_docs = []

        for value in unique_values:
            print(f"\n⏳ Đang xử lý '{value}'...")
            tasks = [(value, hour) for hour in range(24)]
            results_per_value = []

            def process_task(task):
                value, hour = task
                retries = 0
                logs = []

                while retries < MAX_RETRIES:
                    try:
                        logs = get_log_hourly_filter(index, field_classify, value, start_date, end_date, hour)
                        print(logs[:1])
                        break
                    except Exception as e:
                        retries += 1
                        print(f"[!] Lỗi khi lấy log {value} | {hour}h, thử lại {retries}/{MAX_RETRIES}: {e}")
                        time.sleep(1)

                print(f" {value} | Giờ {hour}:00 - {hour+1}:00 | {len(logs)} logs")

                values = [log.get(target_field, None) for log in logs if isinstance(log.get(target_field, None), (int, float))]
                values_sorted = sorted(values)
                n = len(values_sorted)
                start_idx = int(n * 0.1)
                end_idx = int(n * 0.9)
                trimmed_values = values_sorted[start_idx:end_idx]

                if len(trimmed_values) < 2:
                    threshold = 0
                else:
                    m = mean(trimmed_values)
                    std = stdev(trimmed_values)
                    threshold = m + 2 * std

                total_anomaly_score = 0
                for v in values:
                    if threshold > 0:
                        score = min(int(v / threshold), 6)
                        total_anomaly_score += score

                anomaly_score_hourly_mean = total_anomaly_score / num_days if num_days > 0 else 0
                anomaly_frequency_hourly_mean = 100 * total_anomaly_score / len(values) if values else 0

                return {
                    field_classify: value,
                    "start_hour": hour,
                    "end_hour": hour + 1 if hour < 23 else 0,
                    "threshold": threshold,
                    "count": len(trimmed_values),
                    "anomaly_score_hourly_mean": anomaly_score_hourly_mean,
                    "anomaly_frequency_hourly_mean": anomaly_frequency_hourly_mean
                }

            with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                future_to_task = {executor.submit(process_task, task): task for task in tasks}

                try:
                    for future in as_completed(future_to_task):
                        result = future.result()
                        if result:
                            results_per_value.append(result)
                            print(f"[✓] {result[field_classify]} | {result['start_hour']:02d}:00 - {result['end_hour']:02d}:00 | Threshold: {result['threshold']:.2f}")
                except KeyboardInterrupt:
                    print("\n⛔ Dừng theo yêu cầu người dùng.")
                    executor.shutdown(wait=False, cancel_futures=True)
                    raise

            thresholds = [r["threshold"] for r in results_per_value if r["threshold"] > 0]
            if thresholds:
                global_mean = mean(thresholds)
                global_std = stdev(thresholds) if len(thresholds) > 1 else 0
                threshold_global = global_mean + global_std
            else:
                threshold_global = 0

            for r in results_per_value:
                r["threshold_global"] = threshold_global

            all_result_docs.extend(results_per_value)

        if all_result_docs:
            index_name = f"{index}_{start_date}_to_{end_date}_classify"
            mapping = {
                "mappings": {
                    "properties": {
                        "start_hour": {"type": "integer"},
                        "end_hour": {"type": "integer"},
                        "threshold": {"type": "float"},
                        "count": {"type": "integer"},
                        "anomaly_score_hourly_mean": {"type": "double"},
                        "anomaly_frequency_hourly_mean": {"type": "double"},
                        "threshold_global": {"type": "double"},
                    }
                }
            }

            if not es.indices.exists(index=index_name):
                es.indices.create(index=index_name, body=mapping)

            for doc in all_result_docs:
                es.index(index=index_name, document=doc)

            print(f"\n✅ Hoàn thành lưu {len(all_result_docs)} bản ghi vào index {index_name}")
        else:
            print("\n⚠️ Không có bản ghi nào được tạo.")

        # Gọi hàm aggregation sau khi lưu xong
        output_index = f"{index}_{start_date}_to_{end_date}_hourly_aggregation"
        aggregate_hourly_results(index_name, num_days, output_index)
        update_reference_window_index(window_name, index, start_date, end_date,"Detect Anomaly Value with Classification and Seasonality", field_classify, target_field, drain_use)
        return {"status": "ok"}

    except KeyboardInterrupt:
        print("\n❌ Đã huỷ tiến trình theo yêu cầu người dùng.")
    except Exception as e:
        print(f"\n❌ Có lỗi xảy ra: {e}")


def aggregate_hourly_results(input_index, numdays, output_index):
    # Lấy dữ liệu từ index đầu vào
    results = fetch_index_with_field(
        index_name=input_index,
        fields=["start_hour", "count", "anomaly_score_hourly_mean"]
    )

    hourly_data = defaultdict(lambda: {"count": 0, "anomaly_score_sum": 0.0})

    for item in results:
        start_hour = item["start_hour"]
        count = item["count"]
        anomaly_score = item["anomaly_score_hourly_mean"]

        hourly_data[start_hour]["count"] += count
        hourly_data[start_hour]["anomaly_score_sum"] += anomaly_score

    final_results = []
    for start_hour, data in sorted(hourly_data.items()):
        total_count = data["count"]
        anomaly_score_sum = data["anomaly_score_sum"]
        avg_count = total_count / numdays if numdays > 0 else 0
        anomaly_frequency = (
            100* anomaly_score_sum / total_count if total_count > 0 else 0
        )

        doc = {
            "start_hour": start_hour,
            "anomaly_score_hourly_mean": round(anomaly_score_sum, 4),
            "anomaly_frequency_hourly_mean": round(anomaly_frequency, 4),
        }
        final_results.append(doc)

    # In ra console
    for doc in final_results:
        print(doc)

    # Mapping cho index output
    mapping = {
        "mappings": {
            "properties": {
                "start_hour": {"type": "integer"},
                "anomaly_score_hourly_mean": {"type": "double"},
                "anomaly_frequency_hourly_mean": {"type": "double"},
            }
        }
    }

    # Tạo index mới với mapping nếu chưa tồn tại
    if not es.indices.exists(index=output_index):
        es.indices.create(index=output_index, body=mapping)

    # Upload kết quả lên Elasticsearch
    actions = [
        {
            "_index": output_index,
            "_source": doc
        }
        for doc in final_results
    ]
    helpers.bulk(es, actions)

def anomaly_determine(index, field_classify, target_field, index_classify, index_aggregation, start_time, end_time, refresh_key):
    start_time = parser.parse(start_time)
    end_time = parser.parse(end_time)

    print(f"[🔍] Bắt đầu xử lý từ {start_time} đến {end_time} cho index: {index}")

    unique_values = get_unique_values(index, field_classify)

    # Cấu trúc dữ liệu lưu theo khung giờ
    hourly_data = defaultdict(lambda: {
        "total_log_count": 0,
        "total_anomaly_score": 0.0,
        **{f"{uv}_quantity": 0 for uv in unique_values},
        **{f"{uv}_anomaly_score": 0.0 for uv in unique_values},
        **{f"{uv}_frequency": 0.0 for uv in unique_values},
    })

    #cho nay can sua ten sau khi demo
    index_hourly = f"{refresh_key}_hourly_anomaly"
    index_anomaly = f"{refresh_key}_anomaly"

    # Tạo mapping cho index lưu thống kê theo giờ
    mapping_hourly = {
        "settings": {
            "index.mapping.total_fields.limit": 100000
        },
        "mappings": {
            "properties": {
                "day": {"type": "keyword"},
                "start_hour": {"type": "integer"},
                "end_hour": {"type": "integer"},
                "total_log_count": {"type": "integer"},
                "total_anomaly_score": {"type": "double"},
                "total_anomaly_frequency": {"type": "double"},
                **{f"{uv}_quantity": {"type": "integer"} for uv in unique_values},
                **{f"{uv}_anomaly_score": {"type": "double"} for uv in unique_values},
                **{f"{uv}_frequency": {"type": "double"} for uv in unique_values},
            }
        }
    }

    if not es.indices.exists(index=index_hourly):
        es.indices.create(index=index_hourly, body=mapping_hourly)
        print(f"[✅] Đã tạo index mới: {index_hourly}")
    if not es.indices.exists(index=index_anomaly):
        es.indices.create(index=index_anomaly)
        print(f"[✅] Đã tạo index mới: {index_anomaly}")

    anomaly_buffer = []
    threshold_cache = {}

    def process_logs(logs_chunk):
        nonlocal anomaly_buffer
        print(f"[📥] Đang xử lý {len(logs_chunk)} log...")
        for log in logs_chunk:
            log_time = parser.parse(log.get("@timestamp", start_time.isoformat()))
            day_key = log_time.strftime("%d/%m")
            hour = log_time.hour
            key = f"{day_key}__{hour}"

            value = log.get(field_classify)
            if value not in unique_values:
                continue

            cache_key = (value, hour)
            if cache_key not in threshold_cache:
                value_data = get_threshold_data(index_classify, field_classify, value, hour)
                if not value_data:
                    continue
                threshold_cache[cache_key] = value_data
            else:
                value_data = threshold_cache[cache_key]
                if not value_data:
                    continue

            count = value_data.get("count", 0)
            threshold = value_data.get("threshold_global") if count < 50 else value_data.get("threshold")
            x = log.get(target_field, None)

            hourly_data[key]["total_log_count"] += 1
            hourly_data[key][f"{value}_quantity"] += 1

            if isinstance(x, (int, float)) and threshold > 0 and x > threshold:
                score = min(int(x / threshold), 6)
                hourly_data[key][f"{value}_anomaly_score"] += score
                hourly_data[key]["total_anomaly_score"] += score

                log["anomaly"] = score
                log["anomaly_explain"] = f"out of {target_field}"
                anomaly_buffer.append(log)

            if len(anomaly_buffer) >= 10000:
                print(f"[🚚] Gửi batch 10000 log bất thường lên index {index_anomaly}")
                bulk(es, [{"_index": index_anomaly, "_source": doc} for doc in anomaly_buffer])
                anomaly_buffer = []

    print(f"[⏳] Bắt đầu quét log theo từng batch...")
    get_logs_chunked(index, start_time, end_time, process_logs_fn=process_logs)

    # Gửi batch còn lại nếu có
    if anomaly_buffer:
        print(f"[🚚] Gửi batch cuối cùng {len(anomaly_buffer)} log bất thường lên index {index_anomaly}")
        bulk(es, [{"_index": index_anomaly, "_source": doc} for doc in anomaly_buffer])

    # Tạo tài liệu thống kê theo giờ
    final_hourly_docs = []
    print("[📦] Bắt đầu xây dựng tài liệu thống kê theo khung giờ...")

    for key, doc in hourly_data.items():
        day, start_hour = key.split("__")
        print(f"📅 Ngày: {day}, Giờ: {start_hour}")
        start_hour = int(start_hour)
        end_hour = (start_hour + 1) % 24

        doc_out = {
            "day": day,
            "start_hour": start_hour,
            "end_hour": end_hour,
            "total_log_count": doc["total_log_count"],
            "total_anomaly_score": doc["total_anomaly_score"]
        }

        for uv in unique_values:
            quantity = doc[f"{uv}_quantity"]
            anomaly_score = doc[f"{uv}_anomaly_score"]
            doc_out[f"{uv}_quantity"] = quantity
            doc_out[f"{uv}_anomaly_score"] = anomaly_score
            doc_out[f"{uv}_frequency"] = round(100*anomaly_score / quantity, 4) if quantity else 0

        doc_out["total_anomaly_frequency"] = round(100*doc["total_anomaly_score"] / doc["total_log_count"], 4) if doc["total_log_count"] else 0
        final_hourly_docs.append(doc_out)

    print(f"[📤] Gửi {len(final_hourly_docs)} tài liệu thống kê giờ lên index {index_hourly}")
    bulk(es, [{"_index": index_hourly, "_source": doc} for doc in final_hourly_docs])

    print(f"\n✅ Hoàn thành. Gửi lên {index_hourly} ({len(final_hourly_docs)} doc) và {index_anomaly} logs bất thường")
    return {"refresh_key": refresh_key}


def get_threshold_data(index, field_classify, value, hour):
    body = {
        "query": {
            "bool": {
                "must": [
                    {"match": {field_classify: value}},
                    {"match": {"start_hour": hour}}
                ]
            }
        },
        "size": 1
    }

    try:
        response = es.search(index=index, body=body)
        hits = response.get("hits", {}).get("hits", [])
        if not hits:
            print(f"[Warning] Không tìm thấy dữ liệu threshold với {field_classify}={value} và start_hour={hour}")
            return None
        return hits[0]["_source"]
    except Exception as e:
        print(f"[Error] Truy vấn Elasticsearch thất bại: {e}")
        return None

def update_reference_window_index(
    window_name: str,
    index_name: str,
    start_day: str,
    end_day: str,
    strategy: str,
    classify_field: str,
    target_field: str,
    drain_use: int
):
    index = "reference_window"
    
    # Mapping cho index
    mapping = {
        "mappings": {
            "properties": {
                "window_name": {"type": "keyword"},
                "index_name": {"type": "keyword"},
                "start_day": {"type": "date", "format": "dd/MM/yyyy"},
                "end_day": {"type": "date", "format": "dd/MM/yyyy"},
                "strategy": {"type": "text"},
                "classify_field": {"type": "keyword"},
                "target_field": {"type": "keyword"},
                "drain_use": {"type": "integer"}
            }
        }
    }

    # Tạo index nếu chưa tồn tại
    if not es.indices.exists(index=index):
        es.indices.create(index=index, body=mapping)

    # Tạo document mới
    doc = {
        "window_name": window_name,
        "index_name": index_name,
        "start_day": start_day,
        "end_day": end_day,
        "strategy": strategy,
        "classify_field": classify_field,
        "target_field": target_field,
        "drain_use": drain_use
    }

    # Thêm document vào index
    es.index(index=index, document=doc)


def parse_time_range(time_range_value):
    """
    Chuyển timeRange (VD: "1h", "3d", "1mo") thành start_time, end_time
    """
    now = datetime.utcnow()
    unit = time_range_value[-1]
    value = int(time_range_value[:-1])

    if unit == "h":
        start_time = now - timedelta(hours=value)
    elif unit == "d":
        start_time = now - timedelta(days=value)
    elif unit == "w":
        start_time = now - timedelta(weeks=value)
    elif unit == "m":  # giả sử "mo" là tháng, tính 30 ngày
        start_time = now - timedelta(days=value * 30)
    else:
        raise ValueError("Invalid time range format")

    return start_time.isoformat(), now.isoformat()


def refresh(index, timeRange, customTime, window_name):
    # 1. Xử lý start_time và end_time
    if timeRange and timeRange != "custom":
        start_time, end_time = parse_time_range(timeRange)
    elif customTime and customTime.get("start") and customTime.get("end"):
        start_time = parser.parse(customTime["start"]).isoformat()
        end_time = parser.parse(customTime["end"]).isoformat()
    else:
        raise ValueError("Invalid timeRange or customTime")

    # 2. Truy vấn ElasticSearch để lấy cấu hình của window_name
    query = {
        "query": {
            "match": {
                "window_name": window_name
            }
        }
    }

    response = es.search(index="reference_window", body=query)
    hits = response.get("hits", {}).get("hits", [])
    if not hits:
        raise ValueError(f"No reference window found with name '{window_name}'")

    doc = hits[0]["_source"]
    classify_field = doc["classify_field"]
    target_field = doc["target_field"]
    start_day = doc["start_day"]
    end_day = doc["end_day"]
    start_day = datetime.strptime(start_day, "%d/%m/%Y").strftime("%Y-%m-%d")
    end_day = datetime.strptime(end_day, "%d/%m/%Y").strftime("%Y-%m-%d")
    # 3. Tạo index_classify và index_aggregation
    base_index = index
    index_classify = f"{base_index}_{start_day}_to_{end_day}_classify"
    index_aggregation = f"{base_index}_{start_day}_to_{end_day}_hourly_aggregation"
    key = ''.join(random.choices(string.ascii_lowercase + string.digits, k=16))

    # 4. Gọi hàm anomaly_determine
    result = anomaly_determine(
        index=base_index,
        field_classify=classify_field,
        target_field=target_field,
        index_classify=index_classify,
        index_aggregation=index_aggregation,
        start_time=start_time,
        end_time=end_time,
        refresh_key=key
    )

    return result




# def fetch_anomaly_level(refresh_key, window_name, hour, day, classify, levels):
#     # 1. Lấy thông tin từ reference_window
#     ref_query = {
#         "query": {
#             "match": {
#                 "window_name": window_name
#             }
#         }
#     }
#     ref_result = es.search(index="reference_window", body=ref_query, size=1)

#     if not ref_result["hits"]["hits"]:
#         return {"error": f"No reference window found with window_name={window_name}"}

#     ref_doc = ref_result["hits"]["hits"][0]["_source"]
#     classify_field = ref_doc.get("classify_field")
#     target_field = ref_doc.get("target_field")
#     index_name = ref_doc.get("index_name")
#     start_day = ref_doc.get("start_day")
#     end_day = ref_doc.get("end_day")

#     if not all([classify_field, target_field, index_name, start_day, end_day]):
#         return {"error": "Missing required fields in reference_window document"}

#     try:
#         start_iso = datetime.strptime(start_day, "%d/%m/%Y").isoformat()
#         end_iso = datetime.strptime(end_day, "%d/%m/%Y").isoformat()
#     except Exception as e:
#         return {"error": f"Invalid date format in start_day or end_day: {e}"}

#     # 2. Lấy dữ liệu từ index gốc
#     base_query = {
#         "query": {
#             "bool": {
#                 "filter": [
#                     {"range": {"@timestamp": {"gte": start_iso, "lte": end_iso}}}
#                 ]
#             }
#         },
#         "_source": [target_field]
#     }

#     if classify != "all":
#         base_query["query"]["bool"]["filter"].append({
#             "term": {classify_field: classify}
#         })

#     base_data = es.search(index=index_name, body=base_query, size=10000)
#     base_values = [
#         doc["_source"].get(target_field)
#         for doc in base_data["hits"]["hits"]
#         if target_field in doc["_source"]
#     ]

#     # 3. Lấy dữ liệu từ index anomaly
#     anomaly_index = f"{refresh_key}_anomaly"

#     anomaly_filters = [
#         {"terms": {"anomaly": levels}}
#     ]

#     if classify != "all":
#         anomaly_filters.append({
#             "term": {classify_field: classify}
#         })

#     # Thêm lọc theo ngày
#     if day and isinstance(day, list):
#         anomaly_filters.append({
#             "script": {
#                 "script": {
#                     "source": "doc['@timestamp'].value.toLocalDate().toString() in params.days",
#                     "params": {
#                         "days": day
#                     }
#                 }
#             }
#         })

#     # Thêm lọc theo giờ
#     if hour and isinstance(hour, list):
#         anomaly_filters.append({
#             "script": {
#                 "script": {
#                     "source": "doc['@timestamp'].value.getHour() in params.hours",
#                     "params": {
#                         "hours": hour
#                     }
#                 }
#             }
#         })

#     anomaly_query = {
#         "query": {
#             "bool": {
#                 "filter": anomaly_filters
#             }
#         },
#         "_source": [classify_field, target_field, "anomaly"]
#     }

#     anomaly_data = es.search(index=anomaly_index, body=anomaly_query, size=10000)
#     anomaly_hits = anomaly_data["hits"]["hits"]

#     anomaly_values = [
#         doc["_source"].get(target_field)
#         for doc in anomaly_hits
#         if target_field in doc["_source"]
#     ]

#     # 4. Phân phối theo classify_field
#     if classify == "all":
#         classify_counts = Counter()
#         for doc in anomaly_hits:
#             val = doc["_source"].get(classify_field)
#             if val:
#                 classify_counts[val] += 1

#         total_classify = sum(classify_counts.values())
#         distribution = [
#             {
#                 "value": key,
#                 "count": count,
#                 "percent": round(count * 100 / total_classify, 2) if total_classify > 0 else 0
#             }
#             for key, count in classify_counts.most_common()
#         ]
#     else:
#         count = len(anomaly_hits)
#         distribution = [{
#             "value": classify,
#             "count": count,
#             "percent": 100.0
#         }]
#         total_classify = count

#     # 5. Phân phối theo anomaly (log level)
#     log_level_counts = Counter()
#     for doc in anomaly_hits:
#         level = doc["_source"].get("anomaly")
#         if level is not None:
#             log_level_counts[level] += 1

#     total_levels = sum(log_level_counts.values())
#     log_level_distribution = [
#         {
#             "level": level,
#             "count": count,
#             "percent": round(count * 100 / total_levels, 2) if total_levels > 0 else 0
#         }
#         for level, count in log_level_counts.most_common()
#     ]

#     print("\n📊 Kết quả thống kê:")
#     print(f"- Tổng số bản ghi classify: {total_classify}")
#     print(f"- Trường phân loại (classify_field): {classify_field}")
#     print(f"- Trường giá trị mục tiêu (target_field): {target_field}")

#     print("\n🔹 Phân phối theo classify_field (tối đa 5 dòng):")
#     for entry in distribution[:5]:
#         print(f"  ▸ {entry['value']}: {entry['count']} logs ({entry['percent']}%)")

#     print("\n🔸 Phân phối theo anomaly level:")
#     for entry in log_level_distribution:
#         print(f"  ▸ Level {entry['level']}: {entry['count']} logs ({entry['percent']}%)")
#     print(f"\n🔍 Sample base values: {base_values[:5]}")
#     print(f"🔍 Sample anomaly values: {anomaly_values[:5]}")

#     # 6. Trả về kết quả
#     return {
#         "total": total_classify,
#         "classify_field": classify_field,
#         "target_field": target_field,
#         "distribution": distribution,
#         "log_level_distribution": log_level_distribution,
#         "base_values": base_values,
#         "anomaly_values": anomaly_values
#     }

def get_reference_window_info(window_name):
    ref_query = {
        "query": {
            "match": {
                "window_name": window_name
            }
        }
    }
    result = es.search(index="reference_window", body=ref_query, size=1)
    if not result["hits"]["hits"]:
        return None

    return result["hits"]["hits"][0]["_source"]

def get_log_level_distribution(refresh_key, classify_field, hour, day, classify):
    anomaly_index = f"{refresh_key}_anomaly"

    filters = []
    if classify != "all":
        filters.append({"term": {classify_field: classify}})
    
    if day != "all":
    
        if isinstance(day, str):
            day = [day]
        elif isinstance(day, datetime.date):  # nếu truyền vào là datetime.date
            day = [day.isoformat()]
        elif isinstance(day, list):
            day = [d.isoformat() if isinstance(d, datetime.date) else str(d) for d in day]

        filters.append({
            "script": {
                "script": {
                    "source": "params.days.contains(doc['@timestamp'].value.toLocalDate().toString())",
                    "lang": "painless",
                    "params": {
                        "days": day
                    }
                }
            }
        })


    if hour != "all":
        hour = [int(hour)]
        filters.append({
            "script": {
                "script": {
                    "source": "params.hours.contains(doc['@timestamp'].value.getHour())",
                    "lang": "painless",
                    "params": {
                        "hours": hour
                    }
                }
            }
        })

    query = {"query": {"bool": {"filter": filters}}}
    hits = list(scan(es, index=anomaly_index, query=query))

    log_level_counts = Counter(doc["_source"].get("anomaly") for doc in hits if doc["_source"].get("anomaly") is not None)
    total = sum(log_level_counts.values())

    distribution = [
        {
            "level": level,
            "count": count,
            "percent": round(count * 100 / total, 2) if total > 0 else 0
        }
        for level, count in log_level_counts.most_common()
    ]

    return distribution

def get_classify_distribution_and_anomaly_values(refresh_key, classify_field, target_field, hour, day, classify, levels):
    anomaly_index = f"{refresh_key}_anomaly"
    print("levels:", levels)
    filters = []

    if levels:
        filters.append({
            "terms": {
                "anomaly": levels
         }
        })

    if day != "all":
        if isinstance(day, str):
            day = [day]
        elif isinstance(day, datetime.date):  # nếu truyền vào là datetime.date
            day = [day.isoformat()]
        elif isinstance(day, list):
            day = [d.isoformat() if isinstance(d, datetime.date) else str(d) for d in day]

        filters.append({
            "script": {
                "script": {
                    "source": "params.days.contains(doc['@timestamp'].value.toLocalDate().toString())",
                    "lang": "painless",
                    "params": {
                        "days": day
                    }
                }
            }
        })


    if hour != "all":
        hour = [int(hour)]
        filters.append({
            "script": {
                "script": {
                    "source": "params.hours.contains(doc['@timestamp'].value.getHour())",
                    "lang": "painless",
                    "params": {
                        "hours": hour
                    }
                }
            }
        })

    query = {
        "query": {
            "bool": {
                "filter": filters
            }
        },
        "_source": [classify_field, target_field, "anomaly"]
    }

    hits = list(scan(es, index=anomaly_index, query=query))
    anomaly_values = [
        doc["_source"].get(target_field)
        for doc in hits
        if target_field in doc["_source"]
    ][:10000]  # max 10000

    
    classify_counts = Counter(doc["_source"].get(classify_field) for doc in hits if doc["_source"].get(classify_field))
    total = sum(classify_counts.values())
    distribution = [
        {
            "value": name,
            "count": count,
            "percent": round(count * 100 / total, 2) if total > 0 else 0
        }
        for name, count in classify_counts.most_common()
    ]
   
    return distribution, anomaly_values

def get_reference_values(index_name, target_field):
    query = {
        "query": {
            "match_all": {}
        },
        "_source": [target_field]
    }

    result = es.search(index=index_name, body=query, size=10000)
    values = [
        doc["_source"].get(target_field)
        for doc in result["hits"]["hits"]
        if target_field in doc["_source"]
    ]
    return values

def fetch_anomaly_level(refresh_key, window_name, hour, day, classify, levels):
    print(f"Fetching anomaly level for window: {window_name}, hour: {hour}, day: {day}, classify: {classify}, levels: {levels}")
    levels_list = [int(x) for x in levels.split(',')]
    ref_info = get_reference_window_info(window_name)
    if not ref_info:
        return {"error": f"No reference window found with window_name={window_name}"}

    classify_field = ref_info.get("classify_field")
    target_field = ref_info.get("target_field")
    index_name = ref_info.get("index_name")

    if not all([classify_field, target_field, index_name]):
        return {"error": "Missing required fields in reference_window"}

    log_level_distribution = get_log_level_distribution(refresh_key, classify_field, hour, day, classify)
    classify_distribution, anomaly_values = get_classify_distribution_and_anomaly_values(
        refresh_key, classify_field, target_field, hour, day, classify, levels_list
    )
    reference_values = get_reference_values(index_name, target_field)

    

    total = sum(entry["count"] for entry in classify_distribution)

    print(">>> Classify Field:", classify_field)
    print(">>> Target Field:", target_field)
    print(">>> Log Level Distribution (sample):", log_level_distribution[:3])
    print(">>> Classify Distribution (sample):", classify_distribution[:3])
    print(">>> Reference Values (sample):", reference_values[:3])
    print(">>> Anomaly Values (sample):", anomaly_values[:3])
    print(">>> Total Logs:", total)

    return {
        "total": total,
        "classify_field": classify_field,
        "target_field": target_field,
        "distribution": classify_distribution,
        "log_level_distribution": log_level_distribution,
        "base_values": reference_values,
        "anomaly_values": anomaly_values
    }


if __name__ == "__main__":
    threshold_1_determine(
        index="2_weeks_index",
        field_classify="methodCode",
        target_field="duration_from_message",
        start_date="2025-07-01",
        end_date="2025-07-14",
        window_name="version1",
        drain_use=0
        )

    # result = get_log_level_distribution(
    #     refresh_key="t1b0zo5mwrnc18m0",
    #     classify_field="methodCode",
    #     hour="16", 
    #     day="all",
    #     classify="all"
    # )
    # print("Log Level Distribution:", result)

    # result = get_classify_distribution_and_anomaly_values(
    #     refresh_key="jmzldjc8jec85t9i",
    #     classify_field="methodCode",
    #     target_field="duration_from_message",
    #     hour="all",
    #     day="all",
    #     classify="all",
    #     # levels=[1,2,3,4,5,6]
    #     levels =[6]
    # )

    # print("Classify Distribution:", result[0])
    # print("Anomaly Values:", result[1][:10])

    # result = fetch_anomaly_level(
    #     refresh_key="t1b0zo5mwrnc18m0",
    #     window_name="version1",
    #     hour="16",
    #     day="all",
    #     classify="all",
    #     levels="1,2,3,4,5,6"
    # )
    

    
    

