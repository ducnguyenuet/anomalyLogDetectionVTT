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

es = Elasticsearch("http://localhost:9200")
MAX_WORKERS = 64
MAX_RETRIES = 3

# # Đường dẫn tuyệt đối đến thư mục chứa file hiện tại
# TEMP_FILE_PATH = os.path.join(
#     r"E:\app\user\VDT-SE_P2\VlogDetection\Database", "value_temp_memory.json"
# )
BASE_TEMP_DIR = r"E:\app\user\VDT-SE_P2\VlogDetection\Database"

from collections import defaultdict
from datetime import datetime
from statistics import mean, stdev
from concurrent.futures import ThreadPoolExecutor, as_completed
import time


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
                        break
                    except Exception as e:
                        retries += 1
                        print(f"[!] Lỗi khi lấy log {value} | {hour}h, thử lại {retries}/{MAX_RETRIES}: {e}")
                        time.sleep(1)

                print(f" {value} | Giờ {hour}:00 - {hour+1}:00 | {len(logs)} logs")

                # Khởi tạo dict chứa dữ liệu theo ngày
                daily_stats = {
                    (datetime.strptime(start_date, "%Y-%m-%d") + timedelta(days=i)).strftime("%Y-%m-%d"): {
                        "score": 0,
                        "count": 0,
                        "values": []
                    }
                    for i in range(num_days)
                }

                raw_values = []

                # Duyệt logs 1 lần: thu thập giá trị cho threshold + daily stats
                for log in logs:
                    ts = log.get('@timestamp')
                    try:
                        date_str = datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S.%fZ").strftime("%Y-%m-%d")
                    except ValueError:
                        date_str = datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").strftime("%Y-%m-%d")

                    val = log.get(target_field, None)
                    if isinstance(val, (int, float)):
                        v_clamped = min(val, 10000)
                        raw_values.append(v_clamped)
                        if date_str in daily_stats:
                            daily_stats[date_str]["values"].append(v_clamped)

                # Tính threshold dựa trên trimmed values
                values_sorted = sorted(raw_values)
                n = len(values_sorted)
                start_idx = int(n * 0.1)
                end_idx = int(n * 0.9)
                trimmed_values = values_sorted[start_idx:end_idx]

                if len(trimmed_values) < 2:
                    m = 0
                    std = 0
                    threshold = 0
                else:
                    m = mean(trimmed_values)
                    std = stdev(trimmed_values)
                    threshold = m + 2 * std

                # Tính score & count cho từng ngày
                for day, stats in daily_stats.items():
                    stats["count"] = len(stats["values"])
                    if threshold > 0:
                        stats["score"] = sum(min(int(v / threshold), 6) for v in stats["values"])
                    else:
                        stats["score"] = 0

                # Tạo kết quả cho từng ngày
                daily_results = []
                for day, stats in daily_stats.items():
                    if len(stats["values"]) >= 2:
                        daily_m = mean(stats["values"])
                        daily_std = stdev(stats["values"])
                    elif len(stats["values"]) == 1:
                        daily_m = stats["values"][0]
                        daily_std = 0
                    else:
                        daily_m = 0
                        daily_std = 0

                    daily_results.append({
                        field_classify: value,
                        "date": day,
                        "start_hour": hour,
                        "end_hour": hour + 1 if hour < 23 else 0,
                        "mean": daily_m,
                        "std": daily_std,
                        "count": stats["count"],
                        "anomaly_score_hourly": stats["score"]
                    })

                return daily_results

            # Chạy đa luồng cho từng giờ
            with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                future_to_task = {executor.submit(process_task, task): task for task in tasks}
                try:
                    for future in as_completed(future_to_task):
                        task_result = future.result()
                        if task_result:
                            results_per_value.extend(task_result)
                            for r in task_result:
                                print(f"[✓] {r[field_classify]} | {r['date']} | {r['start_hour']:02d}:00 - {r['end_hour']:02d}:00 ")
                except KeyboardInterrupt:
                    print("\n⛔ Dừng theo yêu cầu người dùng.")
                    executor.shutdown(wait=False, cancel_futures=True)
                    raise

            all_result_docs.extend(results_per_value)
            print(all_result_docs[:1])  # Debug

        # Lưu vào Elasticsearch bằng bulk
        if all_result_docs:
            index_name = f"{window_name}_all_time"
            mapping = {
                "mappings": {
                    "properties": {
                        "date": {"type": "date", "format": "yyyy-MM-dd"},
                        "start_hour": {"type": "integer"},
                        "end_hour": {"type": "integer"},
                        "mean": {"type": "float"},
                        "std": {"type": "float"},
                        "count": {"type": "integer"},
                        "anomaly_score_hourly": {"type": "integer"},
                    }
                }
            }

            if not es.indices.exists(index=index_name):
                es.indices.create(index=index_name, body=mapping)

            actions = [
                {"_index": index_name, "_source": doc}
                for doc in all_result_docs
            ]
            bulk(es, actions)

            print(f"\n✅ Hoàn thành lưu {len(all_result_docs)} bản ghi vào index {index_name}")
        else:
            print("\n⚠️ Không có bản ghi nào được tạo.")
            
        date_list = generate_date_list(start_date,end_date)
        update_value_reference_window_index(index, field_classify, target_field, date_list)

        return {"status": "ok"}

    except KeyboardInterrupt:
        print("\n❌ Đã huỷ tiến trình theo yêu cầu người dùng.")
    except Exception as e:
        print(f"\n❌ Có lỗi xảy ra: {e}")
        
def generate_date_list(start_date: str, end_date: str) -> str:
    start = datetime.strptime(start_date, "%Y-%m-%d")
    end = datetime.strptime(end_date, "%Y-%m-%d")
    
    date_list = []
    current = start
    while current <= end:
        date_list.append(current.strftime("%Y-%m-%d"))
        current += timedelta(days=1)
    
    return ", ".join(date_list)


def update_value_reference_window_index(
    index_name: str,
    classify_field: str,
    target_field: str,
    date_list: str
):
    index = "detect_anomaly_value_by_classification_and_seasonality"

    # Mapping cho index
    mapping = {
        "mappings": {
            "properties": {
                "window_name": {"type": "keyword"},
                "index_name": {"type": "keyword"},
                "classify_field": {"type": "keyword"},
                "target_field": {"type": "keyword"},
                "date_list": {"type": "keyword"}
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
                {"term": {"classify_field": classify_field}},
                {"term": {"target_field": target_field}}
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

    # Tạo document mới
    doc = {
        "window_name": window_name,
        "index_name": index_name,
        "classify_field": classify_field,
        "target_field": target_field,
        "date_list": date_list
    }

    # Gửi document lên index
    es.index(index=index, document=doc)
    
    
def get_value_window_name(
    index_name: str,
    classify_field: str,
    target_field: str,
) -> str | None:
    index = "detect_anomaly_value_by_classification_and_seasonality"

    # Kiểm tra index có tồn tại không
    if not es.indices.exists(index=index):
        return None

    # Truy vấn document với các trường đã cho
    query = {
        "bool": {
            "must": [
                {"term": {"index_name": index_name}},
                {"term": {"classify_field": classify_field}},
                {"term": {"target_field": target_field}}
            ]
        }
    }

    result = es.search(index=index, query=query, size=1)

    hits = result.get("hits", {}).get("hits", [])
    if hits:
        return hits[0]["_source"].get("window_name")

    return None



def get_info_from_window(window_name, date_list, classify_field):
    index_name = f"{window_name}_all_time"
    today_str = datetime.now().strftime("%Y-%m-%d")
    today_str = "2025-07-14"
    save_index = f"{window_name}_{today_str}"

    # Mapping cho index
    mapping = {
        "mappings": {
            "properties": {
                classify_field: {"type": "keyword"},
                "start_hour": {"type": "integer"},
                "mean_count": {"type": "float"},
                "anomaly_per_log": {"type": "float"},
                "value_mean": {"type": "float"},
                "std_mean": {"type": "float"},
                "threshold": {"type": "float"},
                "threshold_global": {"type": "float"},
                "anomaly_per_log_global": {"type": "float"},
                "mean_count_global": {"type": "float"},
                "value_mean_global": {"type": "float"},
                "date": {"type": "date", "format": "yyyy-MM-dd"}
            }
        }
    }

    # Tạo index nếu chưa có
    if not es.indices.exists(index=save_index):
        es.indices.create(index=save_index, body=mapping)

    # 1. Lấy danh sách unique value của classify_field
    unique_values = get_unique_values_from_classify(index_name, classify_field, date_list)

    bulk_body = []

    # 2. Lặp qua từng unique_value
    for uv in unique_values:
        date_filters = [{"range": {"date": {"gte": str(day), "lte": str(day)}}} for day in date_list]

        query = {
            "size": 10000,
            "query": {
                "bool": {
                    "must": [{"term": {f"{classify_field}.keyword": uv}}],
                    "should": date_filters,
                    "minimum_should_match": 1
                }
            }
        }

        response = es.search(index=index_name, body=query)
        hits = response["hits"]["hits"]

        hours_data = defaultdict(lambda: {
            "counts": [],
            "anomaly_sum": 0,
            "count_sum": 0,
            "mean_weighted_sum": 0,
            "std_weighted_sum": 0
        })

        for h in hits:
            src = h["_source"]
            hour = src.get("start_hour")
            count = src.get("count", 0)
            anomaly_score = src.get("anomaly_score_hourly", 0)
            mean_val = src.get("mean", 0)
            std_val = src.get("std", 0)

            if count > 0:
                hours_data[hour]["counts"].append(count)

            hours_data[hour]["anomaly_sum"] += anomaly_score
            hours_data[hour]["count_sum"] += count
            hours_data[hour]["mean_weighted_sum"] += mean_val * count
            hours_data[hour]["std_weighted_sum"] += std_val * count

        threshold_sum = 0
        anomaly_sum_global = 0
        mean_count_weighted_sum = 0
        value_mean_weighted_sum = 0
        count_sum_global = 0

        start_bulk_len = len(bulk_body)  # Đánh dấu vị trí bắt đầu cho uv này

        for hour in range(24):
            data = hours_data[hour]
            mean_count = sum(data["counts"]) / len(data["counts"]) if data["counts"] else 0
            anomaly_per_log = (data["anomaly_sum"] / data["count_sum"]) if data["count_sum"] > 0 else 0
            if data["count_sum"] > 0:
                value_mean = data["mean_weighted_sum"] / data["count_sum"]
                std_mean = data["std_weighted_sum"] / data["count_sum"]
            else:
                value_mean = 0
                std_mean = 0
            threshold = value_mean + 2 * std_mean

            # Tính cho global
            threshold_sum += threshold * data["count_sum"]
            anomaly_sum_global += data["anomaly_sum"]
            mean_count_weighted_sum += mean_count * data["count_sum"]
            value_mean_weighted_sum += value_mean * data["count_sum"]
            count_sum_global += data["count_sum"]

            bulk_body.append({"index": {"_index": save_index}})
            bulk_body.append({
                classify_field: uv,
                "start_hour": hour,
                "mean_count": mean_count,
                "anomaly_per_log": anomaly_per_log,
                "value_mean": value_mean,
                "std_mean": std_mean,
                "threshold": threshold,
                "threshold_global": 0,
                "anomaly_per_log_global": 0,
                "mean_count_global": 0,
                "value_mean_global": 0,
                "date": today_str
            })

        # Tính global
        threshold_global = (threshold_sum / count_sum_global) if count_sum_global > 0 else 0
        anomaly_per_log_global = (anomaly_sum_global / count_sum_global) if count_sum_global > 0 else 0
        mean_count_global = (mean_count_weighted_sum / count_sum_global) if count_sum_global > 0 else 0
        value_mean_global = (value_mean_weighted_sum / count_sum_global) if count_sum_global > 0 else 0

        # Update các giá trị global cho 24 document vừa thêm
        for doc in bulk_body[start_bulk_len+1::2]:
            doc["threshold_global"] = threshold_global
            doc["anomaly_per_log_global"] = anomaly_per_log_global
            doc["mean_count_global"] = mean_count_global
            doc["value_mean_global"] = value_mean_global

    if bulk_body:
        es.bulk(index=save_index, body=bulk_body)

    return "ok"




def anomaly_detech_realtime_fake_time(window_name, index, classify_field, target_field, window_size):
    # Thời gian bắt đầu giả lập: 00:00 ngày 14/07/2025
    current_time = datetime(2025, 7, 14, 0, 0, 0)

    current_day = current_time.strftime("%Y-%m-%d")
    current_hour = current_time.hour
    reference_window_index = f"{window_name}_{current_day}"

    index_anomaly = f"{window_name}_anomaly_log_test"

    if not es.indices.exists(index=index_anomaly):
        es.indices.create(index=index_anomaly)
        print(f"[✅] Đã tạo index mới: {index_anomaly}")

    reference_data = get_reference_data(reference_window_index, classify_field, current_hour)

    table_data = defaultdict(lambda: {
        "timestamp": None,
        "classify_field": None,
        "count": 0,
        "value_mean": 0,
        "values": [],
        "std": 0,
        "anomaly_score": 0,
        "anomaly_score_per_log": 0,
        "log_level": {i: 0 for i in range(7)}
    })

    last_end_time = current_time

    while True:
        now = current_time  # dùng thời gian giả lập

        # Ngày mới
        if now.strftime("%Y-%m-%d") != current_day:
            current_day = now.strftime("%Y-%m-%d")
            date_list = get_max_window_nearest_date(window_name, current_day, window_size, "Detect Anomaly Value by Classification and Seasonality")
            get_info_from_window(window_name, date_list, classify_field)
            reference_data = get_reference_data(f"{window_name}_{current_day}", classify_field, current_hour)

        # Giờ mới
        if now.hour != current_hour:
            save_hourly_summary(table_data, window_name, current_day, current_hour, classify_field, target_field)
            clear_temp_table_data(window_name)
            table_data.clear()
            current_hour = now.hour
            reference_data = get_reference_data(f"{window_name}_{current_day}", classify_field, current_hour)

        # Lấy log từ thời điểm kết thúc lần trước đến hiện tại
        start_time = last_end_time.strftime("%Y-%m-%dT%H:%M:%S")
        last_end_time = now
        end_time = last_end_time.strftime("%Y-%m-%dT%H:%M:%S")

        logs = get_logs(index, start_time, end_time)
        anomaly_buffer = []

        for log in logs:
            uv = log.get(classify_field)
            val = min(10000, log.get(target_field, 0))

            table_data[uv]["timestamp"] = now
            table_data[uv]["classify_field"] = uv
            table_data[uv]["count"] += 1
            table_data[uv]["values"].append(val)
            table_data[uv]["value_mean"] = np.mean(table_data[uv]["values"])
            table_data[uv]["std"] = np.std(table_data[uv]["values"])

            ref = reference_data.get(uv, {})
            ref_mean_count = ref.get("mean_count", 1)

            if ref_mean_count > 5:
                ref_value_mean = ref.get("value_mean", 1)
                ref_threshold = ref.get("threshold", float('inf'))
                ref_anomaly_per_log = ref.get("anomaly_per_log", 0)

                table_data[uv]["%count_go_up"] = table_data[uv]["count"] / ref_mean_count * 100 - 100
                table_data[uv]["%value_mean_go_up"] = (
                    table_data[uv]["value_mean"] / ref_value_mean * 100 - 100 if ref_value_mean != 0 else 0
                )

                if ref_threshold > 0:
                    score = int(min(max(val / ref_threshold, 0), 6)) if val > ref_threshold else 0
                else:
                    score = 0

                table_data[uv]["anomaly_score"] += score
                table_data[uv]["log_level"][score] += 1

                r = table_data[uv]["count"] / ref_mean_count
                anomaly_score_per_log_now = table_data[uv]["anomaly_score"] / table_data[uv]["count"]
                table_data[uv]["anomaly_score_per_log"] = (
                    (anomaly_score_per_log_now - ref_anomaly_per_log) * min(r, 1) + ref_anomaly_per_log
                )

                table_data[uv]["%anomaly_per_log_go_up"] = (
                    table_data[uv]["anomaly_score_per_log"] / ref_anomaly_per_log * 100 - 100
                ) if ref_anomaly_per_log != 0 else 0

            else:
                table_data[uv]["anomaly_score"] = 0
                table_data[uv]["anomaly_score_per_log"] = 0
                table_data[uv]["%anomaly_per_log_go_up"] = 0
                table_data[uv]["%count_go_up"] = table_data[uv]["count"] / ref_mean_count * 100 - 100 if ref_mean_count != 0 else 0
                table_data[uv]["%value_mean_go_up"] = (
                    table_data[uv]["value_mean"] / ref_value_mean * 100 - 100 if ref_value_mean != 0 else 0
                )
                score = 0
                table_data[uv]["anomaly_score"] += score
                table_data[uv]["log_level"][score] += 1

            if score > 0:
                log["anomaly"] = score
                anomaly_buffer.append({
                    "_index": f"{window_name}_anomaly_log",
                    "_source": log
                })

        save_temp_table_data(table_data, window_name)

        if anomaly_buffer:
            bulk(es, anomaly_buffer)

        # Giả lập trôi thời gian: cộng thêm 1 phút
        current_time += timedelta(minutes=1)
        time.sleep(30)  # ngủ 0.1 giây để test nhanh hơn (thay vì 60s)

def anomaly_detect_test(window_name, index, classify_field, target_field, start_time_str, minute):
    
    # Parse thời gian đầu vào
    start_time = datetime.strptime(start_time_str, "%Y-%m-%dT%H:%M:%S")
    end_time = start_time + timedelta(minutes=minute)

    current_day = start_time.strftime("%Y-%m-%d")
    current_hour = start_time.hour
    reference_window_index = f"{window_name}_{current_day}"
    index_anomaly = f"{window_name}_anomaly_log_test"

    # Tạo index anomaly nếu chưa tồn tại
    if not es.indices.exists(index=index_anomaly):
        es.indices.create(index=index_anomaly)
        print(f"[✅] Đã tạo index mới: {index_anomaly}")

    # Lấy reference data
    reference_data = get_reference_data(reference_window_index, classify_field, current_hour)

    # Dữ liệu phân tích
    table_data = defaultdict(lambda: {
        "timestamp": None,
        "classify_field": None,
        "count": 0,
        "value_mean": 0,
        "values": [],
        "std": 0,
        "anomaly_score": 0,
        "anomaly_score_per_log": 0,
        "log_level": {i: 0 for i in range(7)}
    })

    # Lấy log một lần duy nhất
    logs = get_logs(index, start_time.strftime("%Y-%m-%dT%H:%M:%S"), end_time.strftime("%Y-%m-%dT%H:%M:%S"))
    anomaly_buffer = []

    for log in logs:
        uv = log.get(classify_field)
        val = min(10000, log.get(target_field, 0))

        table_data[uv]["timestamp"] = start_time
        table_data[uv]["classify_field"] = uv
        table_data[uv]["count"] += 1
        table_data[uv]["values"].append(val)
        table_data[uv]["value_mean"] = np.mean(table_data[uv]["values"])
        table_data[uv]["std"] = np.std(table_data[uv]["values"])

        ref = reference_data.get(uv, {})
        ref_mean_count = ref.get("mean_count", 1)

        if ref_mean_count > 5:
            ref_value_mean = ref.get("value_mean", 1)
            ref_threshold = ref.get("threshold", float('inf'))
            ref_anomaly_per_log = ref.get("anomaly_per_log", 0)

            table_data[uv]["%count_go_up"] = table_data[uv]["count"] / ref_mean_count*100-100
            table_data[uv]["%value_mean_go_up"] = (
                table_data[uv]["value_mean"] / ref_value_mean*100-100 if ref_value_mean != 0 else 0
            )

            if ref_threshold > 0:
                score = int(min(max(val / ref_threshold, 0), 6)) if val > ref_threshold else 0
            else:
                score = 0

            table_data[uv]["anomaly_score"] += score
            table_data[uv]["log_level"][score] += 1

            r = table_data[uv]["count"] / ref_mean_count
            anomaly_score_per_log_now = table_data[uv]["anomaly_score"] / table_data[uv]["count"]
            table_data[uv]["anomaly_score_per_log"] = min((
                    (anomaly_score_per_log_now - ref_anomaly_per_log) * min(r, 1) + ref_anomaly_per_log
                ), anomaly_score_per_log_now)

            table_data[uv]["%anomaly_per_log_go_up"] = (
                table_data[uv]["anomaly_score_per_log"] / ref_anomaly_per_log*100-100
            ) if ref_anomaly_per_log != 0 else 0

        else:
            table_data[uv]["anomaly_score"] = 0
            table_data[uv]["anomaly_score_per_log"] = 0
            table_data[uv]["%anomaly_per_log_go_up"] = 0
            table_data[uv]["%count_go_up"] = table_data[uv]["count"] / ref_mean_count*100-100 if ref_mean_count != 0 else 0
            table_data[uv]["%value_mean_go_up"] = (
                table_data[uv]["value_mean"] / ref_value_mean*100-100 if ref_value_mean != 0 else 0
            )
            score = 0
            
            
            
        if score > 0:
            log["anomaly"] = score
            anomaly_buffer.append({
                "_index": index_anomaly,
                "_source": log
            })

    # print(table_data)
    save_temp_table_data(table_data, window_name)
    
    # Lưu log anomaly
    if anomaly_buffer:
        bulk(es, anomaly_buffer)

    # Xuất CSV
    # filename = f"table_data_{start_time.strftime('%Y%m%d_%H%M%S')}_to_{end_time.strftime('%H%M%S')}.csv"
    # with open(filename, "w", newline="", encoding="utf-8") as f:
    #     writer = csv.writer(f)
    #     all_keys = list(table_data[next(iter(table_data))].keys()) if table_data else []
    #     writer.writerow(["uv"] + all_keys)
    #     for uv, data in table_data.items():
    #         row = [uv] + [
    #             data[k] if not isinstance(data[k], dict) else str(data[k])
    #             for k in all_keys
    #         ]
    #         writer.writerow(row)

    # print(f"[💾] Đã lưu {filename}")


# def anomaly_detech_realtime(window_name, index, classify_field, target_field, window_size):
#     current_day = datetime.now().strftime("%Y-%m-%d")
#     current_hour = datetime.now().hour
#     reference_window_index = f"{window_name}_{current_day}"

#     index_anomaly = f"{window_name}_anomaly_log"

#     if not es.indices.exists(index=index_anomaly):
#         es.indices.create(index=index_anomaly)
#         print(f"[✅] Đã tạo index mới: {index_anomaly}")

#     reference_data = get_reference_data(reference_window_index, classify_field, current_hour)

#     table_data = defaultdict(lambda: {
#         "timestamp": None,
#         "classify_field": None,
#         "count": 0,
#         "value_mean": 0,
#         "values": [],
#         "std": 0,
#         "anomaly_score": 0,
#         "anomaly_score_per_log": 0,
#         "log_level": {i: 0 for i in range(7)}
#     })

#     last_end_time = datetime.now()

#     while True:
#         now = datetime.now()

#         # Ngày mới
#         if now.strftime("%Y-%m-%d") != current_day:
#             current_day = now.strftime("%Y-%m-%d")
#             date_list = get_max_window_nearest_date(window_name, current_day, window_size, "Detect Anomaly Value by Classification and Seasonality")
#             get_info_from_window(window_name, date_list, classify_field)
#             reference_data = get_reference_data(f"{window_name}_{current_day}", classify_field, current_hour)

#         # Giờ mới
#         if now.hour != current_hour:
#             save_hourly_summary(table_data, window_name, current_day, current_hour, classify_field, target_field)
#             clear_temp_table_data(window_name)
#             table_data.clear()
#             current_hour = now.hour
#             reference_data = get_reference_data(f"{window_name}_{current_day}", classify_field, current_hour)

#         # Bắt đầu lấy log từ thời điểm kết thúc lần trước
#         start_time = last_end_time.strftime("%Y-%m-%dT%H:%M:%S")
#         last_end_time = datetime.now()
#         end_time = last_end_time.strftime("%Y-%m-%dT%H:%M:%S")

#         logs = get_logs(index, start_time, end_time)
#         anomaly_buffer = []

#         for log in logs:
#             uv = log.get(classify_field)
#             val = min(10000, log.get(target_field, 0))

#             table_data[uv]["timestamp"] = now
#             #  table_data[uv]["timestamp"] = log.get('timestamp')
#             table_data[uv]["classify_field"] = uv
#             table_data[uv]["count"] += 1
#             table_data[uv]["values"].append(val)
#             table_data[uv]["value_mean"] = np.mean(table_data[uv]["values"])
#             table_data[uv]["std"] = np.std(table_data[uv]["values"])

#             ref = reference_data.get(uv, {})
#             ref_mean_count = ref.get("mean_count", 1)

#             if ref_mean_count > 5:
#                 ref_value_mean = ref.get("value_mean", 1)
#                 ref_threshold = ref.get("threshold", float('inf'))
#                 ref_anomaly_per_log = ref.get("anomaly_per_log", 0)

#                 table_data[uv]["%count_go_up"] = table_data[uv]["count"] / ref_mean_count*100-100
#                 table_data[uv]["%value_mean_go_up"] = (
#                     table_data[uv]["value_mean"] / ref_value_mean*100-100 if ref_value_mean != 0 else 0
#                 )

#                 if ref_threshold > 0:
#                     score = int(min(max(val / ref_threshold, 0), 6)) if val > ref_threshold else 0
#                 else:
#                     score = 0

#                 table_data[uv]["anomaly_score"] += score
#                 table_data[uv]["log_level"][score] += 1

#                 r = table_data[uv]["count"] / ref_mean_count
#                 anomaly_score_per_log_now = table_data[uv]["anomaly_score"] / table_data[uv]["count"]
#                 table_data[uv]["anomaly_score_per_log"] = min((
#                     (anomaly_score_per_log_now - ref_anomaly_per_log) * min(r, 1) + ref_anomaly_per_log
#                 ), anomaly_score_per_log_now)

#                 table_data[uv]["%anomaly_per_log_go_up"] = (
#                     table_data[uv]["anomaly_score_per_log"] / ref_anomaly_per_log*100 -100 
#                 ) if ref_anomaly_per_log != 0 else 0

#             else:
#                 # Nếu global count < 5 → đặt các giá trị anomaly về 0
#                 table_data[uv]["anomaly_score"] = 0
#                 table_data[uv]["anomaly_score_per_log"] = 0
#                 table_data[uv]["%anomaly_per_log_go_up"] = 0
#                 table_data[uv]["%count_go_up"] = table_data[uv]["count"] / ref_mean_count*100-100 if ref_mean_count != 0 else 0
#                 table_data[uv]["%value_mean_go_up"] = (
#                     table_data[uv]["value_mean"] / ref_value_mean*100-100 if ref_value_mean != 0 else 0
#                 )
#                 score = 0
#                 table_data[uv]["anomaly_score"] += score
#                 table_data[uv]["log_level"][score] += 1
                
#             if score > 0:
#                 log["anomaly"] = score
#                 anomaly_buffer.append({
#                     "_index": f"{window_name}_anomaly_log",
#                     "_source": log
#                 })

#         save_temp_table_data(table_data, window_name)
#         # Gửi log bất thường một lần sau mỗi vòng
#         if anomaly_buffer:
#             bulk(es, anomaly_buffer)

#         # Đợi đến phút tiếp theo
#         time.sleep(60)

def anomaly_detech_realtime(window_name, index, classify_field, target_field, window_size, stop):
    current_day = datetime.now().strftime("%Y-%m-%d")
    current_hour = datetime.now().hour
    reference_window_index = f"{window_name}_{current_day}"
    
    last_alert_minute = -1  # lần cuối alert, ban đầu -1
    alert_points = [15, 30, 45]

    index_anomaly = f"{window_name}_anomaly_log"

    if not es.indices.exists(index=index_anomaly):
        es.indices.create(index=index_anomaly)
        print(f"[✅] Đã tạo index mới: {index_anomaly}")

    reference_data = get_reference_data(reference_window_index, classify_field, current_hour)

    table_data = defaultdict(lambda: {
        "timestamp": None,
        "classify_field": None,
        "count": 0,
        "value_mean": 0,
        "values": [],
        "std": 0,
        "anomaly_score": 0,
        "anomaly_score_per_log": 0,
        "log_level": {i: 0 for i in range(7)}
    })

    last_end_time = datetime.now()

    while True:
        now = datetime.now()

        # Ngày mới
        if now.strftime("%Y-%m-%d") != current_day:
            current_day = now.strftime("%Y-%m-%d")
            date_list = get_max_window_nearest_date(window_name, current_day, window_size, "Detect Anomaly Value by Classification and Seasonality")
            get_info_from_window(window_name, date_list, classify_field)
            reference_data = get_reference_data(f"{window_name}_{current_day}", classify_field, current_hour)

        # Giờ mới
        if now.hour != current_hour:
            # 🔔 Cảnh báo ngay trước khi reset table_data
            send_time = datetime.now()
            send_alert(table_data, send_time, window_name, target_field)
            last_alert_minute = -1  # reset lần cuối alert
            save_hourly_summary(table_data, window_name, current_day, current_hour, classify_field, target_field)
            clear_temp_table_data(window_name)
            table_data.clear()
            current_hour = now.hour
            reference_data = get_reference_data(f"{window_name}_{current_day}", classify_field, current_hour)

        # Bắt đầu lấy log từ thời điểm kết thúc lần trước
        start_time = last_end_time.strftime("%Y-%m-%dT%H:%M:%S")
        last_end_time = datetime.now()
        end_time = last_end_time.strftime("%Y-%m-%dT%H:%M:%S")

        logs = get_logs(index, start_time, end_time)
        anomaly_buffer = []

        for log in logs:
            uv = log.get(classify_field)
            val = min(10000, log.get(target_field, 0))

            table_data[uv]["timestamp"] = now
            table_data[uv]["classify_field"] = uv
            table_data[uv]["count"] += 1
            table_data[uv]["values"].append(val)
            table_data[uv]["value_mean"] = np.mean(table_data[uv]["values"])
            table_data[uv]["std"] = np.std(table_data[uv]["values"])

            ref = reference_data.get(uv, {})
            ref_mean_count = ref.get("mean_count", 1)

            if ref_mean_count > 5:
                ref_value_mean = ref.get("value_mean", 1)
                ref_threshold = ref.get("threshold", float('inf'))
                ref_anomaly_per_log = ref.get("anomaly_per_log", 0)

                table_data[uv]["%count_go_up"] = table_data[uv]["count"] / ref_mean_count*100-100
                table_data[uv]["%value_mean_go_up"] = (
                    table_data[uv]["value_mean"] / ref_value_mean*100-100 if ref_value_mean != 0 else 0
                )

                if ref_threshold > 0:
                    score = int(min(max(val / ref_threshold, 0), 6)) if val > ref_threshold else 0
                else:
                    score = 0

                table_data[uv]["anomaly_score"] += score
                table_data[uv]["log_level"][score] += 1

                r = table_data[uv]["count"] / ref_mean_count
                anomaly_score_per_log_now = table_data[uv]["anomaly_score"] / table_data[uv]["count"]
                table_data[uv]["anomaly_score_per_log"] = min((
                    (anomaly_score_per_log_now - ref_anomaly_per_log) * min(r, 1) + ref_anomaly_per_log
                ), anomaly_score_per_log_now)

                table_data[uv]["%anomaly_per_log_go_up"] = (
                    table_data[uv]["anomaly_score_per_log"] / ref_anomaly_per_log*100 -100 
                ) if ref_anomaly_per_log != 0 else 0

            else:
                # Nếu global count < 5 → đặt các giá trị anomaly về 0
                table_data[uv]["anomaly_score"] = 0
                table_data[uv]["anomaly_score_per_log"] = 0
                table_data[uv]["%anomaly_per_log_go_up"] = 0
                table_data[uv]["%count_go_up"] = table_data[uv]["count"] / ref_mean_count*100-100 if ref_mean_count != 0 else 0
                table_data[uv]["%value_mean_go_up"] = (
                    table_data[uv]["value_mean"] / ref_value_mean*100-100 if ref_value_mean != 0 else 0
                )
                score = 0
                table_data[uv]["anomaly_score"] += score
                table_data[uv]["log_level"][score] += 1
                
            if score > 0:
                log["anomaly"] = score
                anomaly_buffer.append({
                    "_index": f"{window_name}_anomaly_log",
                    "_source": log
                })

        save_temp_table_data(table_data, window_name)
        # Gửi log bất thường một lần sau mỗi vòng
        if anomaly_buffer:
            bulk(es, anomaly_buffer)

        # 🔔 Gọi cảnh báo ở mốc 15, 30, 45 phút
        for ap in alert_points:
        # nếu từ last_alert_minute < ap <= current_minute (cùng 1 giờ)
        # hoặc nhảy sang giờ mới thì reset
            if last_alert_minute < ap <= current_minute:
                send_time = datetime.now()
                send_alert(table_data, send_time, window_name, target_field)
                print(f"[🔔] Cảnh báo mốc {ap} phút lúc {now}")
                last_alert_minute = ap

        # Đợi đến phút tiếp theo
        next_minute = (datetime.datetime.now().replace(second=0, microsecond=0) 
                   + datetime.timedelta(minutes=1))
        sleep_time = (next_minute - datetime.datetime.now()).total_seconds()
        time.sleep(max(0, sleep_time))
        if stop():
            print(f"[STOP] Realtime detection stopped for window: {window_name}")
            break
        
def send_alert(table_data, send_time, window_name, target_field):

    alerts = []
    file_path = f"{window_name}_alert.json"

    # Các hằng số
    a, b, c = 4, 5, 0.05

    for uv, row in table_data.items():
        count = row.get("count", 0)
        value_mean = row.get("value_mean", 0)
        anomaly_score = row.get("anomaly_score", 0)
        anomaly_score_per_log = row.get("anomaly_score_per_log", 0)
        anomaly_per_log_go_up = row.get("%anomaly_per_log_go_up", -100)
        count_go_up = row.get("%count_go_up", -100)

        # --- Điều kiện cần ---
        if count > 10 and count_go_up > -60 and anomaly_score > 10:
            alert_record = row.copy()
            alert_record["alert_time"] = send_time.strftime("%Y-%m-%d %H:%M:%S")

            # --- Điều kiện đủ ---
            if count > 100 and value_mean > 1000:
                alert_record["alert_message"] = (
                    f"{row['classify_field']} có giá trị trung bình của {target_field} "
                    f"đang ở mức đáng báo động là {value_mean:.2f}"
                )
                alerts.append(alert_record)

            elif anomaly_per_log_go_up > 20:
                alert_record["alert_message"] = (
                    f"Tỷ lệ bất thường của {target_field} trên log của {row['classify_field']} "
                    f"đã tăng lên đột biến {anomaly_per_log_go_up:.2f}%"
                )
                alerts.append(alert_record)

            elif anomaly_score_per_log > a / (count + b) + c:
                alert_record["alert_message"] = (
                    f"Tỷ lệ bất thường của {target_field} trên log của {row['classify_field']} "
                    f"đang ở mức đáng báo động: {anomaly_score} bất thường trên {count} log"
                )
                alerts.append(alert_record)

    # Nếu đã có alert thì ghi ra file
    if alerts:
        os.makedirs(os.path.dirname(file_path), exist_ok=True) if "/" in file_path else None

        # Nếu file đã tồn tại thì append
        if os.path.exists(file_path):
            with open(file_path, "r", encoding="utf-8") as f:
                try:
                    existing = json.load(f)
                except json.JSONDecodeError:
                    existing = []
        else:
            existing = []

        existing.extend(alerts)

        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(existing, f, ensure_ascii=False, indent=4, default=str)

        print(f"[🔔] Đã ghi {len(alerts)} alert vào {file_path}")


def get_reference_data(reference_index, classify_field, hour):
    query = {
        "query": {
            "bool": {
                "must": [
                    {"term": {"start_hour": hour}}
                ]
            }
        }
    }
    
    scroll_time = "2m"  # giữ kết quả trong 2 phút
    ref_data = {}
    
    # Bước 1: truy vấn đầu tiên với scroll
    res = es.search(index=reference_index, body=query, scroll=scroll_time, size=1000)
    scroll_id = res["_scroll_id"]

    while True:
        hits = res["hits"]["hits"]
        if not hits:
            break

        for hit in hits:
            src = hit["_source"]
            ref_data[src[classify_field]] = src

        # Bước 2: lấy trang tiếp theo
        res = es.scroll(scroll_id=scroll_id, scroll=scroll_time)
        scroll_id = res["_scroll_id"]

    # Xóa scroll khi xong
    es.clear_scroll(scroll_id=scroll_id)
    return ref_data


def save_hourly_summary(table_data, window_name, date_str, hour, classify_field, target_field):
    index_name = f"{window_name}_classify"
    for uv, data in table_data.items():
        doc = {
            "date": date_str,
            "start_hour": hour,
            "end_hour": hour + 1,
            "anomaly_score_hourly": data["anomaly_score"],
            "count": data["count"],
            classify_field: uv,
            "mean": data["value_mean"],
            "std": data["std"]
        }
        es.index(index=index_name, body=doc)

def get_max_window_nearest_date(window_name, date_str, window_size, strategy_index):
    # 1. Truy vấn doc trong reference_window
    query = {
        "query": {
            "term": {
                "window_name": window_name  # keyword rồi nên không cần .keyword
            }
        }
    }
    res = es.search(index=strategy_index, body=query, size=1)

    if not res["hits"]["hits"]:
        raise ValueError(f"Không tìm thấy window_name '{window_name}' trong index reference_window")

    src = res["hits"]["hits"][0]["_source"]
    date_list_str = src.get("date_list", "")

    # 2. Parse date_list string -> list datetime.date, sort tăng dần
    date_list = sorted([
        datetime.strptime(d.strip(), "%Y-%m-%d").date()
        for d in date_list_str.split(",") if d.strip()
    ])

    # 3. Chuyển date_str -> datetime.date
    target_date = datetime.strptime(date_str, "%Y-%m-%d").date()

    # 4. Lọc ngày <= target_date
    past_dates = [d for d in date_list if d <= target_date]
    if not past_dates:
        raise ValueError("Không có ngày nào trong date_list <= date nhập vào")

    # 5. Lấy max window_size ngày gần nhất
    nearest_dates = past_dates[-window_size:]

    # 6. Trả về
    return nearest_dates


def get_temp_file_path(window_name: str) -> str:
    """Tạo đường dẫn file temp dựa trên window_name"""
    file_name = f"{window_name}temp_memory.json"
    return os.path.join(BASE_TEMP_DIR, file_name)


def save_temp_table_data(table_data, window_name: str):
    """Lưu dữ liệu bảng vào file {window_name}temp_memory.json"""
    file_path = get_temp_file_path(window_name)
    os.makedirs(os.path.dirname(file_path), exist_ok=True)
    with open(file_path, "w", encoding="utf-8") as f:
        json.dump(table_data, f, default=str, ensure_ascii=False, indent=4)


def clear_temp_table_data(window_name: str):
    """Xóa dữ liệu file {window_name}temp_memory.json nếu tồn tại"""
    file_path = get_temp_file_path(window_name)
    if os.path.exists(file_path):
        os.remove(file_path)

def get_value_stimulate_sample(strategy, index, window_name, window_size, field_value, levels):
    # 1. Lấy doc để biết classify_field và target_field
    print(strategy)
    print(window_name)
    doc = get_doc_by_window_name(strategy, window_name)
    if not doc:
        print("⚠️ Không tìm thấy document mô tả window.")
        return [], []

    classify_field = doc.get("classify_field")
    target_field = doc.get("target_field")
    if not classify_field or not target_field:
        print("⚠️ Document không có đầy đủ thông tin.")
        return [], []

    # 2. Index anomaly log
    anomaly_index = f"{window_name}_anomaly_log"
    anomaly_index = "version5_anomaly_log_test"

    # Lấy khoảng thời gian giờ hiện tại
    now = datetime.now()
    now = datetime(2025, 7, 14, 0, 30)
    start_hour = now.replace(minute=0, second=0, microsecond=0)
    end_time = now

    # Query anomaly log
    anomaly_query = {
        "query": {
            "bool": {
                "must": [
                    {"term": {f"{classify_field}.keyword": field_value}},
                    {"terms": {"anomaly": levels}},
                    {"range": {
                        "timestamp": {
                            "gte": start_hour.isoformat(),
                            "lte": end_time.isoformat()
                        }
                    }}
                ]
            }
        },
        "_source": [target_field],
        "size": 100  # max 100
    }

    try:
        resp = es.search(index=anomaly_index, body=anomaly_query)
        hits = resp.get("hits", {}).get("hits", [])
        values_from_anomaly = [h["_source"][target_field] for h in hits if target_field in h["_source"]]
    except Exception as e:
        print(f"❌ Lỗi khi query anomaly log: {e}")
        return [], []

    # Số lượng x
    x = len(values_from_anomaly)
    if x == 0:
        print("⚠️ Không có giá trị nào từ anomaly log.")
        return [], []

    # 3. Query dữ liệu ngẫu nhiên từ index gốc trong window_size ngày gần nhất
    start_date = (now - timedelta(days=window_size)).isoformat()
    end_date = now.isoformat()
    
    y = min(400,x*10)

    random_query = {
        "query": {
            "range": {
                "timestamp": {
                    "gte": start_date,
                    "lte": end_date
                }
            }
        },
        "_source": [target_field],
        "size": y 
    }

    try:
        resp_random = es.search(index=index, body=random_query)
        hits_random = resp_random.get("hits", {}).get("hits", [])
        values_random = [h["_source"][target_field] for h in hits_random if target_field in h["_source"]]

        # shuffle để ngẫu nhiên
        random.shuffle(values_random)
    except Exception as e:
        print(f"❌ Lỗi khi query index gốc: {e}")
        return values_from_anomaly, []

    return {
        "values_from_anomaly": values_from_anomaly,
        "values_random": values_random
    }
        
def get_trend_chart_data(strategy, window_name, current_hour, window_size, value_field):
    # 1. Lấy document mô tả window
    doc = get_doc_by_window_name(strategy, window_name)
    if not doc:
        print("⚠️ Không tìm thấy document mô tả window.")
        return []

    classify_field = doc.get("classify_field")
    if not classify_field:
        print("⚠️ Document không có classify_field.")
        return []

    # 2. Index all_time
    all_time_index = f"{window_name}_all_time"
    all_time_index = "version5_classify"

    # 3. Xác định khoảng thời gian window_size ngày gần nhất
    now = datetime.now()
    now = datetime(2025, 7, 14)
    now = datetime(2025, 7, 14, 0, 0, 0)
    end_date_dt = (now - timedelta(days=1)).date()
    start_date_dt = end_date_dt - timedelta(days=window_size - 1)

    # Chuyển về string ISO format
    start_date = start_date_dt.isoformat()
    end_date = end_date_dt.isoformat()

    # 4. Query Elasticsearch
    query = {
        "query": {
            "bool": {
                "must": [
                    {"term": {f"{classify_field}.keyword": value_field}},
                    {"term": {"start_hour": current_hour}},  # Nếu vẫn muốn lọc theo giờ
                    {"range": {
                        "date": {
                            "gte": start_date,
                            "lte": end_date
                        }
                    }}
                ]
            }
        },
        "_source": ["date", "count", "mean", "anomaly_score_hourly"],
        "size": 1000
    }


    try:
        resp = es.search(index=all_time_index, body=query)
        hits = resp.get("hits", {}).get("hits", [])
        results = []
        print(f"🔍 Số lượng hits tìm được: {len(hits)}")

        for h in hits:
            src = h["_source"]
            count = src.get("count", 0)
            anomaly_score_hourly = src.get("anomaly_score_hourly", 0)
            anomaly_per_log = anomaly_score_hourly / count if count else 0

            results.append({
                "date": src.get("date"),
                "count": count,
                "mean": src.get("mean"),
                "anomaly_per_log": anomaly_per_log
            })

        return results

    except Exception as e:
        print(f"❌ Lỗi khi query {all_time_index}: {e}")
        return []

if __name__ == "__main__":
    # threshold_1_determine(
    #     index="2_weeks_index",
    #     field_classify="methodCode",
    #     target_field="duration_from_message",
    #     start_date="2025-07-01",
    #     end_date="2025-07-13",
    #     window_name="version5",
    #     drain_use=0
    #     )

    # update_value_reference_window_index(
    #     index_name="2_weeks_index",
    #     classify_field="methodCode",
    #     target_field="duration_from_message",
    #     date_list="2025-07-01, 2025-07-02, 2025-07-03, 2025-07-04, 2025-07-05, 2025-07-06, 2025-07-07, 2025-07-08, 2025-07-09, 2025-07-10, 2025-07-11, 2025-07-12, 2025-07-13",
    # )

    # date_list = [
    #     "2025-07-01",
    #     "2025-07-02",
    #     "2025-07-03"
    # ]
    # date_list = [datetime.strptime(d, "%Y-%m-%d").date() for d in date_list]

    # date_list = get_max_window_nearest_date(
    #     window_name="version5",
    #     date_str="2025-07-14"
    # )
    # print(date_list)
    
    # result = get_info_from_window(
    #     window_name="version5",
    #     date_list=date_list,
    #     classify_field="methodCode"
    # ) 
    

    # result = get_reference_data(
    #     reference_index="version5_2025-07-14", 
    #     classify_field="methodCode", 
    #     hour=0
    # )

    # for i, (key, value) in enumerate(result.items()):
    #     if i == 5:
    #         break
    #     print(f"key={key}, value={value}")

    # anomaly_detect_test(
    #     window_name="version5",
    #     index="2_weeks_index",
    #     classify_field="methodCode",
    #     target_field="duration_from_message",
    #     start_time_str="2025-07-14T00:00:00",
    #     minute=30
    # )
    
    # result = get_value_window_name(
    #     index_name="2_weeks_index",
    #     classify_field="methodCode",
    #     target_field="duration_from_message",
    # )
    
    # anomaly, normal = get_value_stimulate_sample(
    #     strategy="Detect Anomaly Value by Classification and Seasonality",
    #     index="2_weeks_index", 
    #     window_name="58dt44360128u02o",
    #     window_size=5,
    #     field_value="findMappingAreaForStaff",
    #     levels=[1,2,3,4,5,6]
    # )
    # print(anomaly)
    # print("---------")
    # print(normal)  
    
    data = get_trend_chart_data(
        strategy="detect_anomaly_value_by_classification_and_seasonality",
        window_name="58dt44360128u02o",
        current_hour=0,
        window_size=13,
        value_field="searchCustIdentityAndGroupType"
    )

    print("📊 Kết quả:")
    for row in data:
        print(row)  