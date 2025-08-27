from fastapi import FastAPI, Request, Query
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import List
import strategies
import getFromELS
import valueAnomalyDetech
import statisticProcessor
import countAnomalyDetech
import json 
import os
from fastapi import HTTPException
from typing import Dict
import threading

realtime_threads = {}
realtime_stop_flags = {}

app = FastAPI()

# Cho phép React frontend truy cập
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000"],  # Địa chỉ frontend
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

class ThresholdRequest(BaseModel):
    index: str
    window_name: str
    field_classify: str
    start_date: str
    end_date: str
    target_field: str
    drain_use: int

class RefreshRequest(BaseModel):
    index: str
    timeRange: str
    customTime: dict
    window_name: str

@app.get("/indices")
def get_indices():
    return getFromELS.fetch_indices()

@app.get("/fields")
def get_fields(index: str):
    return getFromELS.fetch_fields(index)

@app.get("/value_window_name")
def get_value_window_name(index_name: str, classify_field: str, target_field: str):
    return valueAnomalyDetech.get_value_window_name(index_name, classify_field, target_field)

@app.get("/count_window_name")
def get_count_window_name(index_name: str, target_field: str, drain_use: int):
    return countAnomalyDetech.get_count_window_name(index_name, target_field, drain_use)

@app.get("/table_data")
def get_value_data(window_name: str):
    # Đường dẫn tới file JSON theo window_name
    base_dir = os.path.dirname(os.path.abspath(__file__))
    file_name = f"{window_name}_temp_memory.json"
    file_path = os.path.join(base_dir, "..", "Database", file_name)
    file_path = os.path.abspath(file_path)

    if not os.path.exists(file_path):
        raise HTTPException(status_code=404, detail=f"{file_name} not found.")

    try:
        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except json.JSONDecodeError:
        raise HTTPException(status_code=500, detail="Invalid JSON format.")

    return data  # FastAPI tự trả JSON

@app.get("/realtime_trend_chart_data")
def get_field_data(window_name: str, valueField: str):
    # Tạo đường dẫn tới file JSON
    base_dir = os.path.dirname(os.path.abspath(__file__))
    file_name = f"{window_name}_temp_memory.json"
    file_path = os.path.join(base_dir, "..", "Database", file_name)
    file_path = os.path.abspath(file_path)

    if not os.path.exists(file_path):
        raise HTTPException(status_code=404, detail=f"{file_name} not found.")

    try:
        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except json.JSONDecodeError:
        raise HTTPException(status_code=500, detail="Invalid JSON format.")

    # Tìm phần tử phù hợp với valueField
    # Có thể là khóa cấp 1 hoặc là phần tử có "classify_field" == valueField
    field_data = None

    if valueField in data:
        field_data = data[valueField]
    else:
        # Duyệt toàn bộ phần tử cấp 1 để tìm theo "classify_field"
        for item in data.values():
            if isinstance(item, dict) and item.get("classify_field") == valueField:
                field_data = item
                break

    if not field_data:
        raise HTTPException(status_code=404, detail=f"Field '{valueField}' not found.")

    # Trích xuất các trường cần thiết
    result = {
        "count": field_data.get("count"),
        "value_mean": field_data.get("value_mean"),
        "anomaly_score": field_data.get("anomaly_score"),
        "anomaly_score_per_log": field_data.get("anomaly_score_per_log"),
        "%count_go_up": field_data.get("%count_go_up"),
        "%value_mean_go_up": field_data.get("%value_mean_go_up"),
        "%anomaly_per_log_go_up": field_data.get("%anomaly_per_log_go_up"),
    }

    return result

@app.get("/get_count_realtime_trend_chart_data")
def get_cluster_info(window_name: str, cluster_id: str):
    
    # Tạo đường dẫn tới file JSON
    base_dir = os.path.dirname(os.path.abspath(__file__))
    file_name = f"{window_name}_temp_memory.json"
    file_path = os.path.join(base_dir, "..", "Database", file_name)
    file_path = os.path.abspath(file_path)

    # Kiểm tra file tồn tại
    if not os.path.exists(file_path):
        raise HTTPException(status_code=404, detail=f"{file_name} not found.")

    # Đọc dữ liệu từ file
    try:
        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except json.JSONDecodeError:
        raise HTTPException(status_code=500, detail="Invalid JSON format.")

    # Tìm cluster_id trong dữ liệu
    if cluster_id not in data:
        raise HTTPException(status_code=404, detail=f"Cluster ID '{cluster_id}' not found.")

    cluster_data = data[cluster_id]

    # Trích xuất trường cần thiết
    result = {
        "template": cluster_data.get("template"),
        "count": cluster_data.get("count"),
        "anomaly_level": cluster_data.get("anomaly_level")
    }

    return result

@app.get("/stimulate_sample")
def stimulate_sample(
    strategy: str,
    index: str,
    window_name: str,
    window_size: int,
    field_value: str,
    levels: List[int] = Query(...)
):
    return valueAnomalyDetech.get_value_stimulate_sample(
        strategy=strategy,
        index=index,
        window_name=window_name,
        window_size=window_size,
        field_value=field_value,
        levels=levels
    )
    
    

@app.get("/trend_chart_data")
def trend_chart_data(
    strategy: str,
    window_name: str,
    current_hour: int,
    window_size: int,
    value_field: str
):
    return valueAnomalyDetech.get_trend_chart_data(
        strategy=strategy,
        window_name=window_name,
        current_hour=current_hour,
        window_size=window_size,
        value_field=value_field
    )
    
    
#ham nay can tra ve nhung ngay khong co gia tri la 0.    
@app.get("/count_trend_chart_data")
def count_trend_chart_data(
    window_name: str,
    current_hour: int,
    window_size: int,
    cluster_id: str
) -> List[Dict]:
    """
    API lấy trend chart theo count cho 1 cluster_id cụ thể theo từng ngày (cùng giờ) trong window_size ngày gần nhất.
    """
    return countAnomalyDetech.get_trend_chart_data(
        window_name=window_name,
        current_hour=current_hour,
        window_size=window_size,
        cluster_id=cluster_id
    )
    
@app.post("/run_realtime_value_anomaly")
def start_realtime_anomaly(
    window_name: str,
    index: str,
    classify_field: str,
    target_field: str,
    window_size: int
):
    if window_name in realtime_threads:
        return {"status": "already running"}
    realtime_stop_flags[window_name] = False
    t = threading.Thread(
        target=valueAnomalyDetech.anomaly_detech_realtime,
        args=(window_name, index, classify_field, target_field, window_size, lambda: realtime_stop_flags[window_name]),
        daemon=True
    )
    realtime_threads[window_name] = t
    t.start()
    return {"status": "started"}

@app.post("/run_realtime_count_anomaly")
def start_realtime_count_anomaly(
    window_name: str,
    index: str,
    window_size: int
):
    if window_name in realtime_threads:
        return {"status": "already running"}
    realtime_stop_flags[window_name] = False
    t = threading.Thread(
        target=countAnomalyDetech.count_anomaly_detech_real_time,
        args=(window_name, index, window_size,lambda: realtime_stop_flags[window_name]),
        daemon=True
    )
    realtime_threads[window_name] = t
    t.start()
    return {"status": "started"}

@app.post("/stop_realtime")
def stop_realtime(window_name: str):
    # Để dừng thread, bạn cần thiết kế hàm realtime kiểm tra biến flag hoặc trạng thái
    # Ở đây chỉ xóa khỏi dict, thực tế cần thêm logic dừng thread an toàn
    if window_name in realtime_threads:
        realtime_stop_flags[window_name] = True
        del realtime_threads[window_name]
        return {"status": "stopped"}
    return {"status": "not running"}

@app.get("/realtime_status")
def check_realtime_status(window_name: str):
    """
    Kiểm tra window_name có đang chạy realtime hay không.
    """
    if window_name in realtime_threads:
        return {"window_name": window_name, "status": "running"}
    else:
        return {"window_name": window_name, "status": "not running"}









# @app.post("/threshold_determine")
# def threshold_1_determine(data: ThresholdRequest):
#     result = statisticProcessor.threshold_1_determine(
#         index=data.index,
#         window_name=data.window_name,
#         field_classify=data.field_classify,
#         start_date=data.start_date,
#         end_date=data.end_date,
#         target_field=data.target_field,
#         drain_use=data.drain_use,
#     )
    
#     return result


# @app.get("/total_chart_docs")
# def get_total_chart_docs(window_name: str, refreshKey: str):
#     return getFromELS.fetch_hourly_anomaly_api(window_name, refreshKey)






