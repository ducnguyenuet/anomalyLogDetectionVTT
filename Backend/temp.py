def anomaly_detech_realtime(window_name, index, classify_field, target_field):
    current_day = datetime.now().strftime("%Y-%m-%d")
    current_hour = datetime.now().hour

    reference_window_index = f"{window_name}_{current_day}"
    
    # Lấy reference_window data cho giờ hiện tại
    reference_data = get_reference_data(reference_window_index, classify_field, current_hour)

    # Bảng dữ liệu trong RAM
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

    while True:
        now = datetime.now()
        if now.strftime("%Y-%m-%d") != current_day:
            # Sang ngày mới
            current_day = now.strftime("%Y-%m-%d")
            date_list = get_max_window_nearest_date(window_name,current_day) 
            get_info_from_window(window_name, date_list, classify_field)
        
        if now.hour != current_hour:
            # Kết thúc giờ, lưu summary
            save_hourly_summary(table_data, window_name, current_day, current_hour, classify_field, target_field)
            # Reset bảng
            table_data.clear()
            current_hour = now.hour
            reference_data = get_reference_data(f"{window_name}_{current_day}", classify_field, current_hour)

        # Lấy log 1 phút gần nhất
        start_time = (now - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%S")
        end_time = now.strftime("%Y-%m-%dT%H:%M:%S")
        logs = get_logs(index, start_time, end_time)

        for log in logs:
            uv = log.get(classify_field)
            val = log.get(target_field, 0)
            val = min(10000,val)
            table_data[uv]["timestamp"] = now
            table_data[uv]["classify_field"] = uv
            table_data[uv]["count"] += 1
            table_data[uv]["values"].append(val)

            # Update tính toán
            table_data[uv]["value_mean"] = np.mean(table_data[uv]["values"])
            table_data[uv]["std"] = np.std(table_data[uv]["values"])

            ref = reference_data.get(uv, {})
            ref_mean_count = ref.get("mean_count", 1)
            if (ref_mean_count > 5)
                ref_value_mean = ref.get("value_mean", 1)
                ref_threshold = ref.get("threshold", float('inf'))
                ref_anomaly_per_log = ref.get("anomaly_per_log", 0)
            else
                ref_mean_count = ref.get("mean_count_global", 1)
                ref_value_mean = ref.get("value_mean_global", 1)
                ref_threshold = ref.get("threshold_global", float('inf'))
                ref_anomaly_per_log = ref.get("anomaly_per_log_global", 0)

            table_data[uv]["%count_go_up"] = table_data[uv]["count"] / ref_mean_count
            table_data[uv]["%value_mean_go_up"] = (table_data[uv]["value_mean"] / ref_value_mean) if ref_value_mean != 0 else 0

            # anomaly_score
            if ref_threshold > 0:
                score = int(min(max(val / ref_threshold, 0), 6)) if val > ref_threshold else 0
            else:
                score = 0
            table_data[uv]["anomaly_score"] += score
            table_data[uv]["log_level"][score] += 1

            # anomaly_score_per_log
            r = table_data[uv]["count"] / ref_mean_count
            anomaly_score_per_log_now = table_data[uv]["anomaly_score"] / table_data[uv]["count"]
            table_data[uv]["anomaly_score_per_log"] = (
                (anomaly_score_per_log_now - ref_anomaly_per_log) * min(r, 1) + ref_anomaly_per_log
            )

            table_data[uv]["%anomaly_per_log_go_up"] = (
                table_data[uv]["anomaly_score_per_log"] / ref_anomaly_per_log
            ) if ref_anomaly_per_log != 0 else 0

            # Nếu bất thường thì lưu vào anomaly_log
            if score > 0:
                log["anomaly"] = score
                es.index(index=f"{window_name}_anomaly_log", body=log)

        time.sleep(60)