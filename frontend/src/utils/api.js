const BACKEND_URL = "http://localhost:8000"; // sửa theo backend thực tế

export async function fetchIndices() {
  const res = await fetch(`${BACKEND_URL}/indices`);
  const data = await res.json();
  return data ?? [];
}

export const fetchFieldOptions = async (index) => {
  const res = await fetch(`${BACKEND_URL}/fields?index=${encodeURIComponent(index)}`);
  if (!res.ok) {
    throw new Error(`Failed to fetch fields for index: ${index}`);
  }
  return res.json();
};

export const fetchValueWindowName = async (index_name, classify_field, target_field) => {
  const url = `${BACKEND_URL}/value_window_name?index_name=${encodeURIComponent(index_name)}&classify_field=${encodeURIComponent(classify_field)}&target_field=${encodeURIComponent(target_field)}`;

  const res = await fetch(url);

  if (!res.ok) {
    throw new Error(`Failed to fetch window name for index: ${index_name}`);
  }

  return res.json(); // hoặc res.text() nếu API trả về chuỗi đơn
};

export const fetchCountWindowName = async (index_name, target_field, drain_use) => {
  const url = `${BACKEND_URL}/count_window_name?index_name=${encodeURIComponent(index_name)}&target_field=${encodeURIComponent(target_field)}&drain_use=${encodeURIComponent(drain_use)}`;

  const res = await fetch(url);

  if (!res.ok) {
    throw new Error(`Failed to fetch window name for index: ${index_name}`);
  }

  return res.json(); // hoặc res.text() nếu API trả về chuỗi đơn
};



export const fetchValueTableData = async (windowName) => {
  const res = await fetch(`${BACKEND_URL}/table_data?window_name=${encodeURIComponent(windowName)}`);
  
  if (!res.ok) {
    throw new Error("Failed to fetch value data");
  }

  return res.json();
};

export const fetchStimulateSample = async ({
  strategy,
  index,
  windowName,
  windowSize,
  fieldValue,
  levels
}) => {
  const params = new URLSearchParams({
    strategy,
    index,
    window_name: windowName,
    window_size: windowSize.toString(),
    field_value: fieldValue,
  });

  // Thêm từng level vào query params (FastAPI yêu cầu dạng ?levels=1&levels=2...)
  levels.forEach((level) => {
    params.append("levels", level);
  });

  const res = await fetch(`${BACKEND_URL}/stimulate_sample?${params.toString()}`);

  if (!res.ok) {
    throw new Error("Failed to fetch stimulate sample");
  }

  return res.json();
};

export const fetchTrendChartData = async ({
  strategy,
  windowName,
  currentHour,
  windowSize,
  valueField,
}) => {
  const params = new URLSearchParams({
    strategy,
    window_name: windowName,
    current_hour: currentHour.toString(),
    window_size: windowSize.toString(),
    value_field: valueField,
  });

  const res = await fetch(`${BACKEND_URL}/trend_chart_data?${params.toString()}`);

  if (!res.ok) {
    throw new Error("Failed to fetch trend chart data");
  }

  return res.json();
};

export const fetchCountTrendChartData = async ({
  windowName,
  currentHour,
  windowSize,
  clusterId,
}) => {
  const params = new URLSearchParams({
    window_name: windowName,
    current_hour: currentHour.toString(),
    window_size: windowSize.toString(),
    cluster_id: clusterId,
  });

  const res = await fetch(`${BACKEND_URL}/count_trend_chart_data?${params.toString()}`);

  if (!res.ok) {
    throw new Error("Failed to fetch count trend chart data");
  }

  return res.json();
};

export const fetchRealTimeTrendChartData = async ({ windowName, valueField }) => {
  const params = new URLSearchParams({
    window_name: windowName,
    valueField: valueField,
  });

  const res = await fetch(`${BACKEND_URL}/realtime_trend_chart_data?${params.toString()}`);

  if (!res.ok) {
    throw new Error("Failed to fetch field data");
  }

  return res.json();
};

export const fetchCountTrendChartInfo = async ({ windowName, clusterId }) => {
  const params = new URLSearchParams({
    window_name: windowName,
    cluster_id: clusterId,
  });

  const res = await fetch(`${BACKEND_URL}/get_count_realtime_trend_chart_data?${params.toString()}`);

  if (!res.ok) {
    throw new Error("Failed to fetch cluster info");
  }

  return res.json();
};





// Start realtime count anomaly detection
export const startRealtimeCountAnomaly = async ({
  windowName,
  index,
  windowSize,
}) => {
  const params = new URLSearchParams({
    window_name: windowName,
    index,
    window_size: windowSize,
  });
  const res = await fetch(`${BACKEND_URL}/run_realtime_count_anomaly?${params.toString()}`, {
    method: "POST",
  });
  if (!res.ok) throw new Error("Failed to start realtime count anomaly");
  return res.json();
};

// Start realtime value anomaly detection
export const startRealtimeValueAnomaly = async ({
  windowName,
  index,
  classifyField,
  targetField,
  windowSize,
}) => {
  const params = new URLSearchParams({
    window_name: windowName,
    index,
    classify_field: classifyField,
    target_field: targetField,
    window_size: windowSize,
  });
  const res = await fetch(`${BACKEND_URL}/run_realtime_value_anomaly?${params.toString()}`, {
    method: "POST",
  });
  if (!res.ok) throw new Error("Failed to start realtime value anomaly");
  return res.json();
};

export const stopRealtimeAnomaly = async (windowName) => {
  const params = new URLSearchParams({ window_name: windowName });
  const res = await fetch(`${BACKEND_URL}/stop_realtime?${params.toString()}`, {
    method: "POST",
  });
  if (!res.ok) throw new Error("Failed to stop realtime anomaly");
  return res.json();
};


export const checkRealtimeRunningStatus = async (windowName) => {
  const params = new URLSearchParams({ window_name: windowName });
  const res = await fetch(`${BACKEND_URL}/realtime_status?${params.toString()}`);
  if (!res.ok) throw new Error("Failed to check realtime status");
  return res.json();
};














// export async function determineThreshold(payload) {
//   const res = await fetch(`${BACKEND_URL}/threshold_determine`, {
//     method: "POST",
//     headers: { "Content-Type": "application/json" },
//     body: JSON.stringify(payload),
//   });

//   if (!res.ok) {
//     const errorText = await res.text();
//     console.error("API Error:", res.status, errorText);
//     throw new Error("Failed to determine threshold: " + errorText);
//   }

//   return res.json();
// }



// export async function fetchTotalChartDocs(window_name, refreshKey) {
//   const res = await fetch(`${BACKEND_URL}/total_chart_docs?window_name=${encodeURIComponent(window_name)}&refreshKey=${encodeURIComponent(refreshKey)}`);
//   if (!res.ok) {
//     const errorText = await res.text();
//     console.error("API Error:", res.status, errorText);
//     throw new Error("Failed to fetch total chart documents: " + errorText);
//   }
//   return res.json();
// }






