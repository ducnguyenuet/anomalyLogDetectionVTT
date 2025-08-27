import React, { useEffect, useState } from "react";
import {
  BarChart,
  Bar,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  ResponsiveContainer,
  ReferenceLine,
} from "recharts";
import { fetchTotalChartDocs } from "../utils/api";

const COLORS = ["#8884d8", "#82ca9d", "#ffc658", "#ff7f50", "#a28be0", "#00bcd4"];

export default function TotalChart({ window_name, refreshKey }) {
  const [chartData, setChartData] = useState([]);
  const [fieldLabels, setFieldLabels] = useState([]);
  const [globalThreshold, setGlobalThreshold] = useState(null);
  const [fieldColorMap, setFieldColorMap] = useState({});

  useEffect(() => {
  if (!window_name || !refreshKey) return;

  const delay = 5000; // 5 giây
  const timeoutId = setTimeout(() => {
    async function loadData() {
      try {
        const result = await fetchTotalChartDocs(window_name, refreshKey);
        const { hourly_anomaly_score_threshold, threshold, hourly_top_anomalies } = result;

        const data = [];
        const fieldNames = new Set();

        for (let h = 0; h < 24; h++) {
          const thresholdItem = hourly_anomaly_score_threshold.find(i => i.start_hour === h) || { value: 0 };
          const topItem = hourly_top_anomalies.find(i => i.start_hour === h) || {
            top_3_anomaly_scores: [],
            total_anomaly_score: 0,
          };

          const stackedBars = {};
          topItem.top_3_anomaly_scores.forEach((entry) => {
            const key = entry.field;
            stackedBars[key] = entry.value;
            fieldNames.add(key);
          });

          const sumTop3 = topItem.top_3_anomaly_scores.reduce((a, b) => a + b.value, 0);
          stackedBars["others"] = Math.max(topItem.total_anomaly_score - sumTop3, 0);

          data.push({
            hour: `${h}–${(h + 1) % 24}`,
            thresholdBar: thresholdItem.value,
            total_anomaly_score: topItem.total_anomaly_score,
            top_3_anomaly_scores: topItem.top_3_anomaly_scores,
            ...stackedBars,
          });
        }

        const labelArray = Array.from(fieldNames);
        const colorMap = {};
        labelArray.forEach((field, i) => {
          colorMap[field] = COLORS[i % COLORS.length];
        });

        setFieldLabels(labelArray);
        setFieldColorMap(colorMap);
        setChartData(data);
        setGlobalThreshold(threshold);
      } catch (err) {
        console.error("Error loading chart data:", err);
      }
    }

    loadData();
  }, delay);

  return () => clearTimeout(timeoutId); // cleanup nếu refreshKey thay đổi liên tục

}, [window_name, refreshKey]);


  return (
    <div className="mt-8">
      <h2 className="text-lg font-semibold mb-2">Anomaly Score Chart (Hourly)</h2>
      <ResponsiveContainer width="100%" height={400}>
        <BarChart data={chartData}>
          <CartesianGrid strokeDasharray="3 3" />
          <XAxis dataKey="hour" />
          <YAxis />
          <Tooltip
            content={({ active, payload, label }) => {
              if (!active || !payload || !payload.length) return null;
              const p = payload[0].payload;

              return (
                <div className="bg-white border border-gray-300 p-2 shadow-sm text-sm">
                  <strong>Hour: {label}</strong>
                  <div>Total Score: {p.total_anomaly_score}</div>
                  {fieldLabels.map((field) =>
                    p[field] ? (
                      <div key={field} style={{ color: fieldColorMap[field] }}>
                        {field}: {p[field].toFixed(2)}
                      </div>
                    ) : null
                  )}
                  {p.others > 0 && (
                    <div style={{ color: "#ff7f50" }}>
                      Others: {p.others.toFixed(2)}
                    </div>
                  )}
                  <div style={{ color: "#a28be0" }}>
                    Hourly Threshold: {p.thresholdBar?.toFixed(2)}
                  </div>
                </div>
              );
            }}
          />

          {/* Column 1: threshold bar */}
          <Bar dataKey="thresholdBar" name="Hourly Threshold" stackId="1" fill="#a28be0" />

          {/* Column 3: stacked anomaly fields */}
          {fieldLabels.map((field) => (
            <Bar
              key={field}
              dataKey={field}
              name={field}
              stackId="2"
              fill={fieldColorMap[field]}
            />
          ))}
          <Bar dataKey="others" name="Other Anomalies" stackId="2" fill="#ff7f50" />

          {/* Threshold line */}
          {globalThreshold != null && (
            <ReferenceLine
              y={globalThreshold}
              stroke="red"
              strokeDasharray="3 3"
              label={{ position: "top", value: `Global Threshold: ${globalThreshold}` }}
            />
          )}
        </BarChart>
      </ResponsiveContainer>
    </div>
  );
}
