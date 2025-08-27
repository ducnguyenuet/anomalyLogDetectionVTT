import React, { useState } from "react";
import {
  BarChart,
  Bar,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  ResponsiveContainer,
  Legend,
} from "recharts";
import { fetchClassifyChartDocs } from "../utils/api";

export default function ClassifyChart({ window_name, refreshKey }) {
  const [classify, setClassify] = useState("");
  const [chartData, setChartData] = useState([]);
  const [thresholdGlobal, setThresholdGlobal] = useState(null);

  const handleRefresh = async () => {
    if (!classify || !window_name || !refreshKey) return;

    try {
      const result = await fetchClassifyChartDocs(window_name, refreshKey, classify);
      const { thresholds_by_hour, threshold_global, classify_anomaly_scores } = result;

      setThresholdGlobal(threshold_global);

      // Map start_hour to threshold
      const hourlyThresholdMap = {};
      thresholds_by_hour.forEach(({ start_hour, threshold }) => {
        hourlyThresholdMap[start_hour] = threshold;
      });

      // Build chart data
      const data = classify_anomaly_scores.map(({ day, start_hour, anomaly_score }) => {
        const label = `${day} (${start_hour}–${(start_hour + 1) % 24})`;
        const threshold = hourlyThresholdMap[start_hour] || threshold_global;

        return {
          label,
          hour: start_hour,
          threshold,
          anomaly_score,
        };
      });

      setChartData(data);
    } catch (err) {
      console.error("Failed to fetch classify chart data", err);
    }
  };

  return (
    <div className="mt-8">
      <h2 className="text-lg font-semibold mb-2">Classify Anomaly Score Chart</h2>

      <div className="flex items-center gap-4 mb-4">
        <input
          type="text"
          value={classify}
          onChange={(e) => setClassify(e.target.value)}
          placeholder="Enter classify..."
          className="border border-gray-300 px-3 py-1 rounded w-64"
        />
        <button
          onClick={handleRefresh}
          className="bg-blue-600 text-white px-4 py-1 rounded hover:bg-blue-700"
        >
          Refresh
        </button>
      </div>

      <ResponsiveContainer width="100%" height={400}>
        <BarChart data={chartData}>
          <CartesianGrid strokeDasharray="3 3" />
          <XAxis dataKey="label" interval={0} angle={-45} textAnchor="end" height={100} />
          <YAxis />
          <Tooltip />
          <Legend />
          <Bar dataKey="threshold" name="Threshold" fill="#8884d8" />
          <Bar dataKey="anomaly_score" name="Anomaly Score" fill="#ff7f50" />
        </BarChart>
      </ResponsiveContainer>
    </div>
  );
}
