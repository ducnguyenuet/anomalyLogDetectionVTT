// components/TrendChart.jsx
import { useEffect, useState } from "react";
import {
  ComposedChart,
  Bar,
  Area,
  XAxis,
  YAxis,
  Tooltip,
  ResponsiveContainer,
  Legend,
  CartesianGrid,
} from "recharts";
import { fetchTrendChartData, fetchRealTimeTrendChartData } from "../utils/api";
import { ArrowUp, ArrowDown } from "lucide-react";

export default function TrendChart({
  strategy,
  windowName,
  windowSize,
  valueField,
}) {
  const [data, setData] = useState([]);
  const [summary, setSummary] = useState(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    if (!strategy || !windowName || !windowSize || !valueField) return;
    // const currentHour = new Date().getHours();
    const currentHour = 0; // 
    const today = new Date().toISOString().split("T")[0];

    const loadData = async () => {
      setLoading(true);
      setError("");
      try {
        // gọi API chart data
        const res = await fetchTrendChartData({
          strategy,
          windowName,
          currentHour,
          windowSize,
          valueField,
        });

        // gọi API summary data
        const summaryRes = await fetchRealTimeTrendChartData({
          windowName,
          valueField,
        });
        setSummary(summaryRes);

        // clamp dữ liệu count và mean
        const valuesCount = res.map((d) => d.count);
        const valuesMean = res.map((d) => d.mean);

        const clamp = (arr, factor = 2) => {
          const mean =
            arr.reduce((sum, v) => sum + v, 0) / (arr.length || 1);
          const std = Math.sqrt(
            arr.reduce((sum, v) => sum + (v - mean) ** 2, 0) /
              (arr.length || 1)
          );
          const threshold = mean + factor * std;
          return arr.map((v) => (v > threshold ? threshold : v));
        };

        const clampedCount = clamp(valuesCount);
        const clampedMean = clamp(valuesMean);

        const processed = res.map((d, i) => ({
          ...d,
          count: parseFloat(clampedCount[i].toFixed(2)),
          mean: parseFloat(clampedMean[i].toFixed(2)),
          anomaly_per_log: parseFloat(d.anomaly_per_log.toFixed(2)),
        }));

        // thêm dòng cuối cùng là summary
        if (summaryRes) {
          processed.push({
            date: today,
            count: parseFloat(summaryRes.count.toFixed(2)),
            mean: parseFloat(summaryRes.value_mean.toFixed(2)),
            anomaly_per_log: parseFloat(
              summaryRes.anomaly_score_per_log.toFixed(2)
            ),
          });
        }

        setData(processed);
      } catch (err) {
        setError(err.message);
      } finally {
        setLoading(false);
      }
    };

    loadData();
  }, [strategy, windowName, windowSize, valueField]);

  if (loading) return <div className="p-4">Loading trend chart...</div>;
  if (error) return <div className="p-4 text-red-500">Error: {error}</div>;
  if (data.length === 0) return <div className="p-4">No trend data</div>;

  const renderPercent = (label, value, colored = true) => {
    if (value == null) return null;
    const positive = value > 0;
    const colorClass =
      !colored ? "" : positive ? "text-red-600" : "text-green-600";

    return (
      <div className={`flex items-center gap-2 ${colorClass}`}>
        {colored &&
          (positive ? (
            <ArrowUp className="w-4 h-4" />
          ) : (
            <ArrowDown className="w-4 h-4" />
          ))}
        <span className="text-base font-medium">
          {label}: {parseFloat(value.toFixed(2))}%
        </span>
      </div>
    );
  };

  return (
    <div className="mt-8 flex gap-8">
      <div className="flex-1">
        <h2 className="text-lg font-semibold mb-2">📈 Trend Chart</h2>
        <ResponsiveContainer width="100%" height={400}>
          <ComposedChart data={data}>
            <CartesianGrid strokeDasharray="3 3" />
            <XAxis dataKey="date" />
            <YAxis yAxisId="left" />
            <YAxis yAxisId="right" orientation="right" />
            <Tooltip />
            <Legend />

            {/* Bar cho anomaly_per_log */}
            <Bar
              yAxisId="right"
              dataKey="anomaly_per_log"
              fill="#d62728"
              name="Anomaly per Log"
              barSize={20}
            />

            {/* Area cho count */}
            <Area
              yAxisId="left"
              type="monotone"
              dataKey="count"
              stroke="#1f77b4"
              fill="#1f77b4"
              fillOpacity={0.3}
              name="Count"
            />

            {/* Area cho mean */}
            <Area
              yAxisId="left"
              type="monotone"
              dataKey="mean"
              stroke="#2ca02c"
              fill="#2ca02c"
              fillOpacity={0.3}
              name="Mean"
            />
          </ComposedChart>
        </ResponsiveContainer>
      </div>

      {/* Khung summary bên phải */}
      {summary && (
        <div className="w-72 flex flex-col justify-center p-6 text-base">
          <h3 className="font-bold text-lg mb-4 text-center text-gray-800">
            📊 Summary
          </h3>
          <div className="mb-4 text-center text-xl font-semibold text-gray-700">
            Anomaly Score: {parseFloat(summary.anomaly_score.toFixed(2))}
          </div>
          <div className="space-y-2">
            {renderPercent("% Count go up", summary["%count_go_up"], false)}
            {renderPercent(
              "% Value Mean go up",
              summary["%value_mean_go_up"],
              true
            )}
            {renderPercent(
              "% Anomaly/Log go up",
              summary["%anomaly_per_log_go_up"],
              true
            )}
          </div>
        </div>
      )}
    </div>
  );
}
