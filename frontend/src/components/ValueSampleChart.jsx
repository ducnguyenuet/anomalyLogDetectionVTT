// components/ValueSampleChart.jsx
import { useEffect, useState } from "react";
import { BarChart, Bar, XAxis, YAxis, Tooltip, ResponsiveContainer, Cell } from "recharts";
import { fetchStimulateSample } from "../utils/api"; // chỉnh path nếu khác

export default function ValueSampleChart({
  strategy,
  index,
  windowName,
  windowSize,
  fieldValue,
  levels,
}) {
  const [chartData, setChartData] = useState([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    if (!strategy || !index || !windowName || !windowSize || !fieldValue || !levels) return;

    const loadData = async () => {
      const numericWindowSize = parseInt(windowSize, 10);
      setLoading(true);
      setError("");
      try {
        const res = await fetchStimulateSample({
          strategy,
          index,
          windowName,
          windowSize: numericWindowSize,
          fieldValue,
          levels,
        });

        // Giả sử backend trả { values_random: [...], values_from_anomaly: [...] }
        const { values_random, values_from_anomaly } = res;

        // Gộp 2 mảng thành 1 dataset cho BarChart, clamp max = 8000
        const combined = [
          ...values_random.map((val, i) => ({
            id: `R${i}`,
            value: Math.min(val, 8000), // clamp để cột không vượt quá 8000
            rawValue: val, // giữ giá trị gốc để tooltip hiển thị đúng
            type: "random",
          })),
          ...values_from_anomaly.map((val, i) => ({
            id: `A${i}`,
            value: Math.min(val, 8000),
            rawValue: val,
            type: "anomaly",
          })),
        ];

        setChartData(combined);
      } catch (err) {
        setError(err.message);
      } finally {
        setLoading(false);
      }
    };

    loadData();
  }, [strategy, index, windowName, windowSize, fieldValue, levels]);

  if (loading) return <div className="p-4">Loading chart...</div>;
  if (error) return <div className="p-4 text-red-500">Error: {error}</div>;
  if (chartData.length === 0) return <div className="p-4">No data to display</div>;

  return (
    <div className="mt-8">
      <h2 className="text-lg font-semibold mb-2">Sample Values</h2>
      <ResponsiveContainer width="100%" height={400}>
        <BarChart data={chartData} barGap={0} barCategoryGap={0}>
          <XAxis dataKey="id" hide />
          <YAxis domain={[0, 8000]} /> {/* fix max y = 8000 */}
          <Tooltip
            formatter={(value, name, props) => [
              props.payload.rawValue, // hiển thị giá trị gốc
              "Value",
            ]}
          />
          <Bar dataKey="value">
            {chartData.map((entry, index) => (
              <Cell
                key={`cell-${index}`}
                fill={entry.type === "random" ? "#1f77b4" : "#d62728"} // xanh nước biển & đỏ
              />
            ))}
          </Bar>
        </BarChart>
      </ResponsiveContainer>
    </div>
  );
}
