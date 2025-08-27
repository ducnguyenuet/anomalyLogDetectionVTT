import { useEffect, useState } from "react";
import {
  BarChart,
  Bar,
  XAxis,
  YAxis,
  Tooltip,
  CartesianGrid,
  ResponsiveContainer,
} from "recharts";
import {
  fetchCountTrendChartData,
  fetchCountTrendChartInfo,
} from "../utils/api";

const COLORS = [
  "#d0ed57", // Level 0 - xanh nhạt
  "#82ca9d", // Level 1 - xanh lá
  "#8884d8", // Level 2 - tím
  "#ffc658", // Level 3 - vàng sáng
  "#ffbb28", // Level 4 - cam nhạt
  "#ff8042", // Level 5 - cam đậm
  "#ff3333", // Level 6 - đỏ
  "#990000", // Level 7 - đỏ đậm nhất
];

export default function CountTrendChart({
  windowName,
  windowSize,
  selectedClassify,
}) {
  const [data, setData] = useState([]);
  const [realtime, setRealtime] = useState(null);

  useEffect(() => {
    if (!windowName || !selectedClassify) return;

    const fetchData = async () => {
      try {
        const currentHour = 0;

        // Dữ liệu lịch sử từ API
        const history = await fetchCountTrendChartData({
          windowName,
          currentHour,
          windowSize,
          clusterId: selectedClassify,
        });

        // Dữ liệu realtime
        const rt = await fetchCountTrendChartInfo({
          windowName,
          clusterId: selectedClassify,
        });

        setRealtime(rt);

        let chartData = [...history];

        // Ghi đè hoặc thêm ngày hôm nay = realtime.count
        const today = new Date().toISOString().split("T")[0];
        const todayIndex = chartData.findIndex((c) => c.date === today);
        if (todayIndex !== -1) {
          chartData[todayIndex].count = rt?.count || 0;
        } else {
          chartData.push({
            date: today,
            count: rt?.count || 0,
          });
        }

        setData(chartData);
      } catch (err) {
        console.error("Error fetching count trend data:", err);
      }
    };

    fetchData();
  }, [windowName, windowSize, selectedClassify]);

  return (
    <div className="mt-8 bg-white rounded-2xl shadow-lg p-6">
      <h2 className="text-xl font-semibold mb-4">📊 Count Trend Chart</h2>

      <div className="grid grid-cols-3 gap-6">
        {/* Biểu đồ cột */}
        <div className="col-span-2 h-80">
          <ResponsiveContainer width="100%" height="100%">
            <BarChart data={data}>
              <CartesianGrid strokeDasharray="3 3" />
              <XAxis dataKey="date" />
              <YAxis />
              <Tooltip />
              <Bar
                dataKey="count"
                fill="#d62728"
                radius={[6, 6, 0, 0]}
              />
            </BarChart>
          </ResponsiveContainer>
        </div>

        {/* Bảng realtime */}
        <div className="col-span-1 border rounded-xl shadow-sm p-4 bg-gray-50">
          <h3 className="text-lg font-bold mb-4 text-center">⚡ Realtime Info</h3>
          {realtime ? (
            <div className="space-y-3">
              <div className="flex">
                <span className="w-32 font-medium text-gray-600">Template:</span>
                <span className="flex-1 font-mono break-words">{realtime.template}</span>
              </div>
              <div className="flex">
                <span className="w-32 font-medium text-gray-600">Count:</span>
                <span className="flex-1">{realtime.count}</span>
              </div>
              <div className="flex">
                <span className="w-32 font-medium text-gray-600">Anomaly Level:</span>
                <span
                  className="flex-1 font-bold"
                  style={{ color: COLORS[realtime.anomaly_level] || "#000" }}
                >
                  {realtime.anomaly_level}
                </span>
              </div>
            </div>
          ) : (
            <p className="text-gray-500 text-center">No realtime data</p>
          )}
        </div>
      </div>
    </div>
  );
}
