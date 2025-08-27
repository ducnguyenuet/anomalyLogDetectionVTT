import { useEffect, useState } from "react";
import { fetchAnomalyLevel } from "../utils/api";
import { PieChart, Pie, Cell, Tooltip } from "recharts";

const COLORS = ["#d0ed57", "#82ca9d", "#ffc658", "#ffbb28", "#ff8042", "#ff0000"]; // Level 1 -> 6
const HOURS = ["all", ...Array.from({ length: 24 }, (_, i) => i.toString())];
const DAYS = ["all"]; 

export default function AnomalyLevelChart({ window_name, refreshKey }) {
  const [hour, setHour] = useState("all");
  const [day, setDay] = useState("all");
  const [classifyField, setClassifyField] = useState("all");
  const [data, setData] = useState([]);

  const handleRefresh = async () => {
    try {
      const res = await fetchAnomalyLevel(refreshKey, window_name, hour, day, classifyField);

      if (!res || !res.distribution) {
        setData([]);
        return;
      }

      const formattedData = Object.entries(res.distribution).map(([level, stats]) => ({
        name: `Level ${level}`,
        level,
        count: stats.count,
        value: stats.percentage,
      }));

      setData(formattedData);
    } catch (err) {
      console.error("Failed to fetch anomaly levels:", err);
    }
  };

  useEffect(() => {
    handleRefresh();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  return (
    <div className="bg-white rounded-lg shadow-md p-6 mt-6">
      <h2 className="text-xl font-semibold mb-4">Anomaly Level Chart</h2>

      <div className="flex flex-wrap gap-4 mb-4">
        <div>
          <label className="block text-sm font-medium">Hour</label>
          <select
            value={hour}
            onChange={(e) => setHour(e.target.value)}
            className="border px-2 py-1 rounded"
          >
            {HOURS.map((h) => (
              <option key={h} value={h}>
                {h}
              </option>
            ))}
          </select>
        </div>

        <div>
          <label className="block text-sm font-medium">Day</label>
          <select
            value={day}
            onChange={(e) => setDay(e.target.value)}
            className="border px-2 py-1 rounded"
          >
            {DAYS.map((d) => (
              <option key={d} value={d}>
                {d}
              </option>
            ))}
          </select>
        </div>

        <div>
          <label className="block text-sm font-medium">Classify Field</label>
          <input
            type="text"
            value={classifyField}
            onChange={(e) => setClassifyField(e.target.value)}
            placeholder="all"
            className="border px-2 py-1 rounded"
          />
        </div>

        <div className="flex items-end">
          <button
            onClick={handleRefresh}
            className="bg-blue-600 text-white px-4 py-2 rounded hover:bg-blue-700"
          >
            Refresh
          </button>
        </div>
      </div>

      {data.length > 0 ? (
        <div className="flex flex-col lg:flex-row gap-2 ">
          <PieChart width={250} height={300}>
            <Pie
              data={data}
              cx="50%"
              cy="50%"
              outerRadius={100}
              fill="#8884d8"
              dataKey="value"
              labelLine={false}
            >
              {data.map((entry, index) => (
                <Cell key={`cell-${index}`} fill={COLORS[index % COLORS.length]} />
              ))}
            </Pie>
            <Tooltip />
          </PieChart>

          <div className="flex flex-col justify-center">
            <h3 className="font-medium text-lg mb-2">Level Breakdown</h3>
            <ul>
              {data.map((entry, index) => (
                <li key={entry.level} className="flex items-center gap-2 mb-1">
                  <div
                    className="w-4 h-4 rounded"
                    style={{ backgroundColor: COLORS[index % COLORS.length] }}
                  ></div>
                  <span className="text-sm">
                    {entry.name} — {entry.count} logs — {entry.value.toFixed(1)}%
                  </span>
                </li>
              ))}
            </ul>
          </div>
        </div>
      ) : (
        <p className="text-gray-500 mt-4">No data available</p>
      )}
    </div>
  );
}
