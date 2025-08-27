// components/PieLevelChart.jsx
import { PieChart, Pie, Cell, Tooltip, ResponsiveContainer } from "recharts";

const COLORS = [
  "#d0ed57", // Level 0 - xanh nhạt
  "#82ca9d", // Level 1 - xanh lá
  "#8884d8", // Level 2 - tím
  "#ffc658", // Level 3 - vàng sáng
  "#ffbb28", // Level 4 - cam nhạt
  "#ff8042", // Level 5 - cam đậm
  "#ff0000", // Level 6 - đỏ
];


export default function PieLevelChart({ selectedLevelsDict }) {
  if (!selectedLevelsDict || Object.keys(selectedLevelsDict).length === 0) {
    return (
      <div className="p-4 text-gray-500 italic">
        No levels selected.
      </div>
    );
  }

  // Chuyển dict → array [{level, count, percent}]
  const total = Object.values(selectedLevelsDict).reduce((acc, c) => acc + c, 0);
  const chartData = Object.entries(selectedLevelsDict).map(([level, count]) => ({
    level: Number(level),
    count,
    percent: total > 0 ? ((count / total) * 100).toFixed(2) : 0,
  }));

  return (
    <div className="mt-8">
      <h2 className="text-lg font-semibold mb-2">Anomaly Levels Distribution</h2>
      <div className="flex">
        {/* Biểu đồ tròn */}
        <ResponsiveContainer width="60%" height={400}>
          <PieChart>
            <Pie
              data={chartData}
              dataKey="count"
              nameKey="level"
              outerRadius={160}
              label={false}
            >
              {chartData
                .sort((a, b) => a.level - b.level)
                .map((entry) => (
                  <Cell
                    key={`cell-${entry.level}`}
                    fill={COLORS[entry.level % COLORS.length]} // mapping theo level
                  />
                ))}
            </Pie>
            <Tooltip />
          </PieChart>
        </ResponsiveContainer>

        {/* Legend bên phải */}
        <div className="flex flex-col justify-center pl-4">
          {chartData
            .sort((a, b) => a.level - b.level)
            .map((entry) => (
              <div
                key={`legend-${entry.level}`}
                className="flex items-center mb-2 text-base"
              >
                <div
                  className="w-5 h-5 mr-2 rounded-sm"
                  style={{ backgroundColor: COLORS[entry.level % COLORS.length] }}
                ></div>
                <span className="mr-2">Level {entry.level}</span>
                <span className="mr-2">– {entry.count}</span>
                <span>– {entry.percent}%</span>
              </div>
            ))}
        </div>
      </div>
    </div>
  );
}
