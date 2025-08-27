import { useEffect, useState } from "react";
import { fetchAnomalyLevel } from "../utils/api";
import { PieChart, Pie, Cell, Tooltip, Legend, BarChart, Bar, XAxis, YAxis, CartesianGrid, ResponsiveContainer } from "recharts";

const COLORS = ["#d0ed57", "#82ca9d", "#ffc658", "#ffbb28", "#ff8042", "#ff0000"];

export default function AnomalyLevelChart({ window_name, refreshKey, timeRange, customTime }) {
  const [hour, setHour] = useState("all");
  const [day, setDay] = useState("all");
  const [classify, setClassify] = useState("all");
  const [levels, setLevels] = useState([1, 2, 3, 4, 5, 6]);
  const [data, setData] = useState(null);
  const [daysList, setDaysList] = useState([]);
  const [loading, setLoading] = useState(false);
  console.log("Base values length:", data.base_values?.length);
  // console.log("First 10 base values:", data.base_values?.slice(0, 10));

  // console.log("Anomaly values length:", data.anomaly_values?.length);
  // console.log("First 10 anomaly values:", data.anomaly_values?.slice(0, 10));

  
  const isDisabled = !refreshKey || !window_name || (!timeRange && !customTime) || loading || levels.length === 0;

  useEffect(() => {
    const generateDays = () => {
      let startDate = new Date();
      let endDate = new Date();

      if (timeRange !== "custom") {
        const unit = timeRange.match(/[a-zA-Z]+/)[0];
        const value = parseInt(timeRange.match(/[0-9]+/)[0]);

        switch (unit) {
          case "h":
            startDate.setHours(startDate.getHours() - value);
            break;
          case "d":
            startDate.setDate(startDate.getDate() - value);
            break;
          case "mo":
            startDate.setMonth(startDate.getMonth() - value);
            break;
          default:
            break;
        }
      } else {
        startDate = new Date(customTime.start);
        endDate = new Date(customTime.end);
      }

      const result = [];
      const current = new Date(startDate);
      while (current <= endDate) {
        result.push(current.toISOString().split("T")[0]);
        current.setDate(current.getDate() + 1);
      }
      setDaysList(result);
    };

    generateDays();
  }, [timeRange, customTime]);

  const toggleLevel = (level) => {
    setLevels(prev =>
      prev.includes(level) ? prev.filter(l => l !== level) : [...prev, level]
    );
  };

 
  const handleRefresh = async () => {
    try {
      setLoading(true);
      console.log("param:",refreshKey, window_name, hour, day, classify, levels);
      const levelsStr = Array.isArray(levels) ? levels.join(',') : levels;
      console.log("to STR", levelsStr);
      console.log("param:",refreshKey, window_name, hour, day, classify, levelsStr);
      const result = await fetchAnomalyLevel( refreshKey, window_name, hour, day, classify, levelsStr);
      console.log("Fetched Data Sample:", {
        log_level: result.log_level_distribution?.slice(0, 3),
        classify: result.distribution?.slice(0, 3),
        base: result.base_values?.slice(0, 3),
        anomaly: result.anomaly_values?.slice(0, 3)
      });
      setData(result);
    } catch (err) {
      console.error("Failed to fetch anomaly level:", err);
    } finally {
      setLoading(false);
    }
  };

  const topClassify = (data?.distribution || []).slice(0, 5);
  const otherSum = (data?.distribution || []).slice(5).reduce((acc, d) => acc + d.count, 0);
  const otherPercent = (data?.distribution || []).slice(5).reduce((acc, d) => acc + d.percent, 0);

  const classifyPieData = [
    ...topClassify.map(d => ({ name: d.value, count: d.count, percent: d.percent })),
    ...(otherSum > 0 ? [{ name: "Other", count: otherSum, percent: parseFloat(otherPercent.toFixed(2)) }] : [])
  ];

  return (
    <div className="mt-8">
      <div className="mb-4 grid grid-cols-4 gap-4">
        <div>
          <label className="block font-medium mb-1">Hour</label>
          <select className="w-full border p-2 rounded" value={hour} onChange={e => setHour(e.target.value)}>
            <option value="all">All</option>
            {[...Array(24)].map((_, i) => <option key={i} value={i}>{i}</option>)}
          </select>
        </div>

        <div>
          <label className="block font-medium mb-1">Day</label>
          <select className="w-full border p-2 rounded" value={day} onChange={e => setDay(e.target.value)}>
            <option value="all">All</option>
            {daysList.map(d => <option key={d} value={d}>{d}</option>)}
          </select>
        </div>

        <div>
          <label className="block font-medium mb-1">Classify</label>
          <input
            type="text"
            className="w-full border p-2 rounded"
            placeholder="all or field value"
            value={classify}
            onChange={e => setClassify(e.target.value)}
          />
        </div>

        <div>
          <label className="block font-medium mb-1">Select Levels</label>
          <div className="flex gap-1 flex-wrap">
            {[1, 2, 3, 4, 5, 6].map(lvl => (
              <button
                key={lvl}
                onClick={() => toggleLevel(lvl)}
                className={`px-3 py-1 rounded border ${levels.includes(lvl) ? "font-bold bg-blue-100" : "bg-white"}`}
              >
                {lvl}
              </button>
            ))}
          </div>
        </div>
      </div>

      <button onClick={handleRefresh} disabled={isDisabled} className={`px-4 py-2 rounded flex items-center ${
          isDisabled ? "bg-gray-300 cursor-not-allowed" : "bg-blue-500 text-white hover:bg-blue-600"
        }`}>Refresh</button>
      {data && (
        <div>
          <div className="grid grid-cols-2 gap-8">
            {/* Pie Chart: Log Levels */}
            <div>
              <h2 className="text-lg font-semibold mb-2">Log Levels</h2>
              <div className="flex">
                {/* Biểu đồ tròn bên trái */}
                <ResponsiveContainer width="60%" height={400}>
                  <PieChart>
                    <Pie
                      data={data.log_level_distribution}
                      dataKey="count"
                      nameKey="level"
                      outerRadius={160}
                      label={false}
                    >
                      {[...data.log_level_distribution]
                        .sort((a, b) => a.level - b.level)
                        .map((entry, index) => (
                        <Cell
                          key={`cell-log-${index}`}
                          fill={COLORS[(entry.level - 1) % COLORS.length]}
                        />
                      ))}
                    </Pie>
                    <Tooltip />
                  </PieChart>
                </ResponsiveContainer>

                {/* Legend tùy chỉnh bên phải */}
                <div className="flex flex-col justify-center pl-4">
                  {[...data.log_level_distribution]
                    .sort((a, b) => a.level - b.level)
                    .map((entry, index) => (
                    <div key={`legend-item-${index}`} className="flex items-center mb-2 text-base">
                      <div
                        className="w-5 h-5 mr-2 rounded-sm"
                        style={{ backgroundColor: COLORS[(entry.level - 1) % COLORS.length] }}
                      ></div>
                      <span className="mr-2">Level {entry.level}</span>
                      <span className="mr-2">– {entry.count}</span>
                      <span>– {entry.percent}%</span>
                    </div>
                  ))}
                </div>
              </div>
            </div>

            {/* Pie Chart: Classify Distribution */}
            <div>
              <h2 className="text-lg font-semibold mb-2">Top Classify Values</h2>
              <div className="flex">
                {/* Biểu đồ tròn bên trái */}
                <ResponsiveContainer width="60%" height={400}>
                  <PieChart>
                    <Pie
                      data={classifyPieData}
                      dataKey="count"
                      nameKey="name"
                      outerRadius={160}
                      label={false}
                    >
                      {classifyPieData.map((entry, index) => (
                        <Cell
                          key={`cell-classify-${index}`}
                          fill={COLORS[index % COLORS.length]}
                        />
                      ))}
                    </Pie>
                    <Tooltip />
                  </PieChart>
                </ResponsiveContainer>

                {/* Legend tùy chỉnh bên phải */}
                <div className="flex flex-col justify-center pl-4">
                  {classifyPieData.map((entry, index) => (
                    <div
                      key={`legend-classify-${index}`}
                      className="flex flex-wrap items-center mb-2 text-base max-w-[250px]"
                    >
                      <div
                        className="w-5 h-5 mr-2 rounded-sm shrink-0"
                        style={{ backgroundColor: COLORS[index % COLORS.length] }}
                      ></div>
                      <span className="mr-2 break-words">{entry.name}</span>
                      <span className="mr-2 break-words">– {entry.count}</span>
                      <span className="break-words">– {entry.percent}%</span>
                    </div>
                  ))}
                </div>
              </div>
            </div>
          </div>

          {/* Bar Chart: Reference vs Anomaly */}
          {data?.base_values && data?.anomaly_values && (
            <div className="mt-10">
              <h2 className="text-lg font-semibold mb-2">Reference vs Anomaly </h2>
              <ResponsiveContainer width="100%" height={300}>
                <BarChart
                  data={[
                    ...data.base_values.slice(0, 200).map((val, i) => ({
                      name: '',
                      Reference: Math.min(val, 8000),
                      Anomaly: 0
                    })),
                    ...data.anomaly_values.slice(0, 100).map((val, i) => ({
                      name: '',
                      Reference: 0,
                      Anomaly: Math.min(val, 8000)
                    }))
                  ]}
                  margin={{ top: 10, right: 10, left: 10, bottom: 10 }}
                >
                  <CartesianGrid strokeDasharray="3 3" />
                  <XAxis dataKey="name" tick={false} />
                  <YAxis domain={[0, 8000]} />
                  <Tooltip />
                  <Legend />
                  <Bar dataKey="Reference" fill="#3b82f6" barSize={4} />
                  <Bar dataKey="Anomaly" fill="#ef4444" barSize={4} />
                </BarChart>
              </ResponsiveContainer>
            </div>
          )}


        </div>
      )}
    </div>
  );
}