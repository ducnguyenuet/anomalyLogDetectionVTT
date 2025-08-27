import { useState, useMemo, useEffect } from "react";
import { fetchValueTableData } from "../utils/api";

export default function AnomalyTable({ windowName, selectedClassify, setSelectedClassify, selectedLevels, setSelectedLevels, setSelectedLevelsDict }) {
  const [data, setData] = useState([]);
  const [currentPage, setCurrentPage] = useState(1);
  const [sortConfig, setSortConfig] = useState({ key: "anomaly_score", direction: "desc" });
  const [timeRange, setTimeRange] = useState("");

  const itemsPerPage = 10;
  // Fetch JSON mỗi phút
  useEffect(() => {
    if (!windowName) return; // tránh gọi API khi windowName rỗng

    const fetchData = async () => {
        try {
        const json = await fetchValueTableData(windowName);
        setData(Object.values(json));
        } catch (e) {
        console.error("Fetch data error:", e);
        }
    };

    fetchData(); // gọi ngay lần đầu khi windowName thay đổi

    const interval = setInterval(fetchData, 60000);
    return () => clearInterval(interval);
  }, [windowName]);

  // Cập nhật khoảng thời gian mỗi phút
  useEffect(() => {
    const updateTime = () => {
      const now = new Date();
      const start = new Date(now);
      start.setMinutes(0, 0, 0);
      const format = (d) =>
        d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
      setTimeRange(`From ${format(start)} to ${format(now)}`);
    };
    updateTime();
    const interval = setInterval(updateTime, 60000);
    return () => clearInterval(interval);
  }, []);

  const totalPages = Math.ceil(data.length / itemsPerPage);

  // Toggle chọn level
  const toggleLevel = (level) => {
    setSelectedLevels((prev) =>
      prev.includes(level) ? prev.filter((l) => l !== level) : [...prev, level]
    );
  };

  // Tính tổng anomaly theo level
  const calcAnomalyByLevel = (row) => {
    if (!row.log_level) return 0;
    return selectedLevels.reduce((sum, lv) => sum + (row.log_level[lv] || 0), 0);
  };

  // Sorting
  const sortedData = useMemo(() => {
    let sortableItems = [...data];
    if (sortConfig.key) {
      sortableItems.sort((a, b) => {
        let x = a[sortConfig.key];
        let y = b[sortConfig.key];
        return y - x;
      });
    }
    return sortableItems;
  }, [data, sortConfig]);

  // Pagination
  const paginatedData = sortedData.slice((currentPage - 1) * itemsPerPage, currentPage * itemsPerPage);

  // Toggle sort
  const requestSort = (key) => {
    setSortConfig({ key, direction: "desc" });
  };

  // Render số trang
  const renderPageNumbers = () => {
    const pages = [];
    const maxVisible = 5;
    let start = Math.max(1, currentPage - 2);
    let end = Math.min(totalPages, currentPage + 2);

    if (currentPage <= 3) end = Math.min(totalPages, maxVisible);
    if (currentPage >= totalPages - 2) start = Math.max(1, totalPages - 4);

    for (let i = start; i <= end; i++) {
      pages.push(
        <button
          key={i}
          onClick={() => setCurrentPage(i)}
          className={`px-3 py-1 rounded ${i === currentPage ? "bg-blue-600 text-white" : "bg-gray-200 hover:bg-gray-300"}`}
        >
          {i}
        </button>
      );
    }
    return pages;
  };

  const SortArrow = ({ column }) => {
    if (sortConfig.key !== column) return null;
    return <span> ↓</span>;
  };

  // Hàm render ô %go_up có màu
  const renderPercentCell = (value) => {
    if (value == null) return "-";
    const colorClass = value > 0 ? "text-red-600" : "text-green-600";
    return <span className={colorClass}>{value.toFixed(2)}%</span>;
  };

  return (
    <div className="mt-10 bg-white rounded-2xl shadow-lg p-6 overflow-x-auto">
      {/* Thời gian */}
      <div className="text-left text-sm text-gray-600 mb-4 font-medium">
        {timeRange}
      </div>

      {/* Bảng */}
      <table className="w-full min-w-max border-collapse">
        <thead>
          <tr className="bg-gray-100 text-left">
            <th className="p-3 cursor-pointer" onClick={() => requestSort("classify_field")}>
              Classify Field<SortArrow column="classify_field" />
            </th>
            <th className="p-3 cursor-pointer" onClick={() => requestSort("anomaly_score")}>
              Anomaly Score<SortArrow column="anomaly_score" />
            </th>
            <th className="p-3 cursor-pointer" onClick={() => requestSort("count")}>
              Count<SortArrow column="count" />
            </th>
            <th className="p-3 cursor-pointer" onClick={() => requestSort("%count_go_up")}>
              %Go Up<SortArrow column="%count_go_up" />
            </th>
            <th className="p-3 cursor-pointer" onClick={() => requestSort("value_mean")}>
              Value Mean<SortArrow column="value_mean" />
            </th>
            <th className="p-3 cursor-pointer" onClick={() => requestSort("%value_mean_go_up")}>
              %Go Up<SortArrow column="%value_mean_go_up" />
            </th>
            <th className="p-3 cursor-pointer" onClick={() => requestSort("anomaly_score_per_log")}>
              Anomaly Score/Log<SortArrow column="anomaly_score_per_log" />
            </th>
            <th className="p-3 cursor-pointer" onClick={() => requestSort("%anomaly_per_log_go_up")}>
              %Go Up<SortArrow column="%anomaly_per_log_go_up" />
            </th>
            <th className="p-3">
              Anomaly by Level
              <div className="flex gap-1 mt-1">
                {[1,2,3,4,5,6].map(lv=>(
                  <button 
                    key={lv}
                    onClick={()=>toggleLevel(lv)}
                    className={`px-2 py-1 text-xs rounded ${selectedLevels.includes(lv) ? "bg-blue-600 text-white" : "bg-gray-200"}`}
                  >
                    {lv}
                  </button>
                ))}
              </div>
            </th>
            <th className="p-3">Action</th>
          </tr>
        </thead>
        <tbody>
          {paginatedData.map((row, idx) => (
            <tr key={idx} className="border-b">
              <td className="p-3 bg-blue-50">{row.classify_field}</td>
              <td className="p-3">{row.anomaly_score}</td>
              <td className="p-3 bg-blue-50">{row.count}</td>
              <td className="p-3 bg-blue-50">{row["%count_go_up"]?.toFixed(2)}%</td>
              <td className="p-3">{row.value_mean?.toFixed(2)}</td>
              <td className="p-3">{renderPercentCell(row["%value_mean_go_up"])}</td>
              <td className="p-3 bg-blue-50">{row.anomaly_score_per_log?.toFixed(4)}</td>
              <td className="p-3 bg-blue-50">{renderPercentCell(row["%anomaly_per_log_go_up"])}</td>
              <td className="p-3 font-semibold">{calcAnomalyByLevel(row)}</td>
              <td className="p-3">
                <button 
                  onClick={()=>{
                        setSelectedClassify(row.classify_field);

                        // build dict level → count
                        const levelDict = {};
                        for (let lv = 0; lv <= 6; lv++) {
                        levelDict[lv] = row.log_level?.[lv] || 0;
                        }
                        setSelectedLevelsDict(levelDict);
                  }}
                  className={`px-3 py-1 rounded ${selectedClassify === row.classify_field ? "bg-indigo-700 text-white" : "bg-indigo-500 text-white hover:bg-indigo-600"}`}
                >
                  Gen Chart
                </button>
              </td>
            </tr>
          ))}
        </tbody>
      </table>

      {/* Pagination */}
      <div className="flex justify-between items-center mt-4">
        <span>Page {currentPage} / {totalPages}</span>
        <div className="flex gap-1">
          <button 
            onClick={()=>setCurrentPage(p=>Math.max(p-1,1))}
            disabled={currentPage===1}
            className="px-3 py-1 bg-gray-200 rounded disabled:opacity-50"
          >
            Prev
          </button>
          {renderPageNumbers()}
          <button 
            onClick={()=>setCurrentPage(p=>Math.min(p+1,totalPages))}
            disabled={currentPage===totalPages}
            className="px-3 py-1 bg-gray-200 rounded disabled:opacity-50"
          >
            Next
          </button>
        </div>
      </div>
    </div>
  );
}
