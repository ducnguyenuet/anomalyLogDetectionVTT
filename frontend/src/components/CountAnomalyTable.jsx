import { useEffect, useState } from "react";
import { fetchValueTableData } from "../utils/api";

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

export default function CountAnomalyTable({ windowName, setSelectedClassify }) {
  const [data, setData] = useState([]);
  const [sortedData, setSortedData] = useState([]);
  const [sortKey, setSortKey] = useState("anomaly_level");
  const [currentPage, setCurrentPage] = useState(1);
  const [expandedRow, setExpandedRow] = useState(null); // quản lý row template đang mở rộng
  const [selectedCluster, setSelectedCluster] = useState(null); // quản lý cluster đang được chọn gen chart
  const pageSize = 10;

  // Lấy dữ liệu
  useEffect(() => {
    if (!windowName) return;
    fetchValueTableData(windowName)
      .then((res) => {
        const arr = Object.values(res || {});
        setData(arr);
      })
      .catch(console.error);
  }, [windowName]);

  // Sort dữ liệu (luôn giảm dần)
  useEffect(() => {
    let sorted = [...data];
    if (sortKey) {
      sorted.sort((a, b) => b[sortKey] - a[sortKey]);
    }
    setSortedData(sorted);
  }, [data, sortKey]);

  // Pagination
  const totalPages = Math.ceil(sortedData.length / pageSize);
  const paginatedData = sortedData.slice(
    (currentPage - 1) * pageSize,
    currentPage * pageSize
  );

  const handleSort = (key) => {
    setSortKey(key);
  };

  // Hiển thị số trang (tối đa 5)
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
          className={`px-3 py-1 rounded ${
            i === currentPage
              ? "bg-blue-600 text-white"
              : "bg-gray-200 hover:bg-gray-300"
          }`}
        >
          {i}
        </button>
      );
    }
    return pages;
  };

  // Thời gian hiển thị (ví dụ: từ 5h00 đến 5h29)
  const now = new Date();
  const from = `${now.getHours()}h00`;
  const to = `${now.getHours()}h${now.getMinutes().toString().padStart(2, "0")}`;

  return (
    <div className="mt-10 bg-white rounded-2xl shadow-lg p-6 overflow-x-auto">
      {/* Thời gian */}
      <div className="text-left text-sm text-gray-600 mb-4 font-medium">
        From {from} to {to}
      </div>

      <table className="w-full min-w-max border-collapse">
        <thead>
          <tr className="bg-gray-100 text-left">
            <th
              className="p-3 bg-blue-50 cursor-pointer"
              onClick={() => handleSort("cluster_id")}
            >
              Cluster ID {sortKey === "cluster_id" && "↓"}
            </th>
            <th
              className="p-3 cursor-pointer"
              onClick={() => handleSort("template")}
            >
              Template {sortKey === "template" && "↓"}
            </th>
            <th
              className="p-3 bg-blue-50 cursor-pointer text-center"
              onClick={() => handleSort("count")}
            >
              Count {sortKey === "count" && "↓"}
            </th>
            <th
              className="p-3 cursor-pointer text-center"
              onClick={() => handleSort("anomaly_level")}
            >
              Anomaly Level {sortKey === "anomaly_level" && "↓"}
            </th>
            <th className="p-3 bg-blue-50 text-center">Action</th>
          </tr>
        </thead>
        <tbody>
          {paginatedData.map((row) => (
            <tr key={row.cluster_id} className="border-b hover:bg-gray-50">
              <td className="p-3 bg-blue-50">{row.cluster_id}</td>
              <td className="p-3">
                <div className="flex items-center">
                  <div
                    className={`truncate max-w-2xl ${
                      expandedRow === row.cluster_id ? "whitespace-normal" : ""
                    }`}
                  >
                    {row.template}
                  </div>
                  {row.template?.length > 100 && (   // 🔥 sửa điều kiện để tránh hiển thị View/Hide thừa
                    <button
                      onClick={() =>
                        setExpandedRow(
                          expandedRow === row.cluster_id ? null : row.cluster_id
                        )
                      }
                      className="ml-2 text-blue-600 text-sm underline"
                    >
                      {expandedRow === row.cluster_id ? "Hide" : "View"}
                    </button>
                  )}
                </div>
              </td>
              <td className="p-3 bg-blue-50 text-center">{row.count}</td>
              <td className="p-3 text-center">
                <span
                  style={{
                    color: COLORS[row.anomaly_level] || "#000",
                    fontWeight: "bold",
                  }}
                >
                  {row.anomaly_level}
                </span>
              </td>
              <td className="p-3 bg-blue-50 text-center">
                <button
                  onClick={() => {
                    setSelectedClassify(row.cluster_id);
                    setSelectedCluster(row.cluster_id);
                  }}
                  className={`px-4 py-2 rounded-lg transition ${
                    selectedCluster === row.cluster_id
                      ? "bg-indigo-700 text-white"
                      : "bg-indigo-500 text-white hover:bg-indigo-600"
                  }`}
                >
                  Gen Chart
                </button>
              </td>
            </tr>
          ))}
        </tbody>
      </table>

      {/* Pagination Controls */}
      <div className="flex justify-between items-center mt-4">
        <span>
          Page {currentPage} / {totalPages}
        </span>
        <div className="flex gap-1">
          <button
            onClick={() => setCurrentPage((p) => Math.max(p - 1, 1))}
            disabled={currentPage === 1}
            className="px-3 py-1 bg-gray-200 rounded disabled:opacity-50"
          >
            Prev
          </button>
          {renderPageNumbers()}
          <button
            onClick={() => setCurrentPage((p) => Math.min(p + 1, totalPages))}
            disabled={currentPage === totalPages}
            className="px-3 py-1 bg-gray-200 rounded disabled:opacity-50"
          >
            Next
          </button>
        </div>
      </div>
    </div>
  );
}
