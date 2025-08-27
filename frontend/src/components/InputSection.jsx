import { useEffect, useState } from "react";
import {
  fetchIndices,
  fetchFieldOptions,
  fetchValueWindowName,
  fetchCountWindowName,
  startRealtimeValueAnomaly,
  startRealtimeCountAnomaly,
  stopRealtimeAnomaly,
  checkRealtimeRunningStatus
} from "../utils/api.js";

export default function InputSection({
  selectedIndex,
  setSelectedIndex,
  setWindowName,
  setWindowSize,
  strategy,
  setStrategy,
}) {
  const [indices, setIndices] = useState([]);
  const [fieldOptions, setFieldOptions] = useState([]);
  const [error, setError] = useState(false);
  const [targetField, setTargetField] = useState("");
  const [classifyField, setClassifyField] = useState("");
  const [drainUse, setDrainUse] = useState(false);

  const [applyResult, setApplyResult] = useState(null);
  const [localWindowSize, setLocalWindowSize] = useState("");

  // fetch index list
  useEffect(() => {
    fetchIndices().then(setIndices).catch(console.error);
  }, []);

  // fetch field options khi index thay đổi (cho cả 2 strategy)
  useEffect(() => {
    if (!selectedIndex) return;
    fetchFieldOptions(selectedIndex).then(setFieldOptions).catch(console.error);
  }, [selectedIndex]);

  const handleIndexChange = (e) => {
    const value = e.target.value;
    setSelectedIndex(value);
    setError(!indices.includes(value));
  };

  const handleApply = async () => {
    setApplyResult(null);

    // khi apply thì setWindowSize
    if (localWindowSize && !isNaN(parseInt(localWindowSize))) {
      setWindowSize(parseInt(localWindowSize));
    }

    if (
      strategy === "Detect Anomaly Value by Classification and Seasonality" &&
      selectedIndex &&
      targetField &&
      classifyField
    ) {
      const res = await fetchValueWindowName(
        selectedIndex,
        classifyField,
        targetField
      );


      // let status;
      if (!res) {
        setApplyResult({ type: "empty" }); // Hiển thị nút Create
      } else {
        setWindowName(res);

        let status = await checkRealtimeRunningStatus(res);

        if (status.status === "running" ) {
          setApplyResult({ type: "running", value: res });
        } else {
          setApplyResult({ type: "ready", value: res });
        }
      }
    }

    if (
      strategy === "Detect Anomaly Frequency by Seasonality" &&
      selectedIndex &&
      targetField
    ) {
      const res = await fetchCountWindowName(
        selectedIndex,
        targetField,
        drainUse ? 1 : 0
      );

      if (!res) {
        setApplyResult({ type: "empty" });
      } else {
        setWindowName(res);

        let status = await checkRealtimeRunningStatus(res);

        if (status.status === "running" ) {
          setApplyResult({ type: "running", value: res });
        } else {
          setApplyResult({ type: "ready", value: res });
        }
      }
    }
  };

  const handleRun = () => {
    if (applyResult?.value) {
      setApplyResult({ type: "running", value: applyResult.value });
      if (
        strategy === "Detect Anomaly Value by Classification and Seasonality"
      ) {
        startRealtimeValueAnomaly({
          windowName: applyResult.value,
          index: selectedIndex,
          classifyField,
          targetField,
          windowSize: Number(localWindowSize),
        }).catch((err) => {
          console.error(err);
          setApplyResult({ type: "ready", value: applyResult.value });
          alert("Failed to start realtime process: " + err.message);
        });
      }
      if (strategy === "Detect Anomaly Frequency by Seasonality") {
        startRealtimeCountAnomaly({
          windowName: applyResult.value,
          index: selectedIndex,
          windowSize: Number(localWindowSize),
        }).catch((err) => {
          console.error(err);
          setApplyResult({ type: "ready", value: applyResult.value });
          alert("Failed to start realtime process: " + err.message);
        });
      }
    }
  };

  return (
    <div className="w-full bg-white rounded-2xl shadow p-8 space-y-6">
      {/* Index Input */}
      <div>
        <label className="block font-semibold mb-2 text-lg">
          Elasticsearch Index
        </label>
        <input
          className={`w-full border ${
            error ? "border-red-500" : "border-gray-300"
          } rounded-lg p-3 focus:ring focus:ring-blue-300`}
          list="index-options"
          value={selectedIndex}
          onChange={handleIndexChange}
          placeholder="🔎 Search or enter index name..."
        />
        <datalist id="index-options">
          {indices.map((idx) => (
            <option key={idx} value={idx} />
          ))}
        </datalist>
        {error && (
          <p className="text-red-500 text-sm mt-1">⚠️ Index không tồn tại.</p>
        )}
      </div>

      {/* Strategy */}
      <div>
        <label className="block font-semibold mb-2 text-lg">Strategy</label>
        <select
          value={strategy}
          onChange={(e) => setStrategy(e.target.value)}
          className="w-full p-3 border rounded-lg focus:ring focus:ring-blue-300"
        >
          <option value="">-- Select Strategy --</option>
          <option value="Detect Anomaly Value by Classification and Seasonality">
            Detect Anomaly Value by Classification and Seasonality
          </option>
          <option value="Detect Anomaly Frequency by Seasonality">
            Detect Anomaly Frequency by Seasonality
          </option>
        </select>
      </div>

      {/* Nếu chọn classification */}
      {strategy === "Detect Anomaly Value by Classification and Seasonality" && (
        <div className="grid grid-cols-1 md:grid-cols-2 gap-6">
          <div>
            <label className="block font-medium mb-1">Target Field</label>
            <input
              list="target-options"
              value={targetField}
              onChange={(e) => setTargetField(e.target.value)}
              className="w-full p-3 border rounded-lg"
              placeholder="Select target field..."
            />
            <datalist id="target-options">
              {fieldOptions.map((opt) => (
                <option key={opt} value={opt} />
              ))}
            </datalist>
          </div>

          <div>
            <label className="block font-medium mb-1">Classify Field</label>
            <input
              list="classify-options"
              value={classifyField}
              onChange={(e) => setClassifyField(e.target.value)}
              className="w-full p-3 border rounded-lg"
              placeholder="Select classify field..."
            />
            <datalist id="classify-options">
              {fieldOptions.map((opt) => (
                <option key={opt} value={opt} />
              ))}
            </datalist>
          </div>
        </div>
      )}

      {/* Nếu chọn frequency */}
      {strategy === "Detect Anomaly Frequency by Seasonality" && (
        <div className="space-y-4">
          <div>
            <label className="block font-medium mb-1">Target Field</label>
            <input
              list="target-options-freq"
              value={targetField}
              onChange={(e) => setTargetField(e.target.value)}
              className="w-full p-3 border rounded-lg"
              placeholder="Select target field..."
            />
            <datalist id="target-options-freq">
              {fieldOptions.map((opt) => (
                <option key={opt} value={opt} />
              ))}
            </datalist>
          </div>

          <label className="flex items-center space-x-2">
            <input
              type="checkbox"
              checked={drainUse}
              onChange={(e) => setDrainUse(e.target.checked)}
              className="h-5 w-5"
            />
            <span>Use Drain</span>
          </label>
        </div>
      )}

      {/* Window Size Input */}
      <div>
        <label className="block font-semibold mb-2 text-lg">Window Size</label>
        <input
          type="number"
          min="1"
          value={localWindowSize}
          onChange={(e) => setLocalWindowSize(e.target.value)}
          className="w-full p-3 border rounded-lg"
          placeholder="Enter window size (integer)..."
        />
      </div>

      {/* Action Buttons */}
      <div className="pt-6 border-t flex space-x-4">
        {/* Apply Button */}
        <button
          onClick={handleApply}
          className="px-8 py-3 bg-blue-600 text-white rounded-xl hover:bg-blue-700 transition"
        >
          Apply
        </button>
        {/* Nếu ready thì hiện nút Run ngang với Apply */}
        {applyResult?.type === "ready" && (
          <button
            onClick={handleRun}
            className="px-8 py-3 bg-green-500 text-white rounded-xl hover:bg-green-600 transition"
          >
            Run
          </button>
        )}
        {/* Nếu empty thì hiện nút Create ngang với Apply */}
        {applyResult?.type === "empty" && (
          <button
            className="px-8 py-3 bg-green-600 text-white rounded-xl hover:bg-green-700 transition"
            // Thêm onClick nếu cần xử lý tạo mới
          >
            Create
          </button>
        )}
        {/* Nếu running thì hiện nút Stop ngang với Apply */}
        {applyResult?.type === "running" && (
          <button
            className="px-8 py-3 bg-red-600 text-white rounded-xl hover:bg-red-700 transition"
            onClick={async () => {
              try {
                await stopRealtimeAnomaly(applyResult.value);
                setApplyResult({ type: "ready", value: applyResult.value });
              } catch (err) {
                alert("Failed to stop realtime process: " + err.message);
              }
            }}
          >
            Stop
          </button>
        )}
      </div>

      {/* Nếu running thì hiện text dưới nút */}
      {applyResult?.type === "running" && (
        <p className="mt-4 text-green-700 font-semibold text-lg">
          ✅ Strategy is running
        </p>
      )}
    </div>
  );
}
