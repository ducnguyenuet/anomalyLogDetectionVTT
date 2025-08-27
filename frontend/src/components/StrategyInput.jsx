import { useEffect, useState } from "react";
import { fetchFieldOptions } from "../utils/api.js";

export default function StrategyInput({ selectedIndex, strategy, setStrategy, targetField, setTargetField, classifyField, setClassifyField, drainUse, setDrainUse }) {
  const [fieldOptions, setFieldOptions] = useState([]);

  useEffect(() => {
    async function loadOptions() {
      try {
        const options = await fetchFieldOptions(selectedIndex);
        setFieldOptions(options);
      } catch (err) {
        console.error("Failed to fetch field options", err);
      }
    }
    loadOptions();
  }, []);

  return (
    <div className="p-4 bg-white shadow rounded-2xl mb-6">
      <label className="block font-semibold mb-2">Strategy</label>
      <select
        value={strategy}
        onChange={(e) => setStrategy(e.target.value)}
        className="w-full p-2 border rounded mb-4"
      >
        <option value="">-- Select Strategy --</option>
        <option value="classification">Detect Anomaly Value by Classification</option>
        <option value="seasonality">Detect Anomaly Value by Seasonality</option>
        <option value="frequency">Detect Anomaly by Frequency</option>
      </select>

      {/* Nếu chọn classification */}
      {strategy === "classification" && (
        <>
          <div className="mb-4">
            <label className="block font-medium mb-1">Target Field</label>
            <input
              list="target-options"
              value={targetField}
              onChange={(e) => setTargetField(e.target.value)}
              className="w-full p-2 border rounded"
              placeholder="Enter or select target field"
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
              className="w-full p-2 border rounded"
              placeholder="Enter or select classify field"
            />
            <datalist id="classify-options">
              {fieldOptions.map((opt) => (
                <option key={opt} value={opt} />
              ))}
            </datalist>
          </div>
        </>
      )}

      {/* Nếu chọn seasonality hoặc frequency */}
      {(strategy === "seasonality" || strategy === "frequency") && (
        <>
          <div className="mb-4">
            <label className="block font-medium mb-1">Target Field</label>
            <input
              list="target-options-2"
              value={targetField}
              onChange={(e) => setTargetField(e.target.value)}
              className="w-full p-2 border rounded"
              placeholder="Enter or select target field"
            />
            <datalist id="target-options-2">
              {fieldOptions.map((opt) => (
                <option key={opt} value={opt} />
              ))}
            </datalist>
          </div>

          <div>
            <label className="flex items-center space-x-2">
              <input
                type="checkbox"
                checked={drainUse}
                onChange={(e) => setDrainUse(e.target.checked)}
              />
              <span>Use Drain</span>
            </label>
          </div>
        </>
      )}
    </div>
  );
}
