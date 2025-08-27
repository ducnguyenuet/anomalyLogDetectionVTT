import { useEffect, useState } from "react";
import { fetchReferenceWindowNames, fetchFieldOptions, determineThreshold } from "../utils/api.js"; // Đường dẫn tùy theo dự án

export default function ReferenceWindowManager({ index, onSelect, setWindowName, window_name }) {

  const [windows, setWindows] = useState([]);
  const [selected, setSelected] = useState("");
  const [showModal, setShowModal] = useState(false);
  const [loading, setLoading] = useState(false);

  const [form, setForm] = useState({
    name: "",
    start: "",
    end: "",
    strategy: "value",
    classifyField: "",
    targetField: "",
  });
  const [fieldOptions, setFieldOptions] = useState([]);

  useEffect(() => {
    loadWindows();
  }, []);

  useEffect(() => {
    if (showModal) {
        handleFieldFetch();
    }
  }, [showModal]);


  const loadWindows = async () => {
    try {
      const names = await fetchReferenceWindowNames();
      setWindows(names);
    } catch (e) {
      console.error("Failed to fetch reference windows", e);
      setWindows([]);
    }
  };

  const handleCreate = async () => {
  setLoading(true);
  try {
    console.log("Creating reference window with form:", form);
    console.log("Using index:", index);
    await determineThreshold({
      index: index,
      field_classify: form.classifyField,
      start_date: form.start,
      end_date: form.end,
      target_field: form.targetField,
      window_name: form.name,
      drain_use: 0, // nếu backend cần tham số này
    });


    await loadWindows();
    setShowModal(false);
    setForm({
      name: "",
      start: "",
      end: "",
      strategy: "value",
      classifyField: "",
      targetField: "",
    });
  } catch (e) {
    console.error("Create failed", e);
    alert("Error: " + e.message);
  } finally {
    setLoading(false);
  }
};

  const handleFieldFetch = async () => {
    try {
      const fields = await fetchFieldOptions(index);
      setFieldOptions(fields);
    } catch (e) {
      console.error("Failed to fetch field options", e);
      setFieldOptions([]);
    }
  };

  return (
    <>
      {/* Dropdown + Tạo mới */}
      <div className="mb-4">
        <label className="block mb-1 font-medium">Reference Window</label>
        <select
          className="border p-2 w-full"
          value={selected}
          onChange={(e) => {
            if (e.target.value === "__create__") {
              setShowModal(true);
            } else {
              setSelected(e.target.value);
              onSelect?.(e.target.value);
              setWindowName?.(e.target.value);
            }
          }}
        >
          <option value="">-- Choose Reference Window --</option>
          {windows.map((w) => (
            <option key={w} value={w}>
              {w}
            </option>
          ))}
          <option value="__create__">+ Tạo mới</option>
        </select>
      </div>

      {/* Modal tạo mới */}
      {showModal && (
        <div className="fixed inset-0 bg-black bg-opacity-50 z-50 flex justify-end">
          <div className="bg-white w-2/5 h-full p-6 shadow-lg overflow-y-auto relative">
            <h2 className="text-xl font-bold mb-4">Create Reference Window</h2>

            <label className="block mb-1">Window Name:</label>
            <input
              className="border p-2 w-full mb-4"
              value={form.name}
              onChange={(e) => setForm({ ...form, name: e.target.value })}
            />

            <label className="block mb-1">Start Date:</label>
            <input
              type="date"
              className="border p-2 w-full mb-4"
              value={form.start}
              onChange={(e) => setForm({ ...form, start: e.target.value })}
            />

            <label className="block mb-1">End Date:</label>
            <input
              type="date"
              className="border p-2 w-full mb-4"
              value={form.end}
              onChange={(e) => setForm({ ...form, end: e.target.value })}
            />

            <label className="block mb-1">Anomaly Detection Strategy:</label>
            <select
              className="border p-2 w-full mb-4"
              value={form.strategy}
              onChange={(e) =>
                setForm({ ...form, strategy: e.target.value })
              }
            >
              <option value="value">
                Detect Anomaly Value with Classification and Seasonality
              </option>
              <option value="occurrence">
                Detect log occurrence with seasonality
              </option>
            </select>

            {form.strategy === "value" && (
              <>
                <label className="block mb-1">Classify Field:</label>
                <input
                  className="border p-2 w-full mb-4"
                  list="classify-suggest"
                  value={form.classifyField}
                  onChange={(e) =>
                    setForm({ ...form, classifyField: e.target.value })
                  }
                />
                <datalist id="classify-suggest">
                  {fieldOptions.map((f) => (
                    <option key={f} value={f} />
                  ))}
                </datalist>

                <label className="block mb-1">Target Field:</label>
                <input
                  className="border p-2 w-full mb-4"
                  list="target-suggest"
                  value={form.targetField}
                  onChange={(e) =>
                    setForm({ ...form, targetField: e.target.value })
                  }
                />
                <datalist id="target-suggest">
                  {fieldOptions.map((f) => (
                    <option key={f} value={f} />
                  ))}
                </datalist>
              </>
            )}

            {loading && <div className="text-blue-600">Đang xử lý...</div>}

            <div className="flex justify-end gap-2 mt-6">
              <button
                onClick={() => {
                  setShowModal(false);
                  setLoading(false);
                }}
                className="px-4 py-2 bg-gray-300 rounded"
              >
                Cancel
              </button>
              <button
                onClick={handleCreate}
                className="px-4 py-2 bg-blue-600 text-white rounded"
              >
                Create
              </button>
            </div>
          </div>
        </div>
      )}
    </>
  );
}
