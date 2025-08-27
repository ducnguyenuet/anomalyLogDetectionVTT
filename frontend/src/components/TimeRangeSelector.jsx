export default function TimeRangeSelector({ timeRange, setTimeRange, customTime, setCustomTime }) {
  const options = [
    { label: "1 hour ago", value: "1h" },
    { label: "3 hours ago", value: "3h" },
    { label: "1 day ago", value: "1d" },
    { label: "3 days ago", value: "3d" },
    { label: "7 days ago", value: "7d" },
    { label: "1 month ago", value: "1mo" },
    { label: "3 months ago", value: "3mo" },
    { label: "Custom...", value: "custom" }
  ];

  const handleChange = (e) => {
    const value = e.target.value;
    setTimeRange(value);
  };

  return (
    <div className="mb-4">
      <label className="block font-medium mb-1">Time Range</label>
      <select
        className="w-full border p-2 rounded mb-2"
        value={timeRange}
        onChange={handleChange}
      >
        {options.map(o => <option key={o.value} value={o.value}>{o.label}</option>)}
      </select>

      {timeRange === "custom" && (
        <div className="flex gap-2">
          <input
            type="datetime-local"
            value={customTime.start}
            onChange={e => setCustomTime(prev => ({ ...prev, start: e.target.value }))}
            className="border p-2 rounded w-full"
          />
          <input
            type="datetime-local"
            value={customTime.end}
            onChange={e => setCustomTime(prev => ({ ...prev, end: e.target.value }))}
            className="border p-2 rounded w-full"
          />
        </div>
      )}
    </div>
  );
}
