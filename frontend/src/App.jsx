import { useState } from "react";
import InputSection from "./components/InputSection";
import AnomalyTable from "./components/AnomalyTable";
import PieLevelChart from "./components/PieLevelChart";
import ValueSampleChart from "./components/ValueSampleChart";
import TrendChart from "./components/TrendChart";
import CountAnomalyTable from "./components/CountAnomalyTable";
import CountTrendChart from "./components/CountTrendChart";

export default function App() {
  const [selectedIndex, setSelectedIndex] = useState("");
  const [windowName, setWindowName] = useState("");
  const [windowSize, setWindowSize] = useState("13");
  // const [runningList, setRunningList] = useState([]);
  const [strategy, setStrategy] = useState("");


  // state cho bảng
  const [selectedClassify, setSelectedClassify] = useState(""); 
  const [selectedLevelsDict, setSelectedLevelsDict] = useState({});
  const [selectedLevels, setSelectedLevels] = useState([1,2,3,4,5,6]); // mặc định chọn hết
  console.log("selectedClassify", selectedClassify);

  return (
    <div className="min-h-screen p-8 bg-gray-50 text-gray-900">
      <h1 className="text-3xl font-bold mb-8 text-center">
        🚀 Anomaly Detection Dashboard
      </h1>

      <InputSection
        selectedIndex={selectedIndex}
        setSelectedIndex={setSelectedIndex}
        setWindowName={setWindowName}
        windowSize={windowSize}
        setWindowSize={setWindowSize}
        strategy={strategy}
        setStrategy={setStrategy}
      />

      {strategy === "Detect Anomaly Value by Classification and Seasonality" && (
        <>
          <AnomalyTable 
            windowName={windowName}
            selectedClassify={selectedClassify}
            setSelectedClassify={setSelectedClassify}
            selectedLevels={selectedLevels}
            setSelectedLevels={setSelectedLevels}
            setSelectedLevelsDict={setSelectedLevelsDict}
          />

          {/* Hàng ngang cho PieLevelChart và ValueSampleChart */}
          <div className="flex gap-4 mt-8">
            <div className="w-[60%]">
              <ValueSampleChart
                strategy={strategy}
                index={selectedIndex}
                windowName={windowName}
                windowSize={windowSize}
                fieldValue={selectedClassify}
                levels={selectedLevels}
              />
            </div>
            <div className="w-[40%]">
              <PieLevelChart selectedLevelsDict={selectedLevelsDict} />
            </div>
          </div>

          <TrendChart
            strategy={strategy}
            windowName={windowName}
            windowSize={windowSize}
            valueField={selectedClassify}
          />
        </>
      )}

      {strategy === "Detect Anomaly Frequency by Seasonality" && (
        <>
          <CountAnomalyTable 
            windowName={windowName}
            selectedClassify={selectedClassify}
            setSelectedClassify={setSelectedClassify}
          />
          <CountTrendChart
            windowName={windowName}
            windowSize={windowSize}
            selectedClassify={selectedClassify}
          />
        </>
      )}
    </div>
  );
}
