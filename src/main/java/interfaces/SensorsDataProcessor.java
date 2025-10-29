package interfaces;

import sensorData.SensorData;

public interface SensorsDataProcessor {

    void process(SensorData sensorData);

    void onProcessingEnd();
}
