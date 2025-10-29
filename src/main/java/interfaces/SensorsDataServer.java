package interfaces;

import sensorData.SensorData;

public interface SensorsDataServer {
    void onReceive(SensorData sensorData);
}
