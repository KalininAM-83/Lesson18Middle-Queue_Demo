package interfaces;

public interface SensorDataProcessInFlow {
    void startProcessing();
    void stopProcessing();
    void bindProcessor(String roomPattern, SensorsDataProcessor processor);
}
