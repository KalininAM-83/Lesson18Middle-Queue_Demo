package interfaces;

import sensorData.SensorData;
import java.util.concurrent.TimeUnit;

public interface SensorsDataChannel {
    public void push(SensorData sensorData);

    public boolean isEmpty();

    public SensorData take(long timeout, TimeUnit unit) throws InterruptedException;
}
