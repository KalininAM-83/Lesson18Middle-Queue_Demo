package processors;

import interfaces.SensorsDataProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import sensorData.SensorData;

public class SensorDataProcessorCommon implements SensorsDataProcessor {
    private static final Logger log = LoggerFactory.getLogger(SensorDataProcessorCommon.class);

    @Override
    public void process(SensorData sensorData) {
        log.info("Получены данные: {}", sensorData);
        System.out.println("Обработка данных: " + sensorData.measurementTime() + " | " +
                sensorData.room() + " | " + sensorData.value());
    }

    @Override
    public void onProcessingEnd() {
        log.info("Завершение обработки данных для общего процессора");
    }
}
