package processors;

import interfaces.SensorsDataProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import sensorData.SensorData;

public class SensorDataProcessorErrors implements SensorsDataProcessor {
    private static final Logger log = LoggerFactory.getLogger(SensorDataProcessorErrors.class);
    private int errorCount = 0;

    @Override
    public void process(SensorData sensorData) {
        if (sensorData.value() == null || Double.isNaN(sensorData.value())) {
            log.warn("Ошибка в данных: {}", sensorData);
            errorCount++;
        }
    }

    @Override
    public void onProcessingEnd() {
        log.info("Обработка завершена. Обнаружено {} ошибок", errorCount);
    }
}
