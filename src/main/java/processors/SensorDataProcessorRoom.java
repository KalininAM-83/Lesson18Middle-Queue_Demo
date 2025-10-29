package processors;

import interfaces.SensorsDataProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import sensorData.SensorData;

public class SensorDataProcessorRoom implements SensorsDataProcessor {
    private static final Logger log = LoggerFactory.getLogger(SensorDataProcessorRoom.class);
    private final String targetRoom;


    public SensorDataProcessorRoom(String roomNameBinding) {
        this.targetRoom = roomNameBinding;
    }

    @Override
    public void process(SensorData sensorData) {
        if (sensorData.room().equals(targetRoom)) {
            log.info("Обработка данных для комнаты '{}': {}", targetRoom, sensorData);
        } else {
            log.debug("Пропуск данных для комнаты '{}': {}", targetRoom, sensorData);
        }
    }

    @Override
    public void onProcessingEnd() {
        log.info("Завершение обработки данных для комнаты '{}'", targetRoom);
    }
}
