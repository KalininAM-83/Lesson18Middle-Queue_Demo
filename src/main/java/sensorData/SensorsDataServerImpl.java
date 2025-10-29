package sensorData;

import interfaces.SensorsDataChannel;
import interfaces.SensorsDataServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.Objects;

public final class SensorsDataServerImpl implements SensorsDataServer {
    private static final Logger log = LoggerFactory.getLogger(SensorsDataServerImpl.class);
    private final SensorsDataChannel sensorsDataChannel;

    public SensorsDataServerImpl(SensorsDataQueueChannel sensorsDataChannel) {
        this.sensorsDataChannel = Objects.requireNonNull(sensorsDataChannel);
    }

    @Override
    public void onReceive(SensorData sensorData) {
        log.debug("получены данные: {}", sensorData);
        try {
            sensorsDataChannel.push(sensorData);
        } catch (Exception e) {
            log.error("Ошибка обработки данных: {}", sensorData, e);
            throw new RuntimeException("Ошибка обработки данных", e);
        }
    }
}
