package sensorData;

import interfaces.SensorsDataServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.random.RandomGenerator;

public class FakeSensorDataGenerator {

    private static final Logger log = LoggerFactory.getLogger(FakeSensorDataGenerator.class);
    private static final int POOL_SIZE = 1;
    private static final double ERROR_VALUE = -999.0;
    private final int sensorsCount;
    private final RandomGenerator random;
    private final ScheduledExecutorService dataGenerationThreadPool = Executors.newScheduledThreadPool(POOL_SIZE);
    private final SensorsDataServer sensorServer;
    private final long generationIntervalMillis;
    private volatile boolean running = false;


    public FakeSensorDataGenerator(SensorsDataServerImpl sensorsServer, int sensorsCount, long intervalMillis) {
        this.sensorServer = sensorsServer;
        this.sensorsCount = sensorsCount;
        this.random = new Random();
        this.generationIntervalMillis = intervalMillis;
    }

    public FakeSensorDataGenerator(RandomGenerator randomGenerator, SensorsDataServerImpl sensorsServer, int sensorsCount,
                                   long intervalMillis) {
        this.sensorServer = sensorsServer;
        this.sensorsCount = sensorsCount;
        this.random = randomGenerator;
        this.generationIntervalMillis = intervalMillis;
    }

    public void start() {
        if (!running) {
            running = true;
            log.info("Генератор данных запущен, отправка данных...");
            dataGenerationThreadPool.scheduleAtFixedRate(this::generateSensorDataAndSend, 1,
                    generationIntervalMillis, TimeUnit.MILLISECONDS);
        }
    }

    public void stop() {
        running = false;
        dataGenerationThreadPool.shutdownNow();
        try {
            if (!dataGenerationThreadPool.awaitTermination(1, TimeUnit.SECONDS)) {
                log.warn("Не удалось корректно остановить генератор");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void generateSensorDataAndSend() {
        try {
            SensorData data = generate();
            sensorServer.onReceive(data);
        } catch (Exception e) {
            log.error("Ошибка генерации данных", e);
        }
    }

    private SensorData generate() {
        try {
            String room = "Комната: " + random.nextInt(1, sensorsCount + 1);
            double value = isErrorMustOccurs() ? ERROR_VALUE : random.nextDouble();
            SensorData sensorData = new SensorData(LocalDateTime.now(), room, value);

            log.info("{} Сформированы новые данные датчика: {}", LocalDateTime.now(), sensorData);
            return sensorData;
        } catch (IllegalArgumentException e) {
            log.warn("Некорректные данные не будут отправлены: {}", e.getMessage());
            return null;
        }
    }

    private boolean isErrorMustOccurs() {
        return random.nextInt(10) == 0;
    }
}
