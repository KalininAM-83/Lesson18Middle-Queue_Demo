package sensorData;

import interfaces.SensorDataProcessInFlow;
import interfaces.SensorsDataChannel;
import interfaces.SensorsDataProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class SensorDataProcessInFlowImpl implements SensorDataProcessInFlow {
    private static final Logger log = LoggerFactory.getLogger(SensorDataProcessInFlowImpl.class);
    public static final int POLLING_TIMEOUT = 5;
    public static final int DATA_PROCESS_THREAD_POOL_SIZE = 3;
    private final Map<String, List<SensorsDataProcessor>> bindings = new ConcurrentHashMap<>();
    private final AtomicBoolean pollingInProgress = new AtomicBoolean(false);
    private final ExecutorService pollingThreadPool = Executors.newFixedThreadPool(3);
    private final ExecutorService dataProcessThreadPool = Executors.newFixedThreadPool(DATA_PROCESS_THREAD_POOL_SIZE);
    private final SensorsDataChannel sensorsDataChannel;

    public SensorDataProcessInFlowImpl(SensorsDataQueueChannel sensorsDataChannel) {
        this.sensorsDataChannel = sensorsDataChannel;
    }

    @Override
    public void startProcessing() {
        log.info("Запуск обработки данных");
        pollingInProgress.set(true);
        pollingThreadPool.submit(this::pollQueue);
    }

    @Override
    public void stopProcessing() {
        log.info("Остановка обработки данных");
        pollingInProgress.set(false);
    }

    @Override
    public void bindProcessor(String roomPattern, SensorsDataProcessor processor) {
        if ("+".equals(roomPattern)) {
            var processors = bindings.computeIfAbsent("+", k -> new ArrayList<>());
            processors.add(processor);
            log.info("Подписан обработчик: {}", processor.getClass().getSimpleName());
        } else {
            var roomProcessors = bindings.computeIfAbsent(roomPattern, k -> new ArrayList<>());
            roomProcessors.add(processor);
        }
    }

    private void pollQueue() {
        while (pollingInProgress.get() || !sensorsDataChannel.isEmpty()) {
            try {
                var sensorData = sensorsDataChannel.take(POLLING_TIMEOUT, TimeUnit.SECONDS);

                if (sensorData != null) {
                    dataProcessThreadPool.submit(() -> {
                        processData(sensorData);
                    });
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.error("Ошибка в процессе обработки данных", e);
            }
        }
        doShutdown();
    }

    private void processData(SensorData sensorData) {
        if (sensorData == null) return;
        try {
            var actualProcessors = new ArrayList<>(bindings.getOrDefault("+", new ArrayList<>()));
            actualProcessors.addAll(bindings.getOrDefault(sensorData.room(), new ArrayList<>()));

            log.info("Обрабатываем данные: {}", sensorData);
            log.info("Найдено обработчиков: {}", actualProcessors.size());

            for (var processor : actualProcessors) {
                log.info("Вызывается обработчик: {}", processor.getClass().getSimpleName());
                processor.process(sensorData);
            }
        } catch (Exception e) {
            log.error("Ошибка в процессе обработки показаний датчика", e);
        }
    }

    private void doShutdown() {
        log.info("Завершение обработки данных");
        bindings.values().stream()
                .flatMap(Collection::stream)
                .forEach(this::fireProcessorShutdownEvent);
        dataProcessThreadPool.shutdown();
        pollingThreadPool.shutdown();

        try {
            if (!dataProcessThreadPool.awaitTermination(10, TimeUnit.SECONDS)) {
                dataProcessThreadPool.shutdownNow();
            }
            if (!pollingThreadPool.awaitTermination(10, TimeUnit.SECONDS)) {
                pollingThreadPool.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Прервано ожидание завершения потоков", e);
        }
    }

    private void fireProcessorShutdownEvent(SensorsDataProcessor processor) {
        try {
            processor.onProcessingEnd();
        } catch (Exception e) {
            log.error("Ошибка в процессе завершающих действий процессора", e);
        }
    }
}
