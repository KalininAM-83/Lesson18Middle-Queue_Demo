package hm;

import interfaces.SensorsDataProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import sensorData.SensorData;

import java.util.*;
import java.util.concurrent.*;

public class SensorDataProcessorBuffered implements SensorsDataProcessor{
    private static final Logger log = LoggerFactory.getLogger(SensorDataProcessorBuffered.class);
    private final int bufferSize;
    private final SensorDataBufferedWriter writer;
    private final List<SensorData> dataBuffer = new CopyOnWriteArrayList<>();

    private final ScheduledExecutorService flushScheduler = Executors.newSingleThreadScheduledExecutor();

    public SensorDataProcessorBuffered(int bufferSize, SensorDataBufferedWriter writer, long flushIntervalSec) {
        this.bufferSize = bufferSize;
        this.writer = writer;
        flushScheduler.scheduleAtFixedRate(this::flush, flushIntervalSec, flushIntervalSec, TimeUnit.SECONDS);
    }


    @Override
    public synchronized void process(SensorData sensorData) {
        if (sensorData == null) {
            log.warn("Получены null-данные, пропуск...");
            return;
        }

        log.info("Добавление данных в буфер: {}", sensorData);
        dataBuffer.add(sensorData);

        // Проверка на заполнение буфера
        if (dataBuffer.size() >= bufferSize) {
            flush();
        }
    }

    public synchronized void flush() {
        log.info("Запись буфера в файл");
        List<SensorData> sortedData;
        synchronized (dataBuffer) {
            sortedData = sortBufferData(dataBuffer);
            dataBuffer.clear(); // Очищаем буфер сразу после копирования
        }
        if (!sortedData.isEmpty()) {
            try {
                writer.writeBufferedData(sortedData);
            } catch (Exception e) {
                log.error("Ошибка в процессе записи буфера", e);
            }
        }
    }

    private List<SensorData> sortBufferData(List<SensorData> buffer) {
        List<SensorData> list = new ArrayList<>(buffer);
        list.sort(Comparator.comparing(SensorData::measurementTime));
        return list;
    }

    @Override
    public void onProcessingEnd() {
        log.info("Завершение обработки данных");
        flushScheduler.shutdown();
        flush();
    }
}
