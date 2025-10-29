package hm;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import sensorData.SensorData;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.List;

public class SensorDataBufferedWriter {
    private static final Logger log = LoggerFactory.getLogger(SensorDataBufferedWriter.class);
    private final Path filePath;

    public SensorDataBufferedWriter(String filePath) {
        this.filePath = Paths.get(filePath);
    }

    public void writeBufferedData(List<SensorData> dataBuffer) {
        if (dataBuffer == null || dataBuffer.isEmpty()) {
            log.warn("Нет данных для записи");
            return;
        }

        try {
            // Создаем директории, если они не существуют
            Files.createDirectories(filePath.getParent());

            // Записываем данные в файл (добавляем к существующим)
            Files.write(
                    filePath,
                    dataBuffer.stream().map(SensorData::toString).toList(),
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND
            );

            log.info("Успешно записано {} элементов в файл {}", dataBuffer.size(), filePath);
        } catch (IOException e) {
            log.error("Ошибка записи данных в файл {}", filePath, e);
        }
    }
}
