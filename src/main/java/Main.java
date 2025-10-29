import hm.SensorDataBufferedWriter;
import hm.SensorDataProcessorBuffered;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import processors.SensorDataProcessorCommon;
import processors.SensorDataProcessorErrors;
import processors.SensorDataProcessorRoom;
import sensorData.FakeSensorDataGenerator;
import sensorData.SensorDataProcessInFlowImpl;
import sensorData.SensorsDataQueueChannel;
import sensorData.SensorsDataServerImpl;

import java.util.concurrent.ScheduledExecutorService;

public class Main {
    private static final Logger log = LoggerFactory.getLogger(Main.class);
    private static final int SENSORS_DATA_QUEUE_CAPACITY = 1000;
    private static final int SENSORS_COUNT = 4;
    private static final String ALL_ROOMS_BINDING = "*";
    private static final String ROOM_NAME_BINDING = "Комната: 3";
    private static final int BUFFER_SIZE = 5;

    public static void main(String[] args) {
        log.info("Приложение запущено");

        try {
            //канал для передачи данных
            var sensorsDataChannel = new SensorsDataQueueChannel(SENSORS_DATA_QUEUE_CAPACITY);
            //получатель данные
            var sensorsDataServer = new SensorsDataServerImpl(sensorsDataChannel);
            //генератор данных
            var fakeSensorDataGenerator = new FakeSensorDataGenerator(sensorsDataServer, SENSORS_COUNT, 500);
            //потребитель данных
            var sensorDataProcessingFlow = new SensorDataProcessInFlowImpl(sensorsDataChannel);

            //подписка на данные
            sensorDataProcessingFlow.bindProcessor(ALL_ROOMS_BINDING, new SensorDataProcessorCommon());
            sensorDataProcessingFlow.bindProcessor(ALL_ROOMS_BINDING, new SensorDataProcessorErrors());
            sensorDataProcessingFlow.bindProcessor(ROOM_NAME_BINDING, new SensorDataProcessorRoom(ROOM_NAME_BINDING));
            sensorDataProcessingFlow.bindProcessor(ROOM_NAME_BINDING, new SensorDataProcessorBuffered(BUFFER_SIZE,
                    new SensorDataBufferedWriter("output/sensor_data.txt"), 5));

            fakeSensorDataGenerator.start(); // Запуск генератора данных
            sensorDataProcessingFlow.startProcessing();// Запуск обработки

            // Дать время на работу
            Thread.sleep(20000);
            log.info("Элементов в очереди: {}", sensorsDataChannel.getSensorsDataQueue().size());

            // Остановка
            fakeSensorDataGenerator.stop();
            sensorDataProcessingFlow.stopProcessing();
            log.info("Приложение завершено.");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Приложение прервано", e);
        } catch (Exception e) {
            log.error("Критическая ошибка", e);
        }
    }
}
