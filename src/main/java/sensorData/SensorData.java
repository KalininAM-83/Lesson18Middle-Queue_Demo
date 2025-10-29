package sensorData;

import java.time.LocalDateTime;

public record SensorData(LocalDateTime measurementTime, String room, Double value) {

    public SensorData {
        if (measurementTime == null) {
            throw new IllegalArgumentException("measurementTime не может быть null");
        }
        if (room == null || room.trim().isEmpty()) {
            throw new IllegalArgumentException("room не может быть пустым");
        }
        if (value == null || Double.isNaN(value)) {
            throw new IllegalArgumentException("value должно быть числом");
        }
    }

    @Override
    public String toString() {
        return String.format("%s,%s,%s", measurementTime, room, value);
    }
}
