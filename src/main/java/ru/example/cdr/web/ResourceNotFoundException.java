package ru.example.cdr.web;

/** Сообщает об отсутствии запрошенного ресурса. */
public class ResourceNotFoundException extends RuntimeException {

    /** Создаёт исключение с сообщением об отсутствующем ресурсе. */
    public ResourceNotFoundException(String message) {
        super(message);
    }
}
