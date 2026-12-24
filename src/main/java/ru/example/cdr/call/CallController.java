package ru.example.cdr.call;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/** Обрабатывает REST-запросы на получение списка последних звонков. */
@RestController
@RequestMapping("/api/calls")
public class CallController {

    private final CallQueryService calls;

    /** Инициализирует контроллер сервисом чтения звонков. */
    public CallController(CallQueryService calls) {
        this.calls = calls;
    }

    /** Возвращает последние обработанные звонки с учётом фильтра по абоненту и указанного лимита. */
    @GetMapping
    public List<CallView> recent(@RequestParam(required = false) @Size(max = 32) @Pattern(regexp = "(?s).*\\S.*")
                                 String subscriberId,
                                 @RequestParam(defaultValue = "50") @Positive @Max(100) int limit) {
        return calls.recent(subscriberId, limit);
    }
}
