package ru.example.cdr.tariff;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Size;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/** Обрабатывает REST-запросы на чтение, создание и обновление тарифов. */
@RestController
@RequestMapping("/api/tariffs")
public class TariffController {

    private final TariffService tariffs;

    /** Инициализирует контроллер сервисом тарифов. */
    public TariffController(TariffService tariffs) {
        this.tariffs = tariffs;
    }

    /** Возвращает список тарифов. */
    @GetMapping
    public List<TariffView> list() {
        return tariffs.list();
    }

    /** Создаёт тариф или обновляет параметры существующего тарифа. */
    @PostMapping
    public TariffView upsert(@Valid @RequestBody TariffRequest request) {
        return tariffs.upsert(request);
    }

    /** Возвращает тариф по коду. */
    @GetMapping("/{code}")
    public TariffView get(@PathVariable @Size(max = 32) String code) {
        return tariffs.get(code);
    }
}
