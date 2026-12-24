package ru.example.cdr.account;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Обрабатывает REST-запросы на создание, чтение и пополнение счетов абонентов. */
@RestController
@RequestMapping("/api/accounts")
public class AccountController {

    private final AccountService accounts;

    /** Инициализирует контроллер сервисом счетов. */
    public AccountController(AccountService accounts) {
        this.accounts = accounts;
    }

    /** Создаёт счёт или устанавливает новый баланс существующего счёта. */
    @PostMapping
    public AccountView upsert(@Valid @RequestBody AccountRequest request) {
        return accounts.upsert(request);
    }

    /** Возвращает счёт и баланс указанного абонента. */
    @GetMapping("/{subscriberId}")
    public AccountView get(@PathVariable @NotBlank @Size(max = 32) String subscriberId) {
        return accounts.get(subscriberId);
    }

    /** Пополняет счёт указанного абонента и возвращает обновлённый баланс. */
    @PostMapping("/{subscriberId}/top-up")
    public AccountView topUp(@PathVariable @NotBlank @Size(max = 32) String subscriberId,
                             @Valid @RequestBody TopUpRequest request) {
        return accounts.topUp(subscriberId, request);
    }
}
