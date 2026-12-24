package ru.example.cdr.account;

/** Представляет счёт абонента и его текущий баланс в ответе API. */
public record AccountView(String subscriberId, long balanceMinor) {
}
