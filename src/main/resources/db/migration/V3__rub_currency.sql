-- В MVP поддерживается только RUB, поэтому валюта зафиксирована CHECK-ограничением
-- (суммы хранятся в копейках без курсов и мультивалютной логики).
ALTER TABLE tariff ADD CONSTRAINT tariff_currency_rub CHECK (currency = 'RUB');
