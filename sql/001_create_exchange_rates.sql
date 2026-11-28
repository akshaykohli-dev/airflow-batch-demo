CREATE TABLE IF NOT EXISTS exchange_rates (
    rate_date  date          NOT NULL,
    base       char(3)       NOT NULL,
    currency   char(3)       NOT NULL,
    rate       numeric(18,8) NOT NULL,
    loaded_at  timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (rate_date, base, currency)
);
