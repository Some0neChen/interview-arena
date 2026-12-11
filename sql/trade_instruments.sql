CREATE TABLE IF NOT EXISTS trade_instruments (
    symbol VARCHAR(32) NOT NULL,
    display_name VARCHAR(255) NOT NULL,
    description VARCHAR(1024) NOT NULL,
    metadata_version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
        ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (symbol),
    CONSTRAINT chk_symbol_non_empty 
        CHECK (CHAR_LENGTH(symbol) > 0)
) ENGINE=InnoDB
    DEFAULT CHARSET=utf8mb4
    COLLATE=utf8mb4_0900_bin; 