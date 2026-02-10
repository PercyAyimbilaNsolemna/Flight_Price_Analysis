CREATE TABLE IF NOT EXISTS flight_price_staging (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,

    batch_id VARCHAR(64) NOT NULL,
    ingestion_date DATE NOT NULL,
    row_checksum CHAR(32) NOT NULL UNIQUE,

    airline VARCHAR(100) NOT NULL,

    source_code VARCHAR(10) NOT NULL,
    source_name VARCHAR(255) NOT NULL,

    destination_code VARCHAR(10) NOT NULL,
    destination_name VARCHAR(255) NOT NULL,

    departure_datetime DATETIME NOT NULL,
    arrival_datetime DATETIME NOT NULL,

    duration_hours DECIMAL(5,2),
    stopovers VARCHAR(20),
    aircraft_type VARCHAR(100),

    travel_class VARCHAR(20),
    booking_source VARCHAR(50),

    base_fare_bdt DECIMAL(10,2),
    tax_surcharge_bdt DECIMAL(10,2),
    total_fare_bdt DECIMAL(10,2),

    seasonality VARCHAR(20),
    days_before_departure INT,

    load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    UNIQUE KEY uq_flight_row (row_checksum, batch_id),
    INDEX idx_flight_ingestion_date (ingestion_date)

) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;



CREATE TABLE IF NOT EXISTS flight_price_quarantine (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,

    raw_payload JSON NOT NULL,
    error_reason VARCHAR(255) NOT NULL,

    batch_id VARCHAR(64) NOT NULL,
    ingestion_date DATE NOT NULL,

    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    INDEX idx_quarantine_batch (batch_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

