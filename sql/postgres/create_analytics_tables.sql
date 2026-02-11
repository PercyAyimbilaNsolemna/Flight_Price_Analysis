CREATE SCHEMA IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.flight_prices (
    id BIGSERIAL PRIMARY KEY,

    batch_id VARCHAR(64) NOT NULL,

    airline VARCHAR(100),

    source_code VARCHAR(10),
    destination_code VARCHAR(10),

    base_fare NUMERIC(10,2),
    tax_surcharge NUMERIC(10,2),
    total_fare NUMERIC(10,2),

    travel_date DATE,
    travel_class VARCHAR(20),

    season VARCHAR(20),
    is_peak_season BOOLEAN,

    days_before_departure INT,

    load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_flight_prices_airline
ON analytics.flight_prices (airline);

CREATE INDEX IF NOT EXISTS idx_flight_prices_route
ON analytics.flight_prices (source_code, destination_code);

CREATE INDEX IF NOT EXISTS idx_flight_prices_travel_date
ON analytics.flight_prices (travel_date);


CREATE TABLE IF NOT EXISTS analytics.avg_fare_by_airline (
    batch_id VARCHAR(64) NOT NULL,
    airline VARCHAR(100),
    avg_fare NUMERIC(10,2),
    record_date DATE DEFAULT CURRENT_DATE,
    CONSTRAINT uq_avg_fare_batch_airline UNIQUE (batch_id, airline)
);

CREATE TABLE IF NOT EXISTS analytics.seasonal_fare_stats (
    batch_id VARCHAR(64) NOT NULL,
    season VARCHAR(20),
    avg_fare NUMERIC(10,2),
    record_date DATE DEFAULT CURRENT_DATE,
    CONSTRAINT uq_seasonal_batch_season UNIQUE (batch_id, season)
);

CREATE TABLE IF NOT EXISTS analytics.booking_count_by_airline (
    batch_id VARCHAR(64) NOT NULL,
    airline VARCHAR(100),
    booking_count INT,
    record_date DATE DEFAULT CURRENT_DATE,
    CONSTRAINT uq_booking_batch_airline UNIQUE (batch_id, airline)
);

CREATE TABLE IF NOT EXISTS analytics.popular_routes (
    batch_id VARCHAR(64) NOT NULL,
    source_city VARCHAR(100),
    destination_city VARCHAR(100),
    booking_count INT,
    record_date DATE DEFAULT CURRENT_DATE,
    CONSTRAINT uq_routes_batch UNIQUE (batch_id, source_city, destination_city)
);
