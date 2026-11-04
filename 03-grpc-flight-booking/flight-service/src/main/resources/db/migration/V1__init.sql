CREATE TYPE flight_status AS ENUM ('SCHEDULED', 'DEPARTED', 'CANCELLED', 'COMPLETED');
CREATE TYPE reservation_status AS ENUM ('ACTIVE', 'RELEASED', 'EXPIRED');

CREATE TABLE airlines (
    id UUID PRIMARY KEY,
    iata_code CHAR(2) NOT NULL UNIQUE,
    name VARCHAR(255) NOT NULL
);

CREATE TABLE airports (
    iata_code CHAR(3) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    city VARCHAR(255) NOT NULL
);

CREATE TABLE flights (
    id UUID PRIMARY KEY,
    flight_number VARCHAR(8) NOT NULL,
    airline_id UUID NOT NULL REFERENCES airlines (id),
    origin CHAR(3) NOT NULL REFERENCES airports (iata_code),
    destination CHAR(3) NOT NULL REFERENCES airports (iata_code),
    departure_time TIMESTAMPTZ NOT NULL,
    arrival_time TIMESTAMPTZ NOT NULL,
    departure_date DATE GENERATED ALWAYS AS ((departure_time AT TIME ZONE 'UTC')::date) STORED,
    total_seats INTEGER NOT NULL CHECK (total_seats > 0),
    available_seats INTEGER NOT NULL CHECK (available_seats >= 0),
    price DECIMAL(12, 2) NOT NULL CHECK (price > 0),
    status flight_status NOT NULL,
    UNIQUE (flight_number, departure_date),
    CHECK (origin <> destination),
    CHECK (available_seats <= total_seats),
    CHECK (arrival_time > departure_time)
);

CREATE INDEX idx_flights_search ON flights (origin, destination, departure_date, status);

CREATE TABLE seat_reservations (
    id UUID PRIMARY KEY,
    flight_id UUID NOT NULL REFERENCES flights (id),
    booking_id UUID NOT NULL UNIQUE,
    seat_count INTEGER NOT NULL CHECK (seat_count > 0),
    status reservation_status NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_seat_reservations_flight ON seat_reservations (flight_id);

CREATE FUNCTION set_updated_at() RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$;

CREATE TRIGGER seat_reservations_set_updated_at
    BEFORE UPDATE ON seat_reservations
    FOR EACH ROW
    EXECUTE FUNCTION set_updated_at();
