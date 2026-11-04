INSERT INTO airlines (id, iata_code, name) VALUES
    ('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', 'SU', 'Aeroflot'),
    ('bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', 'S7', 'S7 Airlines');

INSERT INTO airports (iata_code, name, city) VALUES
    ('SVO', 'Sheremetyevo', 'Moscow'),
    ('VKO', 'Vnukovo', 'Moscow'),
    ('LED', 'Pulkovo', 'Saint Petersburg'),
    ('AER', 'Sochi', 'Sochi');

INSERT INTO flights (
    id, flight_number, airline_id, origin, destination,
    departure_time, arrival_time, total_seats, available_seats, price, status
) VALUES
    (
        '11111111-1111-1111-1111-111111111111',
        'SU1234',
        'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
        'SVO', 'LED',
        '2026-04-01 08:00:00+00',
        '2026-04-01 09:30:00+00',
        180, 180, 4500.00, 'SCHEDULED'
    ),
    (
        '22222222-2222-2222-2222-222222222222',
        'SU1235',
        'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
        'LED', 'SVO',
        '2026-04-01 12:00:00+00',
        '2026-04-01 13:30:00+00',
        180, 180, 4300.00, 'SCHEDULED'
    ),
    (
        '33333333-3333-3333-3333-333333333333',
        'S71022',
        'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb',
        'VKO', 'LED',
        '2026-04-01 10:15:00+00',
        '2026-04-01 11:50:00+00',
        140, 140, 3900.00, 'SCHEDULED'
    ),
    (
        '44444444-4444-4444-4444-444444444444',
        'SU1234',
        'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
        'SVO', 'LED',
        '2026-04-02 08:00:00+00',
        '2026-04-02 09:30:00+00',
        180, 180, 4700.00, 'SCHEDULED'
    ),
    (
        '55555555-5555-5555-5555-555555555555',
        'SU1999',
        'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
        'SVO', 'LED',
        '2026-04-01 18:00:00+00',
        '2026-04-01 19:30:00+00',
        180, 180, 4100.00, 'CANCELLED'
    ),
    (
        '66666666-6666-6666-6666-666666666666',
        'S72001',
        'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb',
        'SVO', 'AER',
        '2026-04-01 06:00:00+00',
        '2026-04-01 08:40:00+00',
        2, 2, 1000.00, 'SCHEDULED'
    );
