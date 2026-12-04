-- The first Compose setup already created these objects on existing volumes.
CREATE TABLE IF NOT EXISTS events (
    event_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL
);

CREATE TABLE IF NOT EXISTS seats (
    event_id integer NOT NULL REFERENCES events (event_id),
    seat_id integer NOT NULL CHECK (seat_id > 0),
    PRIMARY KEY (event_id, seat_id)
);

CREATE TABLE IF NOT EXISTS reservation_requests (
    request_id uuid PRIMARY KEY,
    event_id integer NOT NULL,
    seat_id integer NOT NULL,
    user_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('pending', 'confirmed', 'rejected')),
    FOREIGN KEY (event_id, seat_id) REFERENCES seats (event_id, seat_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS one_confirmation_per_seat
    ON reservation_requests (event_id, seat_id)
    WHERE status = 'confirmed';
