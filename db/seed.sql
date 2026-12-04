INSERT INTO events (name)
SELECT 'Flash Crowd Demo'
WHERE NOT EXISTS (SELECT 1 FROM events WHERE name = 'Flash Crowd Demo');

INSERT INTO seats (event_id, seat_id)
SELECT event_id, 1
FROM events
WHERE name = 'Flash Crowd Demo'
ORDER BY event_id
LIMIT 1
ON CONFLICT (event_id, seat_id) DO NOTHING;
