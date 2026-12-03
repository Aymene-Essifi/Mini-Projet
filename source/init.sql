CREATE TABLE IF NOT EXISTS public.sensor_events (
    id UUID PRIMARY KEY,
    run_id TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL,
    vibration_mm_s DOUBLE PRECISION NOT NULL,
    pressure_bar DOUBLE PRECISION NOT NULL,
    load_pct DOUBLE PRECISION NOT NULL,
    operating_hours DOUBLE PRECISION NOT NULL,
    failure_next_24h BOOLEAN NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_sensor_events_event_time
    ON public.sensor_events (event_time);
