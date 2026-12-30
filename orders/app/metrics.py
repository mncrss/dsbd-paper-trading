from prometheus_client import Counter, Gauge, Histogram

ORDERS_BY_STATUS = Counter(
    "orders_total",
    "Numero totale di ordini per stato/esito",
    ["status"],
)

ORDER_LATENCY_SECONDS = Histogram(
    "orders_processing_duration_seconds",
    "Tempo trascorso tra la creazione (202 Accepted) e l'esito finale dell'ordine",
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0),
)

CB_STATE = Gauge(
    "circuit_breaker_state",
    "Stato del circuit breaker (0=CLOSED, 1=HALF_OPEN, 2=OPEN)",
    ["service", "target"],
)

CB_OPENINGS = Counter(
    "circuit_breaker_openings_total",
    "Numero di volte che il circuit breaker si Ã¨ aperto",
    ["service", "target"],
)