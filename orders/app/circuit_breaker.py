import time
import threading
from app.metrics import CB_OPENINGS, CB_STATE

STATE_TO_NUM = {
    "CLOSED": 0,
    "HALF_OPEN": 1,
    "OPEN": 2,
}

class CircuitBreakerOpenException(Exception):
    pass

class CircuitBreaker:
    def __init__(self, service, target, failure_threshold=5, recovery_timeout=30, expected_exception=Exception):
        self.service = service
        self.target = target
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.expected_exception = expected_exception
        self.failure_count = 0
        self.last_failure_time = None
        self.state = "CLOSED"
        self.lock = threading.Lock()

        CB_STATE.labels(service=self.service, target=self.target).set(STATE_TO_NUM[self.state])

    def _set_state(self, new_state):
        if self.state != new_state:
            self.state = new_state
            CB_STATE.labels(service=self.service, target=self.target).set(STATE_TO_NUM[new_state])
            if new_state == "OPEN":
                CB_OPENINGS.labels(service=self.service, target=self.target).inc()

    def call(self, func, *args, **kwargs):
        with self.lock:
            if self.state == "OPEN":
                time_since_failure = time.time() - self.last_failure_time
                if time_since_failure > self.recovery_timeout:
                    self._set_state("HALF_OPEN")
                else:
                    raise CircuitBreakerOpenException("Circuit is open. Call denied.")

            try:
                result = func(*args, **kwargs)
            except self.expected_exception as e:
                self.failure_count += 1
                self.last_failure_time = time.time()
                if self.failure_count >= self.failure_threshold or self.state == "HALF_OPEN":
                    self._set_state("OPEN")
                raise e
            else:
                if self.state == "HALF_OPEN":
                    self._set_state("CLOSED")
                    self.failure_count = 0
                return result