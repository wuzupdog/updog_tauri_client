# Changelog

## 0.3.1

- Add a global `with_hostname(...)` override for error and metric resource metadata.

## 0.3.0

- Add bounded custom metric delivery to `/api/v1/metrics`.

## 0.2.0

- Make error and deployment capture non-blocking through a bounded in-memory worker queue.
- Bulk error notices and add stable event/request IDs, occurrence timestamps, and shared resource metadata.
- Add classified retries, `Retry-After`, full-jitter backoff, 413 splitting, delivery counters, and bounded flush/shutdown APIs.
