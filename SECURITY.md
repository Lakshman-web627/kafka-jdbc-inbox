# Security

Early preview; no supported stable release or dedicated disclosure channel yet. Do not disclose vulnerabilities publicly; private vulnerability reporting is a planned improvement. Do not post credentials, proprietary examples, PII or detailed vulnerability reports publicly.

The inbox does not authenticate event senders. Restrict database permissions to required tables, use TLS and normal credentials management, sanitize logging, and avoid retaining raw payloads. Prevent arbitrary callers from selecting privileged consumer scopes. Configure bounded retries and database connection/statement timeouts. Treat payload conflict as a potentially serious integrity error. Do not use this preview for production financial or other high-consequence transactions without independent review and integration tests.
