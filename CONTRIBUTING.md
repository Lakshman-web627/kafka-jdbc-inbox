# Contributing

This is an early preview. Genuine bug reports and contributions are welcome.

- Describe reproducible behavior, expected behavior, Java and PostgreSQL versions, and minimal sanitized examples.
- Explain design trade-offs for API changes. Add regression tests and run the offline tests plus PostgreSQL integration when JDBC behavior changes.
- Retain the same-transaction contract, rollback on failures, and post-commit acknowledgment. Never add secrets, employer code, production data, confidential identifiers, or generated fake activity.
- Maintain attribution and use only code you have the right to contribute. Contributions must be compatible with the Apache-2.0 license.
- A maintainer reviews the code before merge; CI alone does not replace review. Do not approve or merge AI-generated PRs without validating behavior.
