#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
build="$(mktemp -d)"
trap 'rm -rf "$build"' EXIT
compile=(javac)
if ! command -v javac >/dev/null 2>&1; then compile=(java -m jdk.compiler/com.sun.tools.javac.Main); fi
"${compile[@]}" -source 21 -target 21 -d "$build" $(find src/main/java src/test/java -name '*.java')
java -ea -cp "$build" io.github.jdbcinbox.TransactionalInboxTest
if [[ "${RUN_POSTGRES_TESTS:-}" == 1 ]]; then
  : "${PG_JDBC_JAR:?set PG_JDBC_JAR to an installed PostgreSQL driver jar}"
  java -ea -cp "$build:$PG_JDBC_JAR" io.github.jdbcinbox.PostgresIntegrationTest
fi
