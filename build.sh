#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
build="$(mktemp -d)"
trap 'rm -rf "$build"' EXIT
mkdir -p target
compile=(javac)
if ! command -v javac >/dev/null 2>&1; then compile=(java -m jdk.compiler/com.sun.tools.javac.Main); fi
"${compile[@]}" -source 21 -target 21 -d "$build" $(find src/main/java -name '*.java')
if command -v jar >/dev/null 2>&1; then
  jar --create --file target/jdbc-inbox-preview.jar -C "$build" .
else
  # A jar is a ZIP archive; this fallback does not require the JDK jar launcher.
  rm -f target/jdbc-inbox-preview.jar
  archive="$PWD/target/jdbc-inbox-preview.jar"
  (cd "$build" && zip -q -r "$archive" .)
fi
printf 'Built target/jdbc-inbox-preview.jar\n'
