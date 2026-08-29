#!/bin/bash
# Compiles all Java sources. No build tool, no external dependencies -
# just javac. This project intentionally has zero third-party libraries.
set -e
cd "$(dirname "$0")/.."
rm -rf bin
mkdir -p bin
javac -d bin src/main/java/raftkv/*.java
echo "Build OK -> bin/"
