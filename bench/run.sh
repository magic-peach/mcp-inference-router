#!/usr/bin/env bash
# Fires mixed requests at mock backends and prints a Markdown results table.
# Usage: bench/run.sh [--requests 500] [--concurrency 25]
set -euo pipefail
cd "$(dirname "$0")/.."
exec cargo run --quiet --release --example bench -- "$@"
