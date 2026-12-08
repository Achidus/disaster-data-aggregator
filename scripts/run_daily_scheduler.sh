#!/bin/bash

PROJECT_DIR="/Users/macbookpro/Documents/disaster-data-aggregator"

cd "$PROJECT_DIR" || exit 1

set -a
source "$PROJECT_DIR/.env.scheduler"
set +a

exec "$PROJECT_DIR/venv/bin/python" \
    "$PROJECT_DIR/src/scheduler.py"
