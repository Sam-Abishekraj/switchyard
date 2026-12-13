#!/bin/sh
set -eu
data_dir=$(dirname "${DATABASE_PATH:-/data/switchyard.db}")
mkdir -p "$data_dir"
chown -R switchyard:switchyard "$data_dir"
exec runuser -u switchyard -- uvicorn switchyard.main:app --host 0.0.0.0 --port 8000
