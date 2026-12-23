#!/usr/bin/env bash
# Runs the same parts as `airflow standalone`, but the scheduler starts only once the
# API server answers. After a Docker restart, standalone let the scheduler launch a
# missed run before port 8080 was up, and the task failed with "Connection refused".
set -euo pipefail

airflow db migrate
airflow api-server --port 8080 &

until python -c "import urllib.request as u; u.urlopen('http://localhost:8080/api/v2/monitor/health', timeout=2)" 2>/dev/null; do
    sleep 2
done
echo "start.sh: API server is up, starting the scheduler"

airflow dag-processor &
airflow triggerer &
airflow scheduler &

# If any part stops, stop the container so Docker restarts all of it.
wait -n
exit 1
