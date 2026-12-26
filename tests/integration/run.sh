#!/bin/sh
# Temporary diagnostics: show the end of the log as annotations.
set -u
cd "$(dirname "$0")/../.."

(
    set -e
    env -u KAFKA_BOOTSTRAP_SERVERS -u KAFKA_SASL_USERNAME -u KAFKA_SASL_PASSWORD \
        -u KAFKA_SSL_CA_LOCATION -u TEST_DATABASE_URL -u TEST_REDIS_URL -u TZ \
        python -m pytest -q -p no:cacheprovider --cov=app --cov-report=

    python -m pytest tests/integration -q --tb=short -p no:cacheprovider \
        --cov=app --cov-append --cov-report=term-missing:skip-covered \
        --cov-fail-under=98 "$@"
) > /tmp/log 2>&1
status=$?
cat /tmp/log

{
    grep -E '^(FAILED|ERROR|TOTAL|E  )|passed|Required test coverage' /tmp/log | head -40
    echo ----
    grep -A60 -E '^_{5,} ' /tmp/log | head -60
    echo ----
    sed -n '/^Name /,$p' /tmp/log | head -60
} | cut -c1-200 | awk '
    { block = block $0 "%0A" }
    NR % 18 == 0 { print "::notice title=log " ++n "::" block; block = "" }
    END { if (block != "") print "::notice title=log " ++n "::" block }'
exit "$status"
