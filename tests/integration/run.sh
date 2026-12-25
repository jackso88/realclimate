#!/bin/sh
# Run the unit and then the integration tests and report their joint branch
# coverage, which must not drop below 80 %. Extra arguments go to the
# integration run of pytest.
set -eu
cd "$(dirname "$0")/../.."

# Unit tests must not see the live services of the test environment.
env -u KAFKA_BOOTSTRAP_SERVERS -u KAFKA_SASL_USERNAME -u KAFKA_SASL_PASSWORD \
    -u KAFKA_SSL_CA_LOCATION -u TEST_DATABASE_URL -u TEST_REDIS_URL -u TZ \
    python -m pytest -q -p no:cacheprovider --cov=app --cov-report=

python -m pytest tests/integration -v -p no:cacheprovider \
    --cov=app --cov-append --cov-report=term-missing:skip-covered \
    --cov-fail-under=80 "$@"

python -m coverage report --show-missing --skip-covered | awk '
    { block = block $0 "%0A" }
    NR % 12 == 0 { print "::notice title=coverage " ++n "::" block; block = "" }
    END { if (block != "") print "::notice title=coverage " ++n "::" block }'
