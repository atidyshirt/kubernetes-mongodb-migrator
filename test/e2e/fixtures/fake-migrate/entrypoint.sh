#!/bin/sh
# Fake migration image for e2e demos: honors the --direction/--version/
# --database contract described in DESIGN.md section G, but never actually
# touches MongoDB. Pass "shouldfail" as one of the trailing args to make the
# step exit non-zero, for exercising the rollback path.
echo "fake-migrate invoked with: $@"
for arg in "$@"; do
  if [ "$arg" = "shouldfail" ]; then
    echo "fake-migrate: simulating failure"
    exit 1
  fi
done
echo "fake-migrate: success"
exit 0
