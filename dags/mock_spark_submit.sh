#!/bin/bash
# Mock spark-submit wrapper

echo "Mocking Spark Submit with args: $@"

for arg in "$@"; do
    if [[ "$arg" == *"fail"* ]]; then
        echo "DELIBERATE FAILURE triggered for argument: $arg"
        exit 1
    fi
done

echo "SUCCESS"
exit 0
