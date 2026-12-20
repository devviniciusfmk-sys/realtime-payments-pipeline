#!/bin/sh
set -eu
for file in README.md CHANGELOG.md LICENSE docs/ARCHITECTURE.md docs/DECISIONS.md; do
    test -s "$file"
done
if grep -nF '{{' README.md CHANGELOG.md docs/*.md; then
    exit 1
fi
