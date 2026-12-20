#!/bin/sh
set -eu
for file in README.md AGENTS.md CLAUDE.md CHANGELOG.md LICENSE docs/ARCHITECTURE.md docs/DECISIONS.md; do
    test -s "$file"
done
grep -Fqx '## How I built it' README.md
grep -Fq 'vinicius@ambern.dev' README.md

# Scan tracked documentation while allowing dbt to use Jinja.
if git grep -nF '{{' -- '*.md' ':!dbt/**'; then
    exit 1
else
    test "$?" -eq 1
fi
