#!/bin/sh
set -eu
for file in README.md AGENTS.md CLAUDE.md CHANGELOG.md LICENSE docs/ARCHITECTURE.md docs/DECISIONS.md; do
    test -s "$file"
done
for heading in 'The problem' Stack Architecture 'Run it' Tests 'How I built it' Roadmap; do
    grep -Fqx "## $heading" README.md
done
grep -Fqx '```mermaid' README.md
test -s docs/screenshots/main.png
grep -Fq 'vinicius@ambern.dev' README.md

# Scan tracked text while allowing dbt to use Jinja.
if git grep -InF '{{' -- . ':!dbt/**' ':!scripts/check_docs.sh'; then
    exit 1
else
    test "$?" -eq 1
fi
