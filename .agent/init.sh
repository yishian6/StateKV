#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
mkdir -p knowledge
for file in AGENTS.md knowledge/rules.md knowledge/README.md knowledge/progress.md; do
    if [ -e "$file" ] || [ -L "$file" ]; then
        printf '保留 %s\n' "$file"
    else
        cp ".agent/templates/$file" "$file"
        printf '创建 %s\n' "$file"
    fi
done
