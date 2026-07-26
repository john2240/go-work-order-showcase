#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 1 || ! $1 =~ ^github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]]; then
  echo "usage: $0 github.com/<owner>/<repository>" >&2
  exit 2
fi

old_module=$(go list -m)
new_module=$1
if [[ "$old_module" == "$new_module" ]]; then
  echo "module already set to $new_module"
  exit 0
fi

while IFS= read -r file; do
  temporary=$(mktemp)
  sed "s#${old_module}#${new_module}#g" "$file" > "$temporary"
  cat "$temporary" > "$file"
  rm -f "$temporary"
done < <(rg -l --hidden --glob '!.git/**' --glob '!go.sum' --glob '!bin/**' --fixed-strings "$old_module" .)
go mod edit -module "$new_module"
gofmt -w cmd internal integration
go mod tidy
echo "renamed module: $old_module -> $new_module"
