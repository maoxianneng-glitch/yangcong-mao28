#!/bin/sh
set -eu

source_file=$1
test_file=$2
test_dir=$(mktemp -d "${TMPDIR:-/tmp}/yangcong-web-test.XXXXXX")
trap 'rm -rf "$test_dir"' EXIT
trap 'exit 1' HUP INT TERM

./node_modules/.bin/tsc "$source_file" --rootDir src --outDir "$test_dir" \
  --module commonjs --target es2022 --skipLibCheck --esModuleInterop
module_path=${source_file#src/}
DASHBOARD_TEST_MODULE="$test_dir/${module_path%.ts}.js" node "$test_file"
