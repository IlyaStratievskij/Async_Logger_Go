#!/bin/bash
OUT="coverage_linux_html"
mkdir -p "$OUT"
FILE="$OUT/coverage_linux.out"
HTML="$OUT/coverage_linux.html"

echo "Running tests..."
pkgs=$(go list ./... | grep -Ev "mocks|cmd")
go test -covermode=atomic -coverprofile="$FILE" $pkgs
go tool cover -html="$FILE" -o "$HTML"

COV=$(go tool cover -func="$FILE" | grep total | awk '{print $3}')
echo "Coverage: $COV"
echo "HTML report: $HTML"
