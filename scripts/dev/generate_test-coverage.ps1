$OUT="coverage_win_html"
mkdir $OUT -Force | Out-Null
$FILE="$OUT/coverage_win.out"
$HTML="$OUT/coverage_win.html"
$pkgs = go list ./... | ? {$_ -notmatch "mocks|cmd"}

go test -covermode=count -coverprofile="$($FILE)" $pkgs
go tool cover -html="$($FILE)" -o "$($HTML)"
$cov=(go tool cover -func="$($FILE)" | sls "total" | % {($_ -split "\s+")[-1]})

echo "Coverage: $cov"
echo "HTML report: $HTML"
