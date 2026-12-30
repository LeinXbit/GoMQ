param(
    [string]$Duration = "500ms",
    [string]$Warmup = "100ms",
    [int]$Rounds = 3,
    [string]$Out = "docs/benchmark-results.json",
    [string]$Markdown = "docs/benchmark.md"
)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location -LiteralPath $repoRoot
try {
    & go run ./cmd/benchmark `
        -duration $Duration `
        -warmup $Warmup `
        -rounds $Rounds `
        -out $Out `
        -markdown $Markdown
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }
} finally {
    Pop-Location
}
