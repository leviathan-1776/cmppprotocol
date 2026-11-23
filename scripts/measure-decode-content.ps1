param(
    [Parameter(Mandatory=$true)][string]$BaselinePath,
    [Parameter(Mandatory=$true)][string]$CandidatePath,
    [Parameter(Mandatory=$true)][string]$OutputDirectory,
    [int]$Pairs = 7,
    [int]$StartPair = 1,
    [int]$Iterations = 2000000
)
$ErrorActionPreference = "Stop"
if ($Pairs -lt 1 -or $StartPair -lt 1 -or $Iterations -lt 1) { throw "Arguments must be positive" }
New-Item -ItemType Directory -Force -Path $OutputDirectory | Out-Null
$resultPath = Join-Path $OutputDirectory 'paired-results.csv'
if (Test-Path -LiteralPath $resultPath) { throw "Use a new output directory" }
$binaries = @{ baseline=(Resolve-Path -LiteralPath $BaselinePath).Path; candidate=(Resolve-Path -LiteralPath $CandidatePath).Path }
$hashes = @{}
foreach ($variant in @('baseline','candidate')) {
    $hashes[$variant] = (Get-FileHash -LiteralPath $binaries[$variant] -Algorithm SHA256).Hash
}
$rows = @()
for ($pair = $StartPair; $pair -lt ($StartPair + $Pairs); $pair++) {
    $order = if ($pair % 2 -eq 1) { @('baseline','candidate') } else { @('candidate','baseline') }
    foreach ($variant in $order) {
        $raw = Join-Path $OutputDirectory "$pair-$variant.csv"
        & $binaries[$variant] $Iterations 2> (Join-Path $OutputDirectory "$pair-$variant.err") | Set-Content -LiteralPath $raw -Encoding utf8
        if ($LASTEXITCODE -ne 0) { throw "Benchmark failed: pair=$pair variant=$variant" }
        $samples = @(Import-Csv -LiteralPath $raw)
        if ($samples.Count -ne 11) { throw "Incomplete benchmark output" }
        foreach ($sample in $samples) {
            $sample | Add-Member -NotePropertyName pair -NotePropertyValue $pair
            $sample | Add-Member -NotePropertyName variant -NotePropertyValue $variant
            $sample | Add-Member -NotePropertyName binary_sha256 -NotePropertyValue $hashes[$variant]
            $rows += $sample
        }
        $rows | Export-Csv -LiteralPath $resultPath -NoTypeInformation -Encoding utf8
        Write-Output "PAIR pair=$pair variant=$variant samples=$($samples.Count)"
    }
}
