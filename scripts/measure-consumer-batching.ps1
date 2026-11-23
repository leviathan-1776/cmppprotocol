param(
    [Parameter(Mandatory=$true)][string]$BinaryPath,
    [Parameter(Mandatory=$true)][string]$OutputDirectory,
    [ValidateRange(1, 60)][int]$Duration = 5,
    [ValidateRange(1, 30)][int]$Pairs = 3,
    [ValidateRange(2, 256)][int]$BatchSize = 32,
    [string]$Only = '^(short-c1-w16|short-c1-w64|short-c4-w64|deliver-default|mixed-default)$'
)
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$output = Join-Path $root $OutputDirectory
New-Item -ItemType Directory -Force -Path $output | Out-Null
$csv = Join-Path $output 'paired-results.csv'
if (Test-Path -LiteralPath $csv) { throw 'Use a new output directory.' }
$hash = (Get-FileHash -LiteralPath (Join-Path $root $BinaryPath) -Algorithm SHA256).Hash
$rows = @()
$scenarios = @('short-c1-w16', 'short-c1-w64', 'short-c1-w256', 'short-c4-w64', 'deliver-default', 'mixed-default', 'nagle-deliver', 'nagle-mixed')
foreach ($scenario in $scenarios) {
    if ($Only -and $scenario -notmatch $Only) { continue }
    for ($pair = 1; $pair -le $Pairs; $pair++) {
        $order = if ($pair % 2 -eq 1) { @(1, $BatchSize) } else { @($BatchSize, 1) }
        foreach ($batch in $order) {
            $directory = "$OutputDirectory/$scenario-$pair-batch$batch"
            & "$PSScriptRoot/measure-loadtest.ps1" -Duration $Duration -Repeats 1 -Only "^$scenario`$" -BinaryPath $BinaryPath -OutputDirectory $directory -EventBatch $batch
            foreach ($row in (Import-Csv -LiteralPath (Join-Path $root "$directory/results.csv"))) {
                if ([int]$row.consumer_event_batch -ne $batch) { throw 'Binary does not report the requested consumer batch size.' }
                $row | Add-Member -NotePropertyName pair -NotePropertyValue $pair
                $row | Add-Member -NotePropertyName variant -NotePropertyValue $(if ($batch -eq 1) { 'single' } else { 'batched' })
                $row | Add-Member -NotePropertyName binary_sha256 -NotePropertyValue $hash
                $rows += $row
            }
            $rows | Export-Csv -LiteralPath $csv -NoTypeInformation -Encoding UTF8
            Write-Output "PAIR scenario=$scenario pair=$pair event_batch=$batch"
        }
    }
}
if ($rows.Count -eq 0) { throw 'No scenarios matched.' }
