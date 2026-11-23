param(
    [ValidateRange(1, 3600)][int]$Duration = 3,
    [ValidateRange(0, 3600)][int]$Warmup = 2,
    [ValidateRange(1, 100)][int]$Repeats = 1,
    [ValidateRange(0, 1000000)][int]$SampleEvery = 0,
    [string]$Only = '',
    [string]$BinaryPath = 'target/release/examples/loadtest.exe',
    [string]$OutputDirectory = 'target/isolated-measurement',
    [switch]$Allocation,
    [switch]$CloseDiagnostics
)
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$binary = [IO.Path]::GetFullPath((Join-Path $root $BinaryPath))
$output = [IO.Path]::GetFullPath((Join-Path $root $OutputDirectory))
if (!(Test-Path -LiteralPath $binary)) { throw 'Build loadtest before measurement' }
if (Test-Path -LiteralPath (Join-Path $output 'results.csv')) { throw 'Choose a new output directory; existing results must not be overwritten' }
New-Item -ItemType Directory -Force -Path $output | Out-Null
$scenarios = @(
    @{ Name='short-c1-w16'; Args='connections=1 window=16 delay_ms=0' },
    @{ Name='short-c1-w64'; Args='connections=1 window=64 delay_ms=0' },
    @{ Name='short-c1-w256'; Args='connections=1 window=256 delay_ms=0' },
    @{ Name='short-c4-w64'; Args='connections=4 window=64 delay_ms=0' },
    @{ Name='short-c4-w256'; Args='connections=4 window=256 delay_ms=0' },
    @{ Name='rtt50-c1-w16'; Args='connections=1 window=16 delay_ms=50' },
    @{ Name='rtt50-c1-w256'; Args='connections=1 window=256 delay_ms=50' },
    @{ Name='long-synthetic'; Args='window=64 delay_ms=0 long=1 udh_cooldown_ms=1' },
    @{ Name='deliver-default'; Args='parallel=0 deliver_window=32 delay_ms=0' },
    @{ Name='mixed-default'; Args='window=64 deliver_window=32 delay_ms=0' },
    @{ Name='nagle-deliver'; Args='parallel=0 deliver_window=32 server_nodelay=0 delay_ms=0' },
    @{ Name='nagle-mixed'; Args='window=64 deliver_window=32 server_nodelay=0 delay_ms=0' }
) | Where-Object { !$Only -or $_.Name -match $Only }
if (!$scenarios) { throw 'No matching scenario' }
$hash = (Get-FileHash -LiteralPath $binary).Hash
$metadata = [ordered]@{
    schema=2; timestamp=(Get-Date -Format o); binary_sha256=$hash
    duration=$Duration; warmup=$Warmup; repeats=$Repeats; sample_every=$SampleEvery
    allocation=[bool]$Allocation; logical_processors=[Environment]::ProcessorCount
    close_diagnostics=[bool]$CloseDiagnostics
    tokio_worker_threads=$env:TOKIO_WORKER_THREADS
    input_hash_scope='Workspace reference hashes; for external or diagnostic binaries also retain their own build inputs'
    scope='Independent gateway process; per-process CPU window snapshots; memory end/lifetime peak; sampled client latency includes admission'
}
$metadata | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $output 'environment.json') -Encoding utf8
@('examples/loadtest.rs', 'examples/support/isolated_loadtest.rs', 'examples/support/latency_tracker.rs', 'examples/support/process_meter.rs', 'examples/support/close_diagnostics.rs', 'examples/support/allocation_meter.rs', 'scripts/measure-isolated.ps1', 'Cargo.toml', 'Cargo.lock') |
    ForEach-Object { Get-FileHash -LiteralPath (Join-Path $root $_) } |
    Select-Object Path, Hash | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $output 'workspace-input-hashes.json') -Encoding utf8
$rows = [Collections.Generic.List[object]]::new()
$failed = $false
foreach ($scenario in $scenarios) {
    for ($round = 1; $round -le $Repeats; $round++) {
        $prefix = Join-Path $output "$($scenario.Name)-$round"
        $arguments = "mode=isolated duration=$Duration warmup=$Warmup sample_every=$SampleEvery alloc=$([int][bool]$Allocation) $($scenario.Args)"
        if ($CloseDiagnostics) { $arguments += ' close_diagnostics=1' }
        $process = Start-Process -FilePath $binary -ArgumentList $arguments -WindowStyle Hidden -PassThru -RedirectStandardOutput "$prefix.log" -RedirectStandardError "$prefix.err"
        $timer = [Diagnostics.Stopwatch]::StartNew()
        try {
            while (!$process.WaitForExit(200)) {
                if ($timer.Elapsed.TotalSeconds -gt ($Duration + $Warmup + 90)) {
                    $process.Kill($true)
                    throw "Measurement timed out: $prefix"
                }
            }
            $process.WaitForExit()
            $lines = @(Get-Content -LiteralPath "$prefix.log")
            $complete = $process.ExitCode -eq 0 -and ($lines -contains 'COMPLETE schema=2 healthy=true')
            $phaseRows = [ordered]@{}
            foreach ($phase in @('warmup', 'measure')) {
                if ($phase -eq 'warmup' -and $Warmup -eq 0) { continue }
                $diagnostic = [bool]$CloseDiagnostics -or @($lines | Where-Object { $_.StartsWith('PROBE_CONFIG ') -or $_.StartsWith('DIAG_CONFIG ') }).Count -gt 0
                $row = [ordered]@{ schema=2; scenario=$scenario.Name; round=$round; phase=$phase; arguments=$arguments; binary_sha256=$hash; exit_code=$process.ExitCode; complete=$complete; diagnostic=$diagnostic }
                foreach ($line in $lines) {
                    if ($line -notmatch "\bphase=$phase(?: |$)") { continue }
                    $fields = @{}
                    foreach ($token in $line.Split(' ')) {
                        $kv = $token.Split('=', 2)
                        if ($kv.Count -eq 2) { $fields[$kv[0]] = $kv[1] }
                    }
                    if ($line.StartsWith('RESULT_V2 ')) { $fieldPrefix = '' }
                    elseif ($line.StartsWith('RESOURCE ')) { $fieldPrefix = "$($fields.role)_" }
                    elseif ($line.StartsWith('LATENCY ')) { $fieldPrefix = "$($fields.role)_$($fields.metric)_" }
                    elseif ($line.StartsWith('GATEWAY ')) { $fieldPrefix = 'gateway_' }
                    else { continue }
                    foreach ($key in $fields.Keys) {
                        if ($key -notin @('schema', 'phase', 'role', 'metric')) { $row["$fieldPrefix$key"] = $fields[$key] }
                    }
                }
                if (!$row.Contains('healthy') -or !$row.Contains('client_cpu_seconds') -or !$row.Contains('gateway_cpu_seconds')) { $row.complete = $false }
                $phaseRows[$phase] = [pscustomobject]$row
                $rows.Add([pscustomobject]$row)
            }
            # 失败轮可能缺字段；合并列全集，不能由首行决定后续列是否被静默丢弃。
            $columns = @($rows | ForEach-Object { $_.PSObject.Properties.Name } | Sort-Object -Unique)
            $rows | Select-Object -Property $columns | Export-Csv -LiteralPath (Join-Path $output 'results.csv') -NoTypeInformation -Encoding utf8
            $result = $phaseRows['measure']
            if (!$result.complete) { $failed = $true }
            Write-Output "$($scenario.Name) round=$round complete=$($result.complete) submit_rate=$($result.submit_rate) deliver_rate=$($result.deliver_rate) client_cpu=$($result.client_cpu_seconds) gateway_cpu=$($result.gateway_cpu_seconds)"
        } finally {
            if (!$process.HasExited) { $process.Kill($true); $process.WaitForExit() }
            $process.Dispose()
        }
    }
}
if ($failed) { throw 'Unhealthy measurement round(s); raw logs and partial records retained' }
