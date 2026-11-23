param([string]$OutputDirectory = 'target/phase-probe-B03', [string]$SourceDirectory = '.')
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$source = [IO.Path]::GetFullPath((Join-Path $root $SourceDirectory))
$destination = [IO.Path]::GetFullPath((Join-Path $root $OutputDirectory))
$targetRoot = [IO.Path]::GetFullPath((Join-Path $root 'target')) + [IO.Path]::DirectorySeparatorChar
if (!$destination.StartsWith($targetRoot, [StringComparison]::OrdinalIgnoreCase)) { throw 'Diagnostic checkout must be inside this workspace target directory' }
if (Test-Path -LiteralPath $destination) { throw 'Choose a new diagnostic directory; never overwrite an existing checkout' }
New-Item -ItemType Directory -Path $destination | Out-Null
foreach ($name in @('Cargo.toml', 'Cargo.lock', 'src', 'examples', 'benches')) {
    $inputRoot = if ($name -in @('Cargo.toml','Cargo.lock','src')) { $source } else { $root }
    Copy-Item -LiteralPath (Join-Path $inputRoot $name) -Destination $destination -Recurse
}

# 只改独立副本；精确锚点数量不符即停止，不能猜测新版本的插桩位置。
function Replace-Once([string]$Text, [string]$Old, [string]$New) {
    if ([regex]::Matches($Text, [regex]::Escape($Old)).Count -ne 1) { throw "Probe anchor changed: $Old" }
    return $Text.Replace($Old, $New)
}
function Read-Source([string]$Path) { return [IO.File]::ReadAllText($Path).Replace("`r`n", "`n") }
function Write-Source([string]$Path, [string]$Text) { [IO.File]::WriteAllText($Path, $Text, [Text.UTF8Encoding]::new($false)) }

$libPath = Join-Path $destination 'src/lib.rs'
$lib = Read-Source $libPath
$lib += "`n#[path = `"../examples/support/phase_probe.rs`"]`npub mod phase_probe;`n"
Write-Source $libPath $lib
$connectionPath = Join-Path $destination 'src/connection.rs'
$connection = Read-Source $connectionPath
$pendingPath = Join-Path $destination 'src/connection/pending.rs'
$pending = if (Test-Path -LiteralPath $pendingPath) { Read-Source $pendingPath } else { '' }
if ($pending.Contains('_window_permit: OwnedSemaphorePermit,')) {
    $pending = Replace-Once $pending 'use tokio::sync::OwnedSemaphorePermit;' ''
    $pending = Replace-Once $pending '_window_permit: OwnedSemaphorePermit,' '_window_permit: crate::phase_probe::WindowPermit,'
    Write-Source $pendingPath $pending
} else {
    $connection = Replace-Once $connection 'OwnedSemaphorePermit, Semaphore' 'Semaphore'
    $connection = Replace-Once $connection '_window_permit: OwnedSemaphorePermit,' '_window_permit: crate::phase_probe::WindowPermit,'
}
$connection = Replace-Once $connection '_window_permit: permit,' '_window_permit: crate::phase_probe::window_permit(permit, self.diagnostic_key(), sequence_id),'
$eventSpoolPath = Join-Path $destination 'src/connection/event_spool.rs'
$splitEventSpool = Test-Path -LiteralPath $eventSpoolPath
$eventRoutingPath = Join-Path $destination 'src/connection/event_routing.rs'
$eventPath = if (Test-Path -LiteralPath $eventRoutingPath) { $eventRoutingPath } else { $eventSpoolPath }
$eventSource = if ($splitEventSpool) { Read-Source $eventPath } else { $connection }
$waitSupported = $eventSource.Contains('    async fn admit_reader_event<T>(')
$eventSource = Replace-Once $eventSource '        let sent = {' @'
        let probe_publication = match &event {
            Event::SubmitResp { sequence_id, .. } => crate::phase_probe::publication(*sequence_id),
            _ => None,
        };
        let sent = {
'@
$eventSource = Replace-Once $eventSource '        if !sent {' @'
        if sent {
            if let Some((sequence, at)) = probe_publication {
                crate::phase_probe::mark_at(Arc::as_ptr(self) as usize, sequence, 7, at);
            }
        }
        if !sent {
'@
if ($waitSupported) {
    $eventSource = Replace-Once $eventSource '        // 单 reader：注册后再次检查容量，避免许可释放与休眠之间丢失唤醒。' @'
        let _probe_wait = crate::phase_probe::reader_wait();
        // 单 reader：注册后再次检查容量，避免许可释放与休眠之间丢失唤醒。
'@
}
if ($splitEventSpool) {
    Write-Source $eventPath $eventSource
} else {
    $connection = $eventSource
}
$connection = Replace-Once $connection 'impl CmppConnection {' @'
impl CmppConnection {
    pub fn diagnostic_key(&self) -> usize { Arc::as_ptr(&self.inner) as usize }
'@
$connection = Replace-Once $connection @'
        let mut phase_rx = self.inner.phase_tx.subscribe();
        let permit = tokio::select! {
'@ @'
        let mut phase_rx = self.inner.phase_tx.subscribe();
        let probe_waiting = Instant::now();
        let permit = tokio::select! {
'@
$connection = Replace-Once $connection '        let segment = plan.segment(segment_index, udh_reference)?;' @'
        let probe_admitted = Instant::now();
        let segment = plan.segment(segment_index, udh_reference)?;
'@
$connection = Replace-Once $connection '        let bytes = submit_template.try_encode(sequence_id)?;' @'
        crate::phase_probe::admission(self.diagnostic_key(), sequence_id, probe_waiting, probe_admitted);
        let bytes = submit_template.try_encode(sequence_id)?;
'@
$connection = Replace-Once $connection '        queue_permit.send(Outbound::submit(bytes, key));' @'
        crate::phase_probe::mark(self.diagnostic_key(), sequence_id, 2);
        queue_permit.send(Outbound::submit(bytes, key));
'@
$submitAttemptAccess = if (Test-Path -LiteralPath (Join-Path $destination 'src/connection/outbound.rs')) { 'outbound.submit_attempt()' } else { 'outbound.submit_attempt' }
$connection = Replace-Once $connection '        let timed_write = tokio::select! {' @'
        for outbound in &batch {
            if let Some(key) = PROBE_SUBMIT_ATTEMPT {
                crate::phase_probe::mark(Arc::as_ptr(&inner) as usize, key.sequence_id, 3);
            }
        }
        let timed_write = tokio::select! {
'@
$connection = Replace-Once $connection '                        complete_keys.push(key);' @'
                        crate::phase_probe::mark_at(Arc::as_ptr(&inner) as usize, key.sequence_id, 4, written_at);
                        complete_keys.push(key);
'@
if ($connection.Contains('    let unknown = inner.pending_submits.match_responses(pending_resps);')) {
    $connection = Replace-Once $connection '    let unknown = inner.pending_submits.match_responses(pending_resps);' @'
    let unknown = inner.pending_submits.match_responses(pending_resps);
    for &(sequence_id, _, _) in pending_resps.iter() {
        crate::phase_probe::mark(Arc::as_ptr(inner) as usize, sequence_id, 5);
    }
'@
} else {
    $connection = Replace-Once $connection '                pending_resps[retained] = (sequence_id, msg_id, result);' @'
                crate::phase_probe::mark(Arc::as_ptr(inner) as usize, sequence_id, 5);
                pending_resps[retained] = (sequence_id, msg_id, result);
'@
}
$connection = $connection.Replace('PROBE_SUBMIT_ATTEMPT', $submitAttemptAccess)
Write-Source $connectionPath $connection
$harnessPath = Join-Path $destination 'examples/support/isolated_loadtest.rs'
$harness = Read-Source $harnessPath
$harness = Replace-Once $harness '    let event_stats = stats.clone();' @'
    let event_stats = stats.clone();
    let probe_connection = connection.diagnostic_key();
'@
$harness = Replace-Once $harness '            let consumed = Instant::now();' @'
            let consumed = Instant::now();
            if let Event::SubmitResp { sequence_id, .. } = &event {
                cmppprotocol::phase_probe::mark_at(probe_connection, *sequence_id, 6, consumed);
            }
'@
$harness = Replace-Once $harness '    let control_start = Instant::now();' @'
    if phase == "measure" { cmppprotocol::phase_probe::start(PROBE_WAIT_SUPPORTED); }
    let control_start = Instant::now();
'@
$harness = Replace-Once $harness '    distribution("client", phase, "submit_return", &mut submit_return);' @'
    distribution("client", phase, "submit_return", &mut submit_return);
    if phase == "measure" { cmppprotocol::phase_probe::finish(); }
'@
$harness = $harness.Replace('PROBE_WAIT_SUPPORTED', $waitSupported.ToString().ToLowerInvariant())
Write-Source $harnessPath $harness
$probeInputs = @('src/lib.rs', 'src/connection.rs', 'examples/support/isolated_loadtest.rs', 'examples/support/phase_probe.rs')
if ($splitEventSpool) {
    $probeInputs += Get-ChildItem -LiteralPath (Join-Path $destination 'src/connection') -Filter '*.rs' |
        ForEach-Object { 'src/connection/' + $_.Name }
}
$probeInputs |
    ForEach-Object { Get-FileHash -LiteralPath (Join-Path $destination $_) } |
    Select-Object Path,Hash | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $destination 'probe-inputs.json') -Encoding utf8
cargo build --locked --release --manifest-path (Join-Path $destination 'Cargo.toml') --target-dir (Join-Path $destination 'build') --example loadtest
if ($LASTEXITCODE -ne 0) { throw 'Diagnostic build failed' }
Write-Output "Diagnostic-only binary: $destination/build/release/examples/loadtest.exe"
