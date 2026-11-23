param(
    [Parameter(Mandatory)][string]$BaselinePath,
    [Parameter(Mandatory)][string]$CandidatePath,
    [Parameter(Mandatory)][string]$OutputDirectory,
    [Parameter(Mandatory)][string]$Scenario,
    [ValidateRange(1,3600)][int]$Duration=30,
    [ValidateRange(0,3600)][int]$Warmup=3,
    [ValidateRange(1,100)][int]$Pairs=7,
    [ValidateRange(1,100)][int]$StartPair=1
)
$ErrorActionPreference='Stop'
$root=Split-Path $PSScriptRoot -Parent
$output=Join-Path $root $OutputDirectory
if (Test-Path -LiteralPath $output) { throw 'Choose a new paired result directory' }
New-Item -ItemType Directory -Path $output | Out-Null
$rows=[Collections.Generic.List[object]]::new()
for ($pair=$StartPair; $pair -lt ($StartPair+$Pairs); $pair++) {
    $order=if ($pair % 2) { @('baseline','candidate') } else { @('candidate','baseline') }
    foreach ($variant in $order) {
        $binary=if ($variant -eq 'baseline') { $BaselinePath } else { $CandidatePath }
        $directory=Join-Path $OutputDirectory "pair-$pair-$variant"
        Write-Output "PAIR scenario=$Scenario pair=$pair variant=$variant"
        try {
            & (Join-Path $PSScriptRoot 'measure-isolated.ps1') -Duration $Duration -Warmup $Warmup -SampleEvery 0 -Repeats 1 -Only ('^'+[regex]::Escape($Scenario)+'$') -BinaryPath $binary -OutputDirectory $directory
        } catch {
            # 非零退出仍保留原始行；没有 CSV 时是启动/工具错误，不能继续假配对。
            if (!(Test-Path -LiteralPath (Join-Path $root "$directory/results.csv"))) { throw }
            Write-Output "UNHEALTHY scenario=$Scenario pair=$pair variant=$variant error=$_"
        }
        foreach ($row in (Import-Csv -LiteralPath (Join-Path $root "$directory/results.csv"))) {
            $row | Add-Member -NotePropertyName pair -NotePropertyValue $pair
            $row | Add-Member -NotePropertyName variant -NotePropertyValue $variant
            $rows.Add($row)
        }
        $columns=@($rows | ForEach-Object { $_.PSObject.Properties.Name } | Sort-Object -Unique)
        $rows | Select-Object -Property $columns | Export-Csv -LiteralPath (Join-Path $output 'paired-results.csv') -NoTypeInformation -Encoding utf8
    }
}
