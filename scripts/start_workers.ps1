param(
    [int]$Count = 2,
    [int]$CpuWork = 0
)

$root = Split-Path -Parent $PSScriptRoot
$python = Join-Path $root ".venv\Scripts\python.exe"

if (-not (Test-Path $python)) {
    Write-Error "Virtual environment not found: $python"
    exit 1
}

if ($Count -lt 1 -or $Count -gt 5) {
    Write-Error "Count must be between 1 and 5."
    exit 1
}

foreach ($i in 1..$Count) {
    $id = "worker-$i"

    $command = "`$Host.UI.RawUI.WindowTitle = '$id'; Set-Location '$root'; & '$python' -m worker.log_worker --worker-id $id --cpu-work $CpuWork"

    Start-Process powershell -ArgumentList "-NoExit", "-Command", $command
}