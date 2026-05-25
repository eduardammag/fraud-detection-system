param(
    [switch]$Setup,
    [switch]$Clean
)

$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$Python = "python"

function Start-PipelineWindow {
    param(
        [string]$Title,
        [string]$Command,
        [string]$ProcessMatch
    )

    $ExistingProcess = Get-CimInstance Win32_Process |
        Where-Object { $_.CommandLine -and $_.CommandLine -like "*$ProcessMatch*" } |
        Select-Object -First 1

    if ($ExistingProcess) {
        Write-Host "$Title ja esta rodando. PID: $($ExistingProcess.ProcessId)"
        return
    }

    $FullCommand = @"
`$Host.UI.RawUI.WindowTitle = '$Title'
Set-Location '$ProjectRoot'
$Command
Read-Host 'Pressione Enter para fechar'
"@

    Start-Process powershell -ArgumentList @(
        "-NoExit",
        "-ExecutionPolicy", "Bypass",
        "-Command", $FullCommand
    )
}

Set-Location $ProjectRoot

if ($Setup) {
    Write-Host "Atualizando infraestrutura..."
    & $Python "infra/create_infra.py"
}

if ($Clean) {
    Write-Host "Limpando DynamoDB..."
    & $Python "limpar_dynamo.py"
}

Start-PipelineWindow -Title "Fraud Dashboard" -Command "$Python dashboard.py" -ProcessMatch "dashboard.py"
Start-Sleep -Seconds 2

Start-PipelineWindow -Title "Fraud Enricher" -Command "$Python streaming/local_enricher.py" -ProcessMatch "streaming/local_enricher.py"
Start-Sleep -Seconds 2

Start-PipelineWindow -Title "Fraud Producer" -Command "$Python producer.py" -ProcessMatch "producer.py"

Write-Host ""
Write-Host "Pipeline iniciado em terminais separados."
Write-Host "Dashboard: http://localhost:5000"
