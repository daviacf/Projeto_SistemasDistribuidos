# Inicia um worker FORA do Docker (máquina virtual de processo: interpretador Python).
# Uso:  powershell -ExecutionPolicy Bypass -File worker-windows.ps1
# Pode ser iniciado a qualquer momento: o sistema já funciona sem ele e passa
# a usá-lo assim que ele se registra no etcd.
Set-Location $PSScriptRoot
if (-not (Test-Path .venv)) { python -m venv .venv }
.\.venv\Scripts\python.exe -m pip install --quiet -r requirements.txt
$env:VIRT = "vm-de-processo"
.\.venv\Scripts\python.exe worker.py
