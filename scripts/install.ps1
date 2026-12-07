# Byte-compile the plugin, then copy it into the Hermes plugins directory.
# Usage: pwsh scripts/install.ps1 [-HermesHome <path>]
param(
    [string]$HermesHome = $(if ($env:HERMES_HOME) { $env:HERMES_HOME } else { Join-Path $env:LOCALAPPDATA 'hermes' })
)
$ErrorActionPreference = 'Stop'
$src = Join-Path $PSScriptRoot '..\webex' | Resolve-Path
$dest = Join-Path $HermesHome 'plugins\webex'

# "Compile": syntax-check with any Python 3 on PATH, without leaving __pycache__ behind.
$py = (Get-Command python -ErrorAction SilentlyContinue)?.Source
if ($py) {
    & $py -c "import ast,sys,pathlib; [ast.parse(p.read_text(encoding='utf-8'), str(p)) for p in pathlib.Path(sys.argv[1]).glob('*.py')]" $src
    if ($LASTEXITCODE -ne 0) { throw 'Syntax check failed' }
}

New-Item -ItemType Directory -Force $dest | Out-Null
Get-ChildItem $dest -Recurse -Force | Remove-Item -Recurse -Force
Copy-Item (Join-Path $src '*') $dest -Recurse -Exclude '__pycache__'
Write-Host "Installed to $dest"
Write-Host "Next: hermes plugins enable webex ; set WEBEX_BOT_TOKEN ; hermes gateway restart"
