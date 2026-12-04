# 사용자 관리자 PowerShell에서만 실행. Codex는 이 파일을 적용하지 않는다.
param(
    [Parameter(Mandatory=$true)][string]$PublicKeyFile,
    [Parameter(Mandatory=$true)][string]$WslRepo
)
$ErrorActionPreference = 'Stop'
$p = New-Object Security.Principal.WindowsPrincipal([Security.Principal.WindowsIdentity]::GetCurrent())
if (-not $p.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    throw 'Run from an Administrator PowerShell.'
}
if (-not $WslRepo.StartsWith('/') -or $WslRepo -match '["\r\n%&|<>^`$]') { throw 'Invalid WSL repo' }
$pub = (Get-Content -LiteralPath $PublicKeyFile -Raw).Trim()
if ($pub -notmatch '^ssh-ed25519 [A-Za-z0-9+/=]+(?: [A-Za-z0-9_-]+)?$') { throw 'Invalid public key' }
$dir = Join-Path $env:ProgramData 'upbit-airflow'
[void](New-Item -ItemType Directory -Force -Path $dir)
& icacls.exe $dir /inheritance:r /grant:r '*S-1-5-18:(OI)(CI)F' '*S-1-5-32-544:(OI)(CI)F' | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Directory ACL failed' }
Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'ssh-entry.ps1') -Destination (Join-Path $dir 'ssh-entry.ps1')
@{ WslRepo = $WslRepo } | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $dir 'config.json') -Encoding UTF8
$entry = 'restrict,command="powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File ' + $dir + '\ssh-entry.ps1" ' + $pub
$keys = Join-Path $env:ProgramData 'ssh/administrators_authorized_keys'
if (-not (Test-Path -LiteralPath $keys)) { throw 'Existing administrators key file missing; left unchanged' }
# 기존 키를 교체하지 않는다. 동일한 새 키가 이미 있으면 중복 추가하지 않는다.
$existing = Get-Content -LiteralPath $keys -Raw
if (-not $existing.Contains($pub.Split(' ')[1])) {
    [IO.File]::AppendAllText($keys, "`r`n" + $entry + "`r`n", (New-Object Text.UTF8Encoding($false)))
}
& icacls.exe $keys /inheritance:r /grant:r '*S-1-5-18:F' '*S-1-5-32-544:F' | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Key ACL failed' }
Write-Output 'Airflow restricted key installed. No service restart performed.'
