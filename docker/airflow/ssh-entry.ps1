# 관리자 소유 ProgramData 디렉터리에 복사해서 전용 키의 command=로만 실행한다.
# SSH_ORIGINAL_COMMAND를 실행하지 않으며 사용자가 주는 경로·셸 명령을 받지 않는다.
$ErrorActionPreference = 'Stop'
try {
    $cfg = Get-Content -LiteralPath (Join-Path $PSScriptRoot 'config.json') -Raw | ConvertFrom-Json
    $line = [Console]::In.ReadLine()
    if ($null -eq $line -or $line.Length -gt 4096) { exit 2 }
    $repo = [string]$cfg.WslRepo
    if (-not $repo.StartsWith('/') -or $repo -match '["\r\n%&|<>^`$]') { exit 2 }
    $si = New-Object System.Diagnostics.ProcessStartInfo
    $si.FileName = 'C:\Windows\System32\wsl.exe'
    $si.Arguments = '--cd "' + $repo + '" -e python3 tools/ssh_batch.py'
    $si.UseShellExecute = $false
    $si.RedirectStandardInput = $true
    $si.RedirectStandardOutput = $true
    $si.RedirectStandardError = $true
    $p = New-Object System.Diagnostics.Process
    $p.StartInfo = $si
    [void]$p.Start()
    $p.StandardInput.WriteLine($line)
    $p.StandardInput.Close()
    $out = $p.StandardOutput.BaseStream.CopyToAsync([Console]::OpenStandardOutput())
    $err = $p.StandardError.BaseStream.CopyToAsync([Console]::OpenStandardError())
    $p.WaitForExit()
    [System.Threading.Tasks.Task]::WaitAll(@($out, $err))
    exit $p.ExitCode
} catch {
    [Console]::Error.WriteLine('Airflow batch entry failed')
    exit 2
}
