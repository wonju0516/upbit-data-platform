# Windows 커밋 %를 5초마다 파일 한 줄("유닉스초 퍼센트")로 쓴다(14 T-026).
# WSL의 메모리 감시(tools/mem_guard.py)가 powershell.exe를 매번 실행하지 않고 이 파일만 읽게 해서,
# Windows-WSL 실행 연결(T-011)이 끊겨도 값을 읽을 수 있게 한다. 로그인할 때 작업 스케줄러로 숨겨서 띄운다.
#   powershell -NoProfile -WindowStyle Hidden -ExecutionPolicy Bypass -File win_mem_sampler.ps1 <출력 파일>
param([Parameter(Mandatory = $true)][string]$Out)
$tmp = "$Out.tmp"
while ($true) {
    try {
        $pct = (Get-CimInstance Win32_PerfFormattedData_PerfOS_Memory).PercentCommittedBytesInUse
        $now = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
        Set-Content -Path $tmp -Value "$now $pct" -NoNewline -Encoding ascii
        Move-Item -Force -Path $tmp -Destination $Out
    } catch {
        # 한 번 실패는 넘어감: 파일이 낡으면 감시가 알아챔
    }
    Start-Sleep -Seconds 5
}
