$ErrorActionPreference = "Stop"
$csc = "C:\Windows\Microsoft.NET\Framework64\v4.0.30319\csc.exe"
if (!(Test-Path $csc)) {
    throw "csc.exe not found at $csc"
}
$src = Join-Path $PSScriptRoot "net_helper.cs"
$out = Join-Path $PSScriptRoot "net_helper.exe"
& $csc /nologo /target:exe /platform:anycpu /optimize+ /utf8output /codepage:65001 /out:$out $src
if ($LASTEXITCODE -ne 0) {
    throw "Failed to compile net_helper.exe"
}
Write-Host ("Built helper: {0} ({1:N1} KB)" -f $out, ((Get-Item $out).Length / 1024.0)) -ForegroundColor Green
