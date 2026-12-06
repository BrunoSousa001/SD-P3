# Funções auxiliares partilhadas para execução reproduzível das experiências 11(a)-11(f) e Falhas 1-6 (Windows)
Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$script:BaseDir = Split-Path -Parent $PSScriptRoot
$script:LiderDir = Join-Path $script:BaseDir "tpf-lider"
$script:ReplicaDir = Join-Path $script:BaseDir "tpf-replica"
$script:ResultsRoot = Join-Path $PSScriptRoot "resultados"
$script:LiderCp = ((Get-Content (Join-Path $script:LiderDir "target\cp.txt") -Raw).Trim()) + ";" + (Join-Path $script:LiderDir "target\classes")
$script:ReplicaCp = Join-Path $script:ReplicaDir "target\classes"

# Resolve o executável real do JDK (evita o wrapper javapath\java.exe que spawna um filho)
$prevEap = $ErrorActionPreference
$ErrorActionPreference = "Continue"
$javaHomeLine = (& java -XshowSettings:properties -version 2>&1 | Select-String "java.home =").ToString()
$ErrorActionPreference = $prevEap
$script:RealJava = Join-Path ($javaHomeLine.Split("=")[1].Trim()) "bin\java.exe"
if (-not (Test-Path $script:RealJava)) { $script:RealJava = "java" }

# Win32 P/Invoke para simular kill -STOP e kill -CONT sobre um PID específico no Windows
if (-not ([System.Management.Automation.PSTypeName]'Win32ProcControl').Type) {
    Add-Type @"
using System;
using System.Runtime.InteropServices;

public static class Win32ProcControl {
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern IntPtr OpenProcess(uint access, bool inheritHandle, int processId);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool CloseHandle(IntPtr handle);

    [DllImport("ntdll.dll")]
    private static extern int NtSuspendProcess(IntPtr processHandle);

    [DllImport("ntdll.dll")]
    private static extern int NtResumeProcess(IntPtr processHandle);

    private const uint PROCESS_SUSPEND_RESUME = 0x0800;

    public static void Suspend(int pid) {
        IntPtr h = OpenProcess(PROCESS_SUSPEND_RESUME, false, pid);
        if (h == IntPtr.Zero) throw new InvalidOperationException("Falha OpenProcess PID " + pid);
        try {
            int st = NtSuspendProcess(h);
            if (st != 0) throw new InvalidOperationException("NtSuspendProcess falhou: " + st);
        } finally {
            CloseHandle(h);
        }
    }

    public static void Resume(int pid) {
        IntPtr h = OpenProcess(PROCESS_SUSPEND_RESUME, false, pid);
        if (h == IntPtr.Zero) throw new InvalidOperationException("Falha OpenProcess PID " + pid);
        try {
            int st = NtResumeProcess(h);
            if (st != 0) throw new InvalidOperationException("NtResumeProcess falhou: " + st);
        } finally {
            CloseHandle(h);
        }
    }
}
"@
}

function New-CleanDir([string]$Path) {
    # Validação de segurança: apenas permite apagar dentro de E2-04\experiencias\resultados
    $full = [System.IO.Path]::GetFullPath($Path)
    $allowedRoot = [System.IO.Path]::GetFullPath($script:ResultsRoot)
    if (-not $full.StartsWith($allowedRoot, [System.StringComparison]::OrdinalIgnoreCase)) {
        throw "RECUSADO: caminho fora de resultados: $full"
    }
    if (Test-Path $full) {
        Remove-Item -Path $full -Recurse -Force
    }
    New-Item -ItemType Directory -Path $full -Force | Out-Null
    return $full
}

function Safe-DeleteLeaderDiskKeepKeys([string]$LeaderWorkDir) {
    $full = [System.IO.Path]::GetFullPath($LeaderWorkDir)
    $allowedRoot = [System.IO.Path]::GetFullPath($script:ResultsRoot)
    if (-not $full.StartsWith($allowedRoot, [System.StringComparison]::OrdinalIgnoreCase)) {
        throw "RECUSADO: caminho fora de resultados: $full"
    }
    Get-ChildItem -Path $full -Force | ForEach-Object {
        if ($_.Name -ne "master.key" -and $_.Name -ne "replicas.txt" -and $_.Name -ne "registos-ref.log" -and $_.Name -ne "eventos-lider-ref.txt") {
            Remove-Item -Path $_.FullName -Recurse -Force
        }
    }
}

function Start-LeaderProcess {
    param(
        [string]$WorkDir,
        [int]$WsPort,
        [int]$CtlPort,
        [string[]]$ExtraProps = @()
    )
    New-Item -ItemType Directory -Path $WorkDir -Force | Out-Null
    $argsList = @(
        "-Dtpf.headless=true",
        "-Dtpf.workdir=$WorkDir",
        "-Dtpf.porto=$WsPort",
        "-Dtpf.ctlPort=$CtlPort"
    ) + $ExtraProps + @("-cp", $script:LiderCp, "tpf.LeaderBot")

    $logBase = Split-Path -Parent $WorkDir
    $stdoutFile = Join-Path $logBase ("lider-stdout-" + [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() + ".log")
    $stderrFile = Join-Path $logBase ("lider-stderr-" + [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() + ".log")
    $p = Start-Process -FilePath $script:RealJava -ArgumentList $argsList -WorkingDirectory $WorkDir `
        -RedirectStandardOutput $stdoutFile -RedirectStandardError $stderrFile -PassThru -NoNewWindow

    # Aguarda CONTROL_READY
    $deadline = [DateTime]::UtcNow.AddSeconds(45)
    while ([DateTime]::UtcNow -lt $deadline) {
        if ($p.HasExited) {
            $err = if (Test-Path $stderrFile) { Get-Content $stderrFile -Raw } else { "" }
            throw "Líder terminou prematuramente (exit $($p.ExitCode)): $err"
        }
        try {
            $resp = Send-LeaderCmd -CtlPort $CtlPort -Command "PING"
            if ($resp.StartsWith("PONG;")) {
                return $p
            }
        } catch {}
        Start-Sleep -Milliseconds 200
    }
    throw "Timeout à espera do líder no porto ctl $CtlPort"
}

function Start-LeaderProcessNoWait {
    param(
        [string]$WorkDir,
        [int]$WsPort,
        [int]$CtlPort,
        [string[]]$ExtraProps = @()
    )
    New-Item -ItemType Directory -Path $WorkDir -Force | Out-Null
    $argsList = @(
        "-Dtpf.headless=true",
        "-Dtpf.workdir=$WorkDir",
        "-Dtpf.porto=$WsPort",
        "-Dtpf.ctlPort=$CtlPort"
    ) + $ExtraProps + @("-cp", $script:LiderCp, "tpf.LeaderBot")

    $logBase = Split-Path -Parent $WorkDir
    $stdoutFile = Join-Path $logBase ("lider-stdout-" + [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() + ".log")
    $stderrFile = Join-Path $logBase ("lider-stderr-" + [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() + ".log")
    return Start-Process -FilePath $script:RealJava -ArgumentList $argsList -WorkingDirectory $WorkDir `
        -RedirectStandardOutput $stdoutFile -RedirectStandardError $stderrFile -PassThru -NoNewWindow
}

function Wait-LeaderReady([int]$CtlPort, [int]$TimeoutSec = 45) {
    $deadline = [DateTime]::UtcNow.AddSeconds($TimeoutSec)
    while ([DateTime]::UtcNow -lt $deadline) {
        try {
            $resp = Send-LeaderCmd -CtlPort $CtlPort -Command "PING"
            if ($resp.StartsWith("PONG;")) { return $resp }
        } catch {}
        Start-Sleep -Milliseconds 250
    }
    throw "Timeout à espera do líder no porto ctl $CtlPort"
}

function Send-LeaderCmd {
    param(
        [int]$CtlPort,
        [string]$Command,
        [int]$TimeoutMs = 60000
    )
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $client.ReceiveTimeout = $TimeoutMs
        $client.SendTimeout = 5000
        $client.Connect("127.0.0.1", $CtlPort)
        $stream = $client.GetStream()
        $writer = New-Object System.IO.StreamWriter($stream, [System.Text.UTF8Encoding]::new($false))
        $writer.AutoFlush = $true
        $reader = New-Object System.IO.StreamReader($stream, [System.Text.UTF8Encoding]::new($false))
        $writer.WriteLine($Command)
        $line = $reader.ReadLine()
        return $line
    } finally {
        $client.Close()
    }
}

function Start-ReplicaProcess {
    param(
        [string]$Id,
        [string]$BaseRunDir,
        [int]$WsPort,
        [long]$QuotaBytes,
        [string]$Token = $null,
        [string[]]$ExtraProps = @()
    )
    New-Item -ItemType Directory -Path $BaseRunDir -Force | Out-Null
    $argsList = @() + $ExtraProps + @(
        "-cp", $script:ReplicaCp,
        "tpf.ReplicaService",
        $Id,
        "ws://127.0.0.1:$WsPort",
        "$QuotaBytes"
    )
    if ($Token) { $argsList += $Token }

    $stdoutFile = Join-Path $BaseRunDir ("rep-$Id-stdout-" + [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() + ".log")
    $stderrFile = Join-Path $BaseRunDir ("rep-$Id-stderr-" + [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() + ".log")
    return Start-Process -FilePath $script:RealJava -ArgumentList $argsList -WorkingDirectory $BaseRunDir `
        -RedirectStandardOutput $stdoutFile -RedirectStandardError $stderrFile -PassThru -NoNewWindow
}

function Stop-PidSafe([System.Diagnostics.Process]$Proc) {
    if ($null -ne $Proc) {
        try {
            $Proc.Refresh()
            if (-not $Proc.HasExited) {
                Stop-Process -Id $Proc.Id -Force -ErrorAction SilentlyContinue
                $Proc.WaitForExit(4000) | Out-Null
            }
        } catch {}
    }
}

function Get-EpochMs {
    return [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
}

function Wait-Condition {
    param(
        [scriptblock]$Condition,
        [int]$TimeoutSec = 60,
        [int]$PollMs = 300,
        [string]$Description = "condicao"
    )
    $deadline = [DateTime]::UtcNow.AddSeconds($TimeoutSec)
    while ([DateTime]::UtcNow -lt $deadline) {
        if (& $Condition) { return $true }
        Start-Sleep -Milliseconds $PollMs
    }
    Write-Warning "Timeout ($TimeoutSec s) em: $Description"
    return $false
}

function Parse-Stats([string]$StatsLine) {
    $map = @{}
    foreach ($part in $StatsLine.Split(";")) {
        $idx = $part.IndexOf("=")
        if ($idx -gt 0) {
            $map[$part.Substring(0, $idx)] = $part.Substring($idx + 1)
        }
    }
    return $map
}

function Invoke-ArquivoCheck {
    param(
        [string]$LeaderDir,
        [string[]]$ReplicaDirs,
        [string]$FalhasFile = $null,
        [int]$R = 3,
        [string]$OutFile = $null
    )
    $argsList = @("-Dtpf.r=$R", "-cp", $script:LiderCp, "tpf.ArquivoCheck", $LeaderDir) + $ReplicaDirs
    if ($FalhasFile -and (Test-Path $FalhasFile)) {
        $argsList += $FalhasFile
    }
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    $out = (& $script:RealJava @argsList 2>&1) -join "`n"
    $ErrorActionPreference = $prevEap
    if ($OutFile) {
        Set-Content -Path $OutFile -Value $out -Encoding UTF8
    }
    return $out
}

function Measure-DuravelLatency([string]$EventosFile) {
    if (-not (Test-Path $EventosFile)) { return @{ avg = 0; max = 0; count = 0 } }
    $regTs = @{}
    $chunkRange = @{}
    $latencias = New-Object System.Collections.Generic.List[double]

    foreach ($line in Get-Content $EventosFile) {
        $p = $line.Split(";")
        if ($p.Length -lt 3) { continue }
        $ts = [long]$p[0]
        $ev = $p[1]
        if ($ev -eq "REGISTO") {
            foreach ($tok in $p) {
                if ($tok.StartsWith("lsn=")) {
                    $lsn = [long]$tok.Substring(4)
                    $regTs[$lsn] = $ts
                }
            }
        } elseif ($ev -eq "SELADO") {
            $cid = $null; $de = 0L; $ate = 0L
            foreach ($tok in $p) {
                if ($tok.StartsWith("chunkId=")) { $cid = $tok.Substring(8) }
                elseif ($tok.StartsWith("de=")) { $de = [long]$tok.Substring(3) }
                elseif ($tok.StartsWith("ate=")) { $ate = [long]$tok.Substring(4) }
            }
            if ($cid) { $chunkRange[$cid] = @($de, $ate) }
        } elseif ($ev -eq "DURAVEL") {
            $cid = $p[2].Trim()
            if ($chunkRange.ContainsKey($cid)) {
                $r = $chunkRange[$cid]
                for ($l = $r[0]; $l -le $r[1]; $l++) {
                    if ($regTs.ContainsKey($l)) {
                        $dt = ($ts - $regTs[$l]) / 1000.0
                        if ($dt -ge 0) { $latencias.Add($dt) }
                    }
                }
            }
        }
    }
    if ($latencias.Count -eq 0) { return @{ avg = 0; max = 0; count = 0 } }
    $sum = 0.0; $max = 0.0
    foreach ($v in $latencias) {
        $sum += $v
        if ($v -gt $max) { $max = $v }
    }
    return @{ avg = [Math]::Round($sum / $latencias.Count, 3); max = [Math]::Round($max, 3); count = $latencias.Count }
}
