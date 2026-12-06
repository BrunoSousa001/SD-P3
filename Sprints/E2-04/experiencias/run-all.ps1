param(
    [string]$Only = "ALL"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

. (Join-Path $PSScriptRoot "common.ps1")

$MB = 1024L * 1024L
$QUOTAS = [ordered]@{ A = 8 * $MB; B = 2 * $MB; C = 4 * $MB; D = 6 * $MB }

function Should-Run([string]$Name) {
    return ($Only -eq "ALL") -or ($Only.Split(",") -contains $Name)
}

function Start-Cluster4 {
    param(
        [string]$RunDir,
        [int]$WsPort,
        [int]$CtlPort,
        [string[]]$LeaderProps = @(),
        [string[]]$ReplicaProps = @()
    )
    $liderDir = Join-Path $RunDir "lider"
    $pLider = Start-LeaderProcess -WorkDir $liderDir -WsPort $WsPort -CtlPort $CtlPort -ExtraProps $LeaderProps
    $reps = [ordered]@{}
    foreach ($id in $QUOTAS.Keys) {
        $tokResp = Send-LeaderCmd -CtlPort $CtlPort -Command "TOKEN"
        $tok = $tokResp.Split(";")[1]
        $reps[$id] = Start-ReplicaProcess -Id $id -BaseRunDir $RunDir -WsPort $WsPort -QuotaBytes $QUOTAS[$id] -Token $tok -ExtraProps $ReplicaProps
    }
    Wait-Condition -TimeoutSec 20 -Description "4 replicas vivas" -Condition {
        $st = Parse-Stats (Send-LeaderCmd -CtlPort $CtlPort -Command "STATS")
        ($st["A"] -like "VIVA:*") -and ($st["B"] -like "VIVA:*") -and ($st["C"] -like "VIVA:*") -and ($st["D"] -like "VIVA:*")
    } | Out-Null
    return @{ Lider = $pLider; LiderDir = $liderDir; Replicas = $reps }
}

function Stop-Cluster($Cluster) {
    if ($null -eq $Cluster) { return }
    foreach ($p in $Cluster.Replicas.Values) { Stop-PidSafe $p }
    Stop-PidSafe $Cluster.Lider
}

# =====================================================================
# 11(a) Reprodução da Figura 4
# =====================================================================
if (Should-Run "11a") {
    Write-Host "`n================ ENSAIO 11(a): Reprodução da Figura 4 ================" -ForegroundColor Cyan
    $dir = New-CleanDir (Join-Path $ResultsRoot "11a")
    $ws = 18110; $ctl = 18210
    $cl = $null; $pL2 = $null
    try {
        $cl = Start-Cluster4 -RunDir $dir -WsPort $ws -CtlPort $ctl -ReplicaProps @("-Dtpf.backoffMinMs=500","-Dtpf.backoffMaxMs=2000")

        # 90 registos em ~15s (3 lotes de 30 registos selados como c1, c2, c3)
        for ($lote = 0; $lote -lt 3; $lote++) {
            for ($i = 1; $i -le 30; $i++) {
                $n = $lote * 30 + $i
                Send-LeaderCmd -CtlPort $ctl -Command "REGISTAR Registo Figura4 numero $n conteudo confidencial" | Out-Null
            }
            Send-LeaderCmd -CtlPort $ctl -Command "SELAR" | Out-Null
            Start-Sleep -Seconds 2
        }

        Wait-Condition -TimeoutSec 15 -Description "3 chunks com R=3" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort $ctl -Command "STATS")
            ([int]$st["chunks"] -eq 3) -and ([int]$st["igual"] -eq 3)
        } | Out-Null

        # Publica manifesto v1 em A, B, C, D
        Send-LeaderCmd -CtlPort $ctl -Command "MANIFESTO" | Out-Null
        Wait-Condition -TimeoutSec 10 -Description "v1 em A,B,C,D" -Condition {
            (Test-Path (Join-Path $dir "dados-A\manifesto.bin")) -and (Test-Path (Join-Path $dir "dados-B\manifesto.bin"))
        } | Out-Null
        Start-Sleep -Seconds 1
        Write-Host "  Fase 1 OK: 90 registos em 3 chunks, manifesto v1 nas 4 réplicas."

        # Falha A (kill -9)
        $falhasFile = Join-Path $dir "falhas.txt"
        $tsFalhaA = Get-EpochMs
        Add-Content -Path $falhasFile -Value "A;$tsFalhaA"
        Stop-PidSafe $cl.Replicas["A"]
        Write-Host "  A terminada em $tsFalhaA -> a aguardar MORTA (30s) e reparação..."

        Wait-Condition -TimeoutSec 60 -Description "A MORTA e reparação R=3" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort $ctl -Command "STATS")
            ($st["A"] -like "MORTA:*") -and ([int]$st["igual"] -eq 3) -and ([int]$st["menos"] -eq 0)
        } | Out-Null

        # Garante manifesto v2 em B, C, D
        Send-LeaderCmd -CtlPort $ctl -Command "MANIFESTO" | Out-Null
        Start-Sleep -Seconds 1
        $lat = Measure-DuravelLatency (Join-Path $cl.LiderDir "eventos-lider.txt")
        Write-Host "  Reparação concluída (latência até DURAVEL: avg=$($lat.avg)s, max=$($lat.max)s, n=$($lat.count))."

        # Mais 5 registos (LSN 91-95) no chunk aberto e crash do líder antes de SELAGEM_MS
        for ($i = 91; $i -le 95; $i++) {
            Send-LeaderCmd -CtlPort $ctl -Command "REGISTAR Registo aberto nao selado $i" | Out-Null
        }
        Copy-Item (Join-Path $cl.LiderDir "registos.log") (Join-Path $cl.LiderDir "registos-ref.log") -Force
        Copy-Item (Join-Path $cl.LiderDir "eventos-lider.txt") (Join-Path $cl.LiderDir "eventos-lider-ref.txt") -Force

        Stop-PidSafe $cl.Lider
        Safe-DeleteLeaderDiskKeepKeys $cl.LiderDir
        Write-Host "  L1 terminado e disco apagado (mantidos master.key e replicas.txt)."

        # Arranca L2 (recuperarTudo automático) e faz A regressar durante a janela com manifesto v1
        $pL2 = Start-LeaderProcessNoWait -WorkDir $cl.LiderDir -WsPort $ws -CtlPort $ctl
        Start-Sleep -Seconds 2
        $cl.Replicas["A"] = Start-ReplicaProcess -Id "A" -BaseRunDir $dir -WsPort $ws -QuotaBytes $QUOTAS["A"] -ExtraProps @("-Dtpf.backoffMinMs=500","-Dtpf.backoffMaxMs=2000")
        Write-Host "  A relançada com manifesto v1 durante recuperarTudo()..."

        Wait-LeaderReady -CtlPort $ctl -TimeoutSec 40 | Out-Null
        Write-Host "  L2 recuperou! A aguardar reconciliação do excesso (DELETE em B)..."

        Wait-Condition -TimeoutSec 25 -Description "excesso removido R=3" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort $ctl -Command "STATS")
            ([int]$st["chunks"] -eq 3) -and ([int]$st["igual"] -eq 3) -and ([int]$st["mais"] -eq 0) -and ([int]$st["menos"] -eq 0)
        } | Out-Null
        Start-Sleep -Seconds 2

        $repDirs = @("dados-A","dados-B","dados-C","dados-D") | ForEach-Object { Join-Path $dir $_ }
        $rel = Invoke-ArquivoCheck -LeaderDir $cl.LiderDir -ReplicaDirs $repDirs -FalhasFile $falhasFile -R 3 -OutFile (Join-Path $dir "arquivocheck-11a.txt")
        Write-Host $rel
    } finally {
        Stop-PidSafe $pL2
        Stop-Cluster $cl
    }
}

# =====================================================================
# 11(b) Colocação com alfa = 0, 1 e 2
# =====================================================================
if (Should-Run "11b") {
    Write-Host "`n================ ENSAIO 11(b): Colocação (alfa = 0, 1, 2) ================" -ForegroundColor Cyan
    foreach ($alfa in @("0.0", "1.0", "2.0")) {
        $tag = "11b-alfa-$($alfa.Replace('.','_'))"
        Write-Host "`n--- 11(b) alfa=$alfa ---" -ForegroundColor Yellow
        $dir = New-CleanDir (Join-Path $ResultsRoot $tag)
        $ws = 18120 + [int]([double]$alfa * 10); $ctl = 18220 + [int]([double]$alfa * 10)
        $cl = $null
        try {
            $cl = Start-Cluster4 -RunDir $dir -WsPort $ws -CtlPort $ctl `
                -LeaderProps @("-Dtpf.alfa=$alfa","-Dtpf.reconciliacao=60000","-Dtpf.selagem=2000")
            # Envia registos de ~15 KB (~2 registos = 1 chunk de 32 KB) até surgir SUBREPLICADO (máx 400 registos)
            $subAtingido = $false
            $evFile = Join-Path $cl.LiderDir "eventos-lider.txt"
            $nEnviados = 0
            $t0 = Get-EpochMs
            for ($i = 1; $i -le 450; $i++) {
                Send-LeaderCmd -CtlPort $ctl -Command "RAJADA 1 0 BYTES=15000" | Out-Null
                $nEnviados = $i
                Start-Sleep -Milliseconds 50
                if (($i % 10) -eq 0 -and (Test-Path $evFile)) {
                    $txt = Get-Content $evFile -Raw
                    if ($txt -match ";SUBREPLICADO;") {
                        $subAtingido = $true
                        break
                    }
                }
            }
            Start-Sleep -Seconds 3
            $st = Parse-Stats (Send-LeaderCmd -CtlPort $ctl -Command "STATS")
            # Calcula volume lógico guardado (soma dos tamanhos dos chunks no catálogo que atingiram R=3)
            $catLines = Get-Content (Join-Path $cl.LiderDir "catalogo.txt")
            $volLogicoBytes = 0L; $chunksCompletos = 0
            foreach ($line in $catLines) {
                $p = $line.Split(";")
                if ($p.Length -ge 6) {
                    $reps = if ($p[4].Trim() -eq "") { 0 } else { $p[4].Split(",").Count }
                    if ($reps -ge 3) {
                        $volLogicoBytes += [long]$p[3]
                        $chunksCompletos++
                    }
                }
            }
            $volMB = [Math]::Round($volLogicoBytes / (1024.0 * 1024.0), 3)
            Write-Host "  alfa=$alfa | SUBREPLICADO=$subAtingido | registos=$nEnviados | chunks(R=3)=$chunksCompletos | volume lógico=$volMB MB"
            $repDirs = @("dados-A","dados-B","dados-C","dados-D") | ForEach-Object { Join-Path $dir $_ }
            $rel = Invoke-ArquivoCheck -LeaderDir $cl.LiderDir -ReplicaDirs $repDirs -R 3 -OutFile (Join-Path $dir "arquivocheck-$tag.txt")
            Write-Host $rel
        } finally {
            Stop-Cluster $cl
        }
    }
}

# =====================================================================
# 11(c) Falha de réplica (3 execuções com réplicas diferentes: A, C, D)
# =====================================================================
if (Should-Run "11c") {
    Write-Host "`n================ ENSAIO 11(c): Falha de réplica (3x: A, C, D) ================" -ForegroundColor Cyan
    $dir = New-CleanDir (Join-Path $ResultsRoot "11c")
    $ws = 18140; $ctl = 18240
    $cl = $null
    try {
        $cl = Start-Cluster4 -RunDir $dir -WsPort $ws -CtlPort $ctl -ReplicaProps @("-Dtpf.backoffMinMs=500","-Dtpf.backoffMaxMs=2000")
        $falhasFile = Join-Path $dir "falhas.txt"

        # Gera carga inicial + rajada em curso durante cada falha
        Send-LeaderCmd -CtlPort $ctl -Command "RAJADA 100 50 BYTES=2000" | Out-Null
        Send-LeaderCmd -CtlPort $ctl -Command "SELAR" | Out-Null
        Wait-Condition -TimeoutSec 20 -Description "chunks iniciais R=3" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort $ctl -Command "STATS")
            ([int]$st["chunks"] -ge 3) -and ([int]$st["menos"] -eq 0)
        } | Out-Null

        foreach ($alvo in @("A", "C", "D")) {
            Write-Host "`n--- 11(c) A falhar réplica $alvo durante rajada 100 100 ---" -ForegroundColor Yellow
            Send-LeaderCmd -CtlPort $ctl -Command "RAJADA 100 100 ASYNC BYTES=1500" | Out-Null
            Start-Sleep -Seconds 3

            $tsFalha = Get-EpochMs
            Add-Content -Path $falhasFile -Value "$alvo;$tsFalha"
            Stop-PidSafe $cl.Replicas[$alvo]
            Write-Host "  $alvo terminada em $tsFalha -> a aguardar MORTA e reparação R=3..."

            Wait-Condition -TimeoutSec 70 -Description "$alvo MORTA e reparada" -Condition {
                $st = Parse-Stats (Send-LeaderCmd -CtlPort $ctl -Command "STATS")
                ($st[$alvo] -like "MORTA:*") -and ([int]$st["menos"] -eq 0) -and ([int]$st["repEmCurso"] -eq 0)
            } | Out-Null

            Write-Host "  Reparação concluída para $alvo! A relançar $alvo após 10s..."
            Start-Sleep -Seconds 10
            $cl.Replicas[$alvo] = Start-ReplicaProcess -Id $alvo -BaseRunDir $dir -WsPort $ws -QuotaBytes $QUOTAS[$alvo] -ExtraProps @("-Dtpf.backoffMinMs=500","-Dtpf.backoffMaxMs=2000")

            Wait-Condition -TimeoutSec 30 -Description "$alvo regressou e excesso removido" -Condition {
                $st = Parse-Stats (Send-LeaderCmd -CtlPort $ctl -Command "STATS")
                ($st[$alvo] -like "VIVA:*") -and ([int]$st["mais"] -eq 0) -and ([int]$st["menos"] -eq 0)
            } | Out-Null
            Write-Host "  $alvo regressou e excesso removido!"
        }

        Send-LeaderCmd -CtlPort $ctl -Command "SELAR" | Out-Null
        Wait-Condition -TimeoutSec 20 -Description "convergência final 11c" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort $ctl -Command "STATS")
            ([int]$st["menos"] -eq 0) -and ([int]$st["mais"] -eq 0)
        } | Out-Null
        Start-Sleep -Seconds 2

        $lat = Measure-DuravelLatency (Join-Path $cl.LiderDir "eventos-lider.txt")
        Write-Host "  Latência até DURAVEL em 11(c): avg=$($lat.avg)s, max=$($lat.max)s, n=$($lat.count)"

        $repDirs = @("dados-A","dados-B","dados-C","dados-D") | ForEach-Object { Join-Path $dir $_ }
        $rel = Invoke-ArquivoCheck -LeaderDir $cl.LiderDir -ReplicaDirs $repDirs -FalhasFile $falhasFile -R 3 -OutFile (Join-Path $dir "arquivocheck-11c.txt")
        Write-Host $rel
    } finally {
        Stop-Cluster $cl
    }
}

# =====================================================================
# 11(d) Alteração de R (2 -> 4 -> 3) + Réplica E (10 MB) + 200 registos
# =====================================================================
if (Should-Run "11d") {
    Write-Host "`n================ ENSAIO 11(d): Alteração de R e Réplica E (10 MB) ================" -ForegroundColor Cyan
    $dir = New-CleanDir (Join-Path $ResultsRoot "11d")
    $ws = 18150; $ctl = 18250
    $cl = $null
    try {
        $cl = Start-Cluster4 -RunDir $dir -WsPort $ws -CtlPort $ctl
        Send-LeaderCmd -CtlPort $ctl -Command "RAJADA 120 30 BYTES=2000" | Out-Null
        Send-LeaderCmd -CtlPort $ctl -Command "SELAR" | Out-Null
        Wait-Condition -TimeoutSec 20 -Description "chunks iniciais R=3" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort $ctl -Command "STATS")
            ([int]$st["chunks"] -ge 4) -and ([int]$st["menos"] -eq 0) -and ([int]$st["mais"] -eq 0)
        } | Out-Null

        foreach ($novoR in @(2, 4, 3)) {
            $t0 = Get-EpochMs
            Send-LeaderCmd -CtlPort $ctl -Command "CONFIG R $novoR" | Out-Null
            Wait-Condition -TimeoutSec 30 -Description "convergencia R=$novoR" -Condition {
                $st = Parse-Stats (Send-LeaderCmd -CtlPort $ctl -Command "STATS")
                ([int]$st["menos"] -eq 0) -and ([int]$st["mais"] -eq 0)
            } | Out-Null
            $dt = [Math]::Round(((Get-EpochMs) - $t0) / 1000.0, 2)
            Write-Host "  /config r $novoR -> convergiu em $dt s"
        }

        $chunksAntesE = (Get-Content (Join-Path $cl.LiderDir "catalogo.txt") | ForEach-Object { $_.Split(";")[0] })
        $tokE = (Send-LeaderCmd -CtlPort $ctl -Command "TOKEN").Split(";")[1]
        $cl.Replicas["E"] = Start-ReplicaProcess -Id "E" -BaseRunDir $dir -WsPort $ws -QuotaBytes (10 * $MB) -Token $tokE
        Wait-Condition -TimeoutSec 15 -Description "E viva" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort $ctl -Command "STATS")
            $st.ContainsKey("E") -and ($st["E"] -like "VIVA:*")
        } | Out-Null

        # 200 registos novos (geram vários chunks novos para medir a fração recebida por E)
        Send-LeaderCmd -CtlPort $ctl -Command "RAJADA 200 20 BYTES=2500" | Out-Null
        Send-LeaderCmd -CtlPort $ctl -Command "SELAR" | Out-Null
        Wait-Condition -TimeoutSec 25 -Description "chunks novos com R=3" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort $ctl -Command "STATS")
            ([int]$st["menos"] -eq 0) -and ([int]$st["mais"] -eq 0)
        } | Out-Null
        Start-Sleep -Seconds 2

        $novosTotal = 0; $novosEmE = 0
        foreach ($line in Get-Content (Join-Path $cl.LiderDir "catalogo.txt")) {
            $p = $line.Split(";")
            if ($chunksAntesE -notcontains $p[0]) {
                $novosTotal++
                if ($p[4].Split(",") -contains "E") { $novosEmE++ }
            }
        }
        $pctE = if ($novosTotal -gt 0) { [Math]::Round(100.0 * $novosEmE / $novosTotal, 1) } else { 0 }
        Write-Host "  Réplica E (10 MB) recebeu $novosEmE / $novosTotal chunks novos ($pctE%)"

        $repDirs = @("dados-A","dados-B","dados-C","dados-D","dados-E") | ForEach-Object { Join-Path $dir $_ }
        $rel = Invoke-ArquivoCheck -LeaderDir $cl.LiderDir -ReplicaDirs $repDirs -R 3 -OutFile (Join-Path $dir "arquivocheck-11d.txt")
        Write-Host $rel
    } finally {
        Stop-Cluster $cl
    }
}

# =====================================================================
# 11(e) Falha do líder + 11(e) variante com manifesto antigo
# =====================================================================
if (Should-Run "11e") {
    Write-Host "`n================ ENSAIO 11(e) e 11(e)-variante: Falha do líder ================" -ForegroundColor Cyan
    foreach ($variante in @("normal", "manifesto-antigo")) {
        Write-Host "`n--- 11(e) ($variante) ---" -ForegroundColor Yellow
        $dir = New-CleanDir (Join-Path $ResultsRoot "11e-$variante")
        $ws = if ($variante -eq "normal") { 18160 } else { 18165 }
        $ctl = if ($variante -eq "normal") { 18260 } else { 18265 }
        $cl = $null; $pL2 = $null
        try {
            $cl = Start-Cluster4 -RunDir $dir -WsPort $ws -CtlPort $ctl -ReplicaProps @("-Dtpf.backoffMinMs=500","-Dtpf.backoffMaxMs=2000")

            # Lote inicial para criar manifesto v1 (guardado como cópia antiga para a variante)
            Send-LeaderCmd -CtlPort $ctl -Command "RAJADA 40 30 BYTES=1000" | Out-Null
            Send-LeaderCmd -CtlPort $ctl -Command "SELAR" | Out-Null
            Wait-Condition -TimeoutSec 15 -Description "chunk inicial" -Condition {
                $st = Parse-Stats (Send-LeaderCmd -CtlPort $ctl -Command "STATS")
                ([int]$st["chunks"] -ge 1) -and ([int]$st["igual"] -ge 1)
            } | Out-Null
            Send-LeaderCmd -CtlPort $ctl -Command "MANIFESTO" | Out-Null
            Start-Sleep -Seconds 1
            $copiaAntigaMan = Join-Path $dir "manifesto-v1-backup.bin"
            Copy-Item (Join-Path $dir "dados-A\manifesto.bin") $copiaAntigaMan -Force

            # Rajada 300 100 em curso; mata o líder a meio (~12s depois)
            Send-LeaderCmd -CtlPort $ctl -Command "RAJADA 300 100 ASYNC BYTES=1500" | Out-Null
            Start-Sleep -Seconds 12
            Send-LeaderCmd -CtlPort $ctl -Command "MANIFESTO" | Out-Null
            Start-Sleep -Milliseconds 1500

            Copy-Item (Join-Path $cl.LiderDir "registos.log") (Join-Path $cl.LiderDir "registos-ref.log") -Force
            Copy-Item (Join-Path $cl.LiderDir "eventos-lider.txt") (Join-Path $cl.LiderDir "eventos-lider-ref.txt") -Force

            Stop-PidSafe $cl.Lider
            Safe-DeleteLeaderDiskKeepKeys $cl.LiderDir

            if ($variante -eq "manifesto-antigo") {
                Copy-Item $copiaAntigaMan (Join-Path $dir "dados-A\manifesto.bin") -Force
                Write-Host "  manifesto.bin de A substituído pela cópia antiga v1."
            }

            $pL2 = Start-LeaderProcessNoWait -WorkDir $cl.LiderDir -WsPort $ws -CtlPort $ctl
            Wait-LeaderReady -CtlPort $ctl -TimeoutSec 40 | Out-Null
            Start-Sleep -Seconds 3

            $ev2 = Get-Content (Join-Path $cl.LiderDir "eventos-lider.txt") | Where-Object { $_ -match "MANIFESTO_ACEITE|RECUPERADO" }
            Write-Host "  Eventos recuperação L2:`n$($ev2 -join "`n")"

            $repDirs = @("dados-A","dados-B","dados-C","dados-D") | ForEach-Object { Join-Path $dir $_ }
            $rel = Invoke-ArquivoCheck -LeaderDir $cl.LiderDir -ReplicaDirs $repDirs -R 3 -OutFile (Join-Path $dir "arquivocheck-11e-$variante.txt")
            Write-Host $rel
        } finally {
            Stop-PidSafe $pL2
            Stop-Cluster $cl
        }
    }
}

# =====================================================================
# 11(f) Adulteração (1 byte em B, troca 2 .bin em C, apaga 3 .bin em D)
# =====================================================================
if (Should-Run "11f") {
    Write-Host "`n================ ENSAIO 11(f): Adulteração em B, C e D ================" -ForegroundColor Cyan
    $dir = New-CleanDir (Join-Path $ResultsRoot "11f")
    $ws = 18170; $ctl = 18270
    $cl = $null; $pL2 = $null
    try {
        $cl = Start-Cluster4 -RunDir $dir -WsPort $ws -CtlPort $ctl `
            -LeaderProps @("-Dtpf.reconciliacao=2000") -ReplicaProps @("-Dtpf.backoffMinMs=500","-Dtpf.backoffMaxMs=2000")

        # Cria 8 chunks distintos
        for ($c = 1; $c -le 8; $c++) {
            Send-LeaderCmd -CtlPort $ctl -Command "RAJADA 10 10 BYTES=1000" | Out-Null
            Send-LeaderCmd -CtlPort $ctl -Command "SELAR" | Out-Null
        }
        Wait-Condition -TimeoutSec 20 -Description "8 chunks com R=3" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort $ctl -Command "STATS")
            ([int]$st["chunks"] -eq 8) -and ([int]$st["igual"] -eq 8)
        } | Out-Null
        Send-LeaderCmd -CtlPort $ctl -Command "MANIFESTO" | Out-Null
        Start-Sleep -Seconds 1

        # 1) Alterar 1 byte de um .bin em B
        $binsB = @(Get-ChildItem (Join-Path $dir "dados-B\*.bin") | Where-Object { $_.Name -ne "manifesto.bin" })
        $usadosAdulteracao = @()
        if ($binsB.Count -ge 1) {
            $bBytes = [System.IO.File]::ReadAllBytes($binsB[0].FullName)
            $bBytes[0] = $bBytes[0] -bxor 0xFF
            [System.IO.File]::WriteAllBytes($binsB[0].FullName, $bBytes)
            $usadosAdulteracao += $binsB[0].Name
            Write-Host "  [B] Alterado 1 byte em $($binsB[0].Name)"
        }

        # 2) Trocar o conteúdo de dois .bin em C (evitando coincidir com o já alterado em B)
        $binsC = @(Get-ChildItem (Join-Path $dir "dados-C\*.bin") | Where-Object { $_.Name -ne "manifesto.bin" -and $usadosAdulteracao -notcontains $_.Name })
        if ($binsC.Count -lt 2) {
            $binsC = @(Get-ChildItem (Join-Path $dir "dados-C\*.bin") | Where-Object { $_.Name -ne "manifesto.bin" })
        }
        if ($binsC.Count -ge 2) {
            $c1 = [System.IO.File]::ReadAllBytes($binsC[0].FullName)
            $c2 = [System.IO.File]::ReadAllBytes($binsC[1].FullName)
            [System.IO.File]::WriteAllBytes($binsC[0].FullName, $c2)
            [System.IO.File]::WriteAllBytes($binsC[1].FullName, $c1)
            $usadosAdulteracao += $binsC[0].Name
            $usadosAdulteracao += $binsC[1].Name
            Write-Host "  [C] Trocados $($binsC[0].Name) <-> $($binsC[1].Name)"
        }

        # 3) Apagar três .bin em D sem terminar o processo (preferindo chunks não afetados em B/C)
        $binsD = @(Get-ChildItem (Join-Path $dir "dados-D\*.bin") | Where-Object { $_.Name -ne "manifesto.bin" -and $usadosAdulteracao -notcontains $_.Name })
        if ($binsD.Count -lt 3) {
            $binsD = @(Get-ChildItem (Join-Path $dir "dados-D\*.bin") | Where-Object { $_.Name -ne "manifesto.bin" })
        }
        $apagadosD = [Math]::Min(3, $binsD.Count)
        for ($i = 0; $i -lt $apagadosD; $i++) {
            Remove-Item $binsD[$i].FullName -Force
            Write-Host "  [D] Apagado $($binsD[$i].Name) sem terminar D"
        }

        # Executa /recuperar para todo o intervalo e várias rondas de reconciliação (desafios de posse + reparação)
        $recResp = Send-LeaderCmd -CtlPort $ctl -Command "RECUPERAR 1 80"
        Write-Host "  /recuperar 1 80 -> $recResp"

        # Corre desafios de posse e rondas durante 25s para apanhar alterações restantes
        for ($r = 1; $r -le 12; $r++) {
            Send-LeaderCmd -CtlPort $ctl -Command "RONDA" | Out-Null
            Start-Sleep -Milliseconds 500
        }

        $evAntesRecTotal = Get-Content (Join-Path $cl.LiderDir "eventos-lider.txt") | Where-Object { $_ -match "INTEGRIDADE|POSSE_FALHOU|REPARACAO" }
        Write-Host "  Eventos de deteção/reparação antes de recuperarTudo:`n$($evAntesRecTotal -join "`n")"

        # Agora faz recuperação total (conforme enunciado 11(f))
        Copy-Item (Join-Path $cl.LiderDir "registos.log") (Join-Path $cl.LiderDir "registos-ref.log") -Force
        Copy-Item (Join-Path $cl.LiderDir "eventos-lider.txt") (Join-Path $cl.LiderDir "eventos-lider-ref.txt") -Force
        Send-LeaderCmd -CtlPort $ctl -Command "MANIFESTO" | Out-Null
        Start-Sleep -Seconds 1

        Stop-PidSafe $cl.Lider
        Safe-DeleteLeaderDiskKeepKeys $cl.LiderDir

        $pL2 = Start-LeaderProcessNoWait -WorkDir $cl.LiderDir -WsPort $ws -CtlPort $ctl
        Wait-LeaderReady -CtlPort $ctl -TimeoutSec 40 | Out-Null
        Start-Sleep -Seconds 6

        $repDirs = @("dados-A","dados-B","dados-C","dados-D") | ForEach-Object { Join-Path $dir $_ }
        $rel = Invoke-ArquivoCheck -LeaderDir $cl.LiderDir -ReplicaDirs $repDirs -R 3 -OutFile (Join-Path $dir "arquivocheck-11f.txt")
        Write-Host $rel
    } finally {
        Stop-PidSafe $pL2
        Stop-Cluster $cl
    }
}

# =====================================================================
# FALHAS INJETADAS 1 a 6
# =====================================================================
if (Should-Run "falhas") {
    Write-Host "`n================ FALHAS INJETADAS 1 a 6 ================" -ForegroundColor Cyan

    # --- Falha 1: Reserva desativada com /rajada 200 10 ---
    Write-Host "`n--- Falha 1: semReserva ---" -ForegroundColor Yellow
    $dir = New-CleanDir (Join-Path $ResultsRoot "falha-1")
    $cl = $null
    try {
        # Quotas apertadas para B (300 KB) para provocar colisão imediata numa rajada 200 10 sem reservas
        $liderDir = Join-Path $dir "lider"
        $pL = Start-LeaderProcess -WorkDir $liderDir -WsPort 18181 -CtlPort 18281 -ExtraProps @("-Dtpf.falha.semReserva=true","-Dtpf.selagem=500","-Dtpf.reconciliacao=60000")
        $reps = [ordered]@{}
        $qF1 = [ordered]@{ A = 350L * 1024L; B = 200L * 1024L; C = 300L * 1024L; D = 300L * 1024L }
        foreach ($id in $qF1.Keys) {
            $tok = (Send-LeaderCmd -CtlPort 18281 -Command "TOKEN").Split(";")[1]
            $reps[$id] = Start-ReplicaProcess -Id $id -BaseRunDir $dir -WsPort 18181 -QuotaBytes $qF1[$id] -Token $tok -ExtraProps @("-Dtpf.periodo=5000")
        }
        $cl = @{ Lider = $pL; LiderDir = $liderDir; Replicas = $reps }
        Wait-Condition -TimeoutSec 15 -Description "4 replicas F1" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort 18281 -Command "STATS")
            ($st["A"] -like "VIVA:*") -and ($st["B"] -like "VIVA:*") -and ($st["C"] -like "VIVA:*") -and ($st["D"] -like "VIVA:*")
        } | Out-Null
        Send-LeaderCmd -CtlPort 18281 -Command "RAJADA 200 10 BYTES=8000" | Out-Null
        Send-LeaderCmd -CtlPort 18281 -Command "SELAR" | Out-Null
        Start-Sleep -Seconds 3
        $evQuotaTotal = 0
        foreach ($id in @("A","B","C","D")) {
            $ef = Join-Path $dir "eventos-$id.txt"
            if (Test-Path $ef) {
                $c = (@(Get-Content $ef | Where-Object { $_ -match ";QUOTA;" })).Count
                $evQuotaTotal += $c
                Write-Host "  Falha 1: eventos QUOTA em $id = $c"
            }
        }
        Write-Host "  Falha 1: total eventos QUOTA nas réplicas = $evQuotaTotal"
        $repDirs = @("dados-A","dados-B","dados-C","dados-D") | ForEach-Object { Join-Path $dir $_ }
        $rel = Invoke-ArquivoCheck -LeaderDir $liderDir -ReplicaDirs $repDirs -R 3 -OutFile (Join-Path $dir "arquivocheck-falha1.txt")
        Write-Host $rel
    } finally { Stop-Cluster $cl }

    # --- Falha 2: chunkId sobre texto em claro ---
    Write-Host "`n--- Falha 2: idClaro ---" -ForegroundColor Yellow
    $dir = New-CleanDir (Join-Path $ResultsRoot "falha-2")
    $cl = $null
    try {
        $cl = Start-Cluster4 -RunDir $dir -WsPort 18182 -CtlPort 18282 -LeaderProps @("-Dtpf.falha.idClaro=true","-Dtpf.reconciliacao=60000")
        Send-LeaderCmd -CtlPort 18282 -Command "REGISTAR Texto identico para Falha 2 zero knowledge" | Out-Null
        Send-LeaderCmd -CtlPort 18282 -Command "SELAR" | Out-Null
        Start-Sleep -Seconds 2
        $evA = if (Test-Path (Join-Path $dir "eventos-A.txt")) { @(Get-Content (Join-Path $dir "eventos-A.txt") | Where-Object { $_ -match "hash do chunk" }) } else { @() }
        Write-Host "  Falha 2: rejeições de hash em A = $((@($evA)).Count)"
        $repDirs = @("dados-A","dados-B","dados-C","dados-D") | ForEach-Object { Join-Path $dir $_ }
        $rel = Invoke-ArquivoCheck -LeaderDir $cl.LiderDir -ReplicaDirs $repDirs -R 3 -OutFile (Join-Path $dir "arquivocheck-falha2.txt")
        Write-Host $rel
    } finally { Stop-Cluster $cl }

    # --- Falha 3: ACK antes de gravar + halt imediato ---
    Write-Host "`n--- Falha 3: ackAntesGravar ---" -ForegroundColor Yellow
    $dir = New-CleanDir (Join-Path $ResultsRoot "falha-3")
    $cl = $null
    try {
        $liderDir = Join-Path $dir "lider"
        $pL = Start-LeaderProcess -WorkDir $liderDir -WsPort 18183 -CtlPort 18283 -ExtraProps @("-Dtpf.r=2","-Dtpf.reconciliacao=60000")
        $reps = [ordered]@{}
        foreach ($id in @("A", "B")) {
            $tok = (Send-LeaderCmd -CtlPort 18283 -Command "TOKEN").Split(";")[1]
            $reps[$id] = Start-ReplicaProcess -Id $id -BaseRunDir $dir -WsPort 18183 -QuotaBytes (4 * $MB) -Token $tok `
                -ExtraProps @("-Dtpf.falha.ackAntesGravar=true","-Dtpf.falha.ackAntesGravarHalt=true")
        }
        $cl = @{ Lider = $pL; LiderDir = $liderDir; Replicas = $reps }
        Wait-Condition -TimeoutSec 15 -Description "A e B vivas F3" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort 18283 -Command "STATS")
            ($st["A"] -like "VIVA:*") -and ($st["B"] -like "VIVA:*")
        } | Out-Null
        Send-LeaderCmd -CtlPort 18283 -Command "REGISTAR Registo fantasma marcado DURAVEL sem existir em disco" | Out-Null
        Send-LeaderCmd -CtlPort 18283 -Command "SELAR" | Out-Null
        Start-Sleep -Seconds 2
        $repDirs = @("dados-A","dados-B") | ForEach-Object { Join-Path $dir $_ }
        $rel = Invoke-ArquivoCheck -LeaderDir $liderDir -ReplicaDirs $repDirs -R 2 -OutFile (Join-Path $dir "arquivocheck-falha3.txt")
        Write-Host $rel
    } finally { Stop-Cluster $cl }

    # --- Falha 4: Reconciliador conta só VIVA com réplica suspensa 10s (NtSuspendProcess / NtResumeProcess) ---
    Write-Host "`n--- Falha 4: soViva + suspensão 10s (kill -STOP / kill -CONT) ---" -ForegroundColor Yellow
    $dir = New-CleanDir (Join-Path $ResultsRoot "falha-4")
    $cl = $null
    try {
        $cl = Start-Cluster4 -RunDir $dir -WsPort 18184 -CtlPort 18284 -LeaderProps @("-Dtpf.falha.soViva=true","-Dtpf.reconciliacao=2000")
        Send-LeaderCmd -CtlPort 18284 -Command "RAJADA 30 20 BYTES=1000" | Out-Null
        Send-LeaderCmd -CtlPort 18284 -Command "SELAR" | Out-Null
        Wait-Condition -TimeoutSec 15 -Description "chunks R=3 F4" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort 18284 -Command "STATS")
            ([int]$st["chunks"] -ge 1) -and ([int]$st["menos"] -eq 0)
        } | Out-Null

        # Suspende A por 10s (< MORTA_MS=30s, mas > SUSPEITA_MS=6s)
        $pidA = $cl.Replicas["A"].Id
        Write-Host "  A suspender réplica A (PID $pidA) por 10s via NtSuspendProcess..."
        [Win32ProcControl]::Suspend($pidA)
        Start-Sleep -Seconds 10
        [Win32ProcControl]::Resume($pidA)
        Write-Host "  Réplica A retomada via NtResumeProcess!"
        Start-Sleep -Seconds 5

        $evF4 = Get-Content (Join-Path $cl.LiderDir "eventos-lider.txt") | Where-Object { $_ -match "SUSPEITA|MORTA|SUBREPLICADO|REPARACAO|EXCESSO|REMOVIDO" }
        Write-Host "  Eventos Falha 4:`n$($evF4 -join "`n")"
        $repDirs = @("dados-A","dados-B","dados-C","dados-D") | ForEach-Object { Join-Path $dir $_ }
        $rel = Invoke-ArquivoCheck -LeaderDir $cl.LiderDir -ReplicaDirs $repDirs -R 3 -OutFile (Join-Path $dir "arquivocheck-falha4.txt")
        Write-Host $rel
    } finally { Stop-Cluster $cl }

    # --- Falha 5: recuperarTudo aceita o primeiro manifesto (antigo v1) ---
    Write-Host "`n--- Falha 5: primeiroManifesto ---" -ForegroundColor Yellow
    $dir = New-CleanDir (Join-Path $ResultsRoot "falha-5")
    $cl = $null; $pL2 = $null
    try {
        $cl = Start-Cluster4 -RunDir $dir -WsPort 18185 -CtlPort 18285 -ReplicaProps @("-Dtpf.backoffMinMs=400","-Dtpf.backoffMaxMs=1500")
        Send-LeaderCmd -CtlPort 18285 -Command "RAJADA 20 10 BYTES=500" | Out-Null
        Send-LeaderCmd -CtlPort 18285 -Command "SELAR" | Out-Null
        Wait-Condition -TimeoutSec 15 -Description "c1 F5" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort 18285 -Command "STATS")
            ([int]$st["chunks"] -eq 1) -and ([int]$st["igual"] -eq 1)
        } | Out-Null
        Send-LeaderCmd -CtlPort 18285 -Command "MANIFESTO" | Out-Null
        Start-Sleep -Seconds 1
        $copiaV1 = Join-Path $dir "v1.bin"
        Copy-Item (Join-Path $dir "dados-A\manifesto.bin") $copiaV1 -Force

        Send-LeaderCmd -CtlPort 18285 -Command "RAJADA 20 10 BYTES=500" | Out-Null
        Send-LeaderCmd -CtlPort 18285 -Command "SELAR" | Out-Null
        Wait-Condition -TimeoutSec 15 -Description "c2 F5" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort 18285 -Command "STATS")
            ([int]$st["chunks"] -eq 2) -and ([int]$st["igual"] -eq 2)
        } | Out-Null
        Send-LeaderCmd -CtlPort 18285 -Command "MANIFESTO" | Out-Null
        Start-Sleep -Seconds 1

        Copy-Item (Join-Path $cl.LiderDir "registos.log") (Join-Path $cl.LiderDir "registos-ref.log") -Force
        Copy-Item (Join-Path $cl.LiderDir "eventos-lider.txt") (Join-Path $cl.LiderDir "eventos-lider-ref.txt") -Force
        Stop-Cluster $cl
        Safe-DeleteLeaderDiskKeepKeys $cl.LiderDir

        # A fica com v1 e liga primeiro; B, C, D ligam 1.5s depois com v2
        Copy-Item $copiaV1 (Join-Path $dir "dados-A\manifesto.bin") -Force
        $pL2 = Start-LeaderProcessNoWait -WorkDir $cl.LiderDir -WsPort 18185 -CtlPort 18285 -ExtraProps @("-Dtpf.falha.primeiroManifesto=true")
        Start-Sleep -Milliseconds 500
        $cl.Replicas["A"] = Start-ReplicaProcess -Id "A" -BaseRunDir $dir -WsPort 18185 -QuotaBytes $QUOTAS["A"]
        Start-Sleep -Seconds 2
        foreach ($id in @("B","C","D")) {
            $cl.Replicas[$id] = Start-ReplicaProcess -Id $id -BaseRunDir $dir -WsPort 18185 -QuotaBytes $QUOTAS[$id]
        }
        Wait-LeaderReady -CtlPort 18285 -TimeoutSec 30 | Out-Null
        Start-Sleep -Seconds 2

        $repDirs = @("dados-A","dados-B","dados-C","dados-D") | ForEach-Object { Join-Path $dir $_ }
        $rel = Invoke-ArquivoCheck -LeaderDir $cl.LiderDir -ReplicaDirs $repDirs -R 3 -OutFile (Join-Path $dir "arquivocheck-falha5.txt")
        Write-Host $rel
    } finally {
        Stop-PidSafe $pL2
        Stop-Cluster $cl
    }

    # --- Falha 6: nonce fixo a zero em todos os chunks ---
    Write-Host "`n--- Falha 6: nonceZero ---" -ForegroundColor Yellow
    $dir = New-CleanDir (Join-Path $ResultsRoot "falha-6")
    $cl = $null
    try {
        $cl = Start-Cluster4 -RunDir $dir -WsPort 18186 -CtlPort 18286 -LeaderProps @("-Dtpf.falha.nonceZero=true")
        for ($c = 1; $c -le 3; $c++) {
            Send-LeaderCmd -CtlPort 18286 -Command "RAJADA 5 10 BYTES=500" | Out-Null
            Send-LeaderCmd -CtlPort 18286 -Command "SELAR" | Out-Null
        }
        Wait-Condition -TimeoutSec 15 -Description "3 chunks F6" -Condition {
            $st = Parse-Stats (Send-LeaderCmd -CtlPort 18286 -Command "STATS")
            ([int]$st["chunks"] -eq 3) -and ([int]$st["igual"] -eq 3)
        } | Out-Null
        $hdrs = Get-ChildItem (Join-Path $cl.LiderDir "selados\*.hdr") | ForEach-Object { (Get-Content $_.FullName -Raw).Trim() }
        Write-Host "  Falha 6 cabeçalhos .hdr (todos com nonce AAAAAAAAAAAAAAAA):`n$($hdrs -join "`n")"
        $repDirs = @("dados-A","dados-B","dados-C","dados-D") | ForEach-Object { Join-Path $dir $_ }
        $rel = Invoke-ArquivoCheck -LeaderDir $cl.LiderDir -ReplicaDirs $repDirs -R 3 -OutFile (Join-Path $dir "arquivocheck-falha6.txt")
        Write-Host $rel
    } finally { Stop-Cluster $cl }
}

Write-Host "`n================ TODAS AS EXPERIÊNCIAS CONCLUÍDAS ================" -ForegroundColor Green
