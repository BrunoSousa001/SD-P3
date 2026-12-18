# Compila os 4 projetos rep03 + a suite de testes e executa todos os ensaios (7a-7e e Falhas 8)
$ErrorActionPreference = "Stop"

& powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "compilar.ps1")

$testOut = Join-Path $PSScriptRoot "testes\out"
if (Test-Path $testOut) { Remove-Item $testOut -Recurse -Force }
New-Item -ItemType Directory -Path $testOut | Out-Null

$cp = (Join-Path $PSScriptRoot "rep03-lider\out") + ";" +
      (Join-Path $PSScriptRoot "rep03-produtor\out") + ";" +
      (Join-Path $PSScriptRoot "rep03-replica\out") + ";" +
      (Join-Path $PSScriptRoot "rep03-processador\out")

$testSrc = Join-Path $PSScriptRoot "testes\src\rep03\TestSuiteRep03.java"
& javac -encoding UTF-8 --release 11 -cp $cp -d $testOut $testSrc
if ($LASTEXITCODE -ne 0) { throw "Falha a compilar TestSuiteRep03" }

& java "-Dfile.encoding=UTF-8" -cp "$testOut;$cp" rep03.TestSuiteRep03 $PSScriptRoot
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
