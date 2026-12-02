param(
    [Parameter(Mandatory=$true, Position=0)][string]$Id,
    [Parameter(Mandatory=$false, Position=1)][string]$Url = "ws://localhost:8765",
    [Parameter(Mandatory=$false, Position=2)][long]$QuotaBytes = 10485760,
    [Parameter(Mandatory=$false, Position=3)][string]$Token = ""
)

$dir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $dir

$execArgs = "$Id $Url $QuotaBytes"
if ($Token -ne "") {
    $execArgs = "$execArgs $Token"
}

java "-Dmaven.multiModuleProjectDirectory=$dir" -cp ".mvn\wrapper\maven-wrapper.jar" org.apache.maven.wrapper.MavenWrapperMain compile exec:java "-Dexec.args=$execArgs"
