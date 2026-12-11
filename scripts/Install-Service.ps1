#Requires -Version 5.1
#Requires -RunAsAdministrator
# Run once from the extracted Windows package, in a folder writable only by administrators.
$ErrorActionPreference = 'Stop'
$exe = Join-Path $PSScriptRoot 'DataReplicator.exe'
if (!(Test-Path -LiteralPath $exe -PathType Leaf)) { throw 'Run the installer from the extracted application package.' }

$name = 'DataReplicator'
$account = "NT SERVICE\$name"
# A per-service virtual account gives this installation its own profile, without a stored password.
$result = Invoke-CimMethod -ClassName Win32_Service -MethodName Create -Arguments @{
    Name = $name
    DisplayName = $name
    PathName = '"{0}"' -f $exe
    ServiceType = [byte]16
    ErrorControl = [byte]1
    StartMode = 'Automatic'
    DesktopInteract = $false
    StartName = $account
}
if ($result.ReturnValue -ne 0) {
    throw "Windows service creation failed (Win32_Service error $($result.ReturnValue)). Check for an existing installation."
}
try {
    & icacls.exe $PSScriptRoot /grant "${account}:(OI)(CI)(RX)"
    if ($LASTEXITCODE) { throw 'Unable to grant the service read and execute access.' }
    & sc.exe failure $name reset= 86400 actions= restart/60000/restart/60000/restart/60000
    if ($LASTEXITCODE) { throw 'Unable to set the service recovery policy.' }
    Start-Service -Name $name
}
catch {
    Stop-Service -Name $name -ErrorAction SilentlyContinue
    & sc.exe delete $name
    throw
}
Write-Host 'DataReplicator started. Open http://127.0.0.1:5155/ locally to complete setup.'
