# Run on a clean, elevated Windows CI runner. Test the ZIP outside the source tree.
param([Parameter(Mandatory)][string] $Archive)
$ErrorActionPreference = 'Stop'

$name = 'DataReplicator'
$install = Join-Path $env:ProgramFiles ('DataReplicator CI ' + [guid]::NewGuid().ToString('N'))
$exe = Join-Path $install 'DataReplicator.exe'
$created = $false
$baseUrl = 'http://127.0.0.1:5155'

function Wait-DataReplicatorDashboard {
    $deadline = [DateTime]::UtcNow.AddSeconds(45)
    while ([DateTime]::UtcNow -lt $deadline) {
        if ((Get-Service -Name $name).Status -ne 'Running') {
            throw 'The service stopped before the dashboard was ready.'
        }
        try {
            $response = Invoke-WebRequest "$baseUrl/" -NoProxy -TimeoutSec 5
            if ($response.StatusCode -eq 200 -and $response.Content -match 'Configure this node') {
                return
            }
        }
        catch {
            Write-Host "Waiting for Kestrel ($($_.Exception.Message))"
        }
        Start-Sleep -Seconds 1
    }
    throw 'The dashboard did not return an HTML page on its default listener.'
}

try {
    Expand-Archive -LiteralPath $Archive -DestinationPath $install
    if (!(Test-Path $exe -PathType Leaf)) { throw 'Missing self-contained executable.' }
    foreach ($guide in @('pilot.md', 'recovery.md', 'incremental-reconciliation.md', 'distributor-capacity.md',
                          'distributor-architecture.md', 'failover-qualification.md', 'qualification.md', 'restore-rehearsal.md')) {
        if (!(Test-Path (Join-Path $install $guide) -PathType Leaf)) { throw "Missing pilot guide $guide" }
    }
    & (Join-Path $install 'Install-Service.ps1')
    $created = $true
    Wait-DataReplicatorDashboard
    # Retain a real form across a restart to exercise the service profile's DPAPI keys.
    $form = Invoke-WebRequest "$baseUrl/Bootstrap" -NoProxy -TimeoutSec 10 -SessionVariable browser
    $token = [regex]::Match($form.Content, 'name="__RequestVerificationToken"[^>]*value="([^"]+)"')
    if (!$token.Success) { throw 'The setup form did not include an antiforgery token.' }

    Restart-Service -Name $name
    Wait-DataReplicatorDashboard
    # Blank fields must fail model validation without connecting to any server.
    $resubmitted = Invoke-WebRequest "$baseUrl/Bootstrap" -WebSession $browser -NoProxy -TimeoutSec 10 `
        -Method Post -Body @{ __RequestVerificationToken = $token.Groups[1].Value }
    if ($resubmitted.StatusCode -ne 200 -or $resubmitted.Content -notmatch 'Configure this node') {
        throw 'The setup form could not be validated after service restart.'
    }
}
finally {
    if ($created) {
        Stop-Service -Name $name -ErrorAction Continue
        & sc.exe delete $name
    }
    # The service can report Stopped before Windows releases its executable.
    # Retry only cleanup of this run's private directory. A persistent lock fails CI.
    $deadline = [DateTime]::UtcNow.AddSeconds(30)
    while (Test-Path -LiteralPath $install) {
        try {
            Remove-Item -LiteralPath $install -Recurse -Force -ErrorAction Stop
            break
        }
        catch [System.IO.IOException], [System.UnauthorizedAccessException] {
            if ([DateTime]::UtcNow -ge $deadline) { throw }
            Start-Sleep -Milliseconds 250
        }
    }
}
