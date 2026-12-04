param(
    [ValidateSet('postgres', 'redis', 'queue')]
    [string]$Strategy,
    [ValidateSet('api', 'worker')]
    [string]$CrashService = 'api',
    [ValidateRange(10, 100)]
    [int]$ArrivalRate = 50,
    [ValidateRange(25, 90)]
    [int]$DurationSeconds = 30
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'benchmark.ps1')
$workerCrash = $CrashService -eq 'worker'
if (-not $Strategy) { $Strategy = if ($workerCrash) { 'queue' } else { 'postgres' } }
if ($workerCrash -and $Strategy -ne 'queue') { throw 'The worker crash requires the queue strategy' }
$previousStrategy = $env:RESERVATION_STRATEGY
$loadJob = $null
$replicaStopped = $false
Push-Location -LiteralPath (Join-Path $PSScriptRoot '..')
try {
    Start-BenchmarkStack -Mode $Strategy -ReplicaCount 2 -Build
    $profiles = @(if ($workerCrash) { '--profile'; 'queue' })
    $expectedContainers = if ($workerCrash) { 1 } else { 2 }
    $containers = @(docker compose @profiles ps --status running --quiet $CrashService)
    if ($LASTEXITCODE -ne 0 -or $containers.Count -ne $expectedContainers) {
        throw "Expected $expectedContainers running containers for $CrashService"
    }
    $target = $containers[0]
    $addressFormat = '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}'
    if (-not $workerCrash) {
        $address = docker inspect --format $addressFormat $target
        if ($LASTEXITCODE -ne 0 -or -not $address) { throw 'Could not locate the target API replica' }
        $upstreamBeforeCrash = "${address}:8000"
    }

    $crashLabel = if ($workerCrash) { "$CrashService-$Strategy" } else { $Strategy }
    $runName = "crash-$crashLabel-$(Get-Date -Format yyyyMMdd-HHmmss)-$([guid]::NewGuid().ToString('N').Substring(0, 6))"
    $runDirectory = Join-Path 'results' $runName
    New-Item -ItemType Directory -Path $runDirectory -Force | Out-Null
    $receiptFile = Join-Path $runDirectory 'receipts.log'
    $eventId = New-BenchmarkEvent -Name $runName -Seats 1
    $k6Args = Get-K6DockerArgs -RunPath "/results/$runName" -EventId $eventId -Seats 1 `
        -ArrivalRate $ArrivalRate -DurationSeconds $DurationSeconds -CrashService $CrashService

    $loadJob = Start-Job -ArgumentList (Get-Location).Path, $k6Args -ScriptBlock {
        param($workingDirectory, $dockerArgs)
        $ErrorActionPreference = 'Continue'
        Set-Location -LiteralPath $workingDirectory
        docker @dockerArgs 2>&1 | ForEach-Object { $_.ToString() }
        if ($LASTEXITCODE -ne 0) { throw "k6 exited with code $LASTEXITCODE" }
    }

    $warmupDeadline = [DateTimeOffset]::UtcNow.AddSeconds(35)
    do {
        if ($loadJob.State -in @('Failed', 'Completed', 'Stopped')) {
            Receive-Job -Job $loadJob
            throw 'Load ended before the crash could be injected'
        }
        if (Test-Path -LiteralPath $receiptFile) {
            $warmup = @(Get-Content -LiteralPath $receiptFile -Tail 30)
            $targetObserved = if ($workerCrash) {
                $warmup -match '"status":"(confirmed|rejected)"'
            } else {
                $warmup -match [regex]::Escape($upstreamBeforeCrash)
            }
            if ($warmup.Count -ge 15 -and $targetObserved) { break }
        }
        if ([DateTimeOffset]::UtcNow -ge $warmupDeadline) { throw 'Did not observe successful load before the crash' }
        Start-Sleep -Milliseconds 200
    } while ($true)

    Start-Sleep -Seconds 3
    Write-Host "Killing $CrashService container $($target.Substring(0, 12)) while k6 is sending traffic"
    $killRequestedAt = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
    docker kill --signal KILL $target | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Could not kill the target replica' }
    $replicaStopped = $true
    $killedAt = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
    Start-Sleep -Seconds 5
    $restartRequestedAt = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
    docker start $target | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Could not restart the target replica' }
    $replicaStopped = $false

    $readyDeadline = [DateTimeOffset]::UtcNow.AddSeconds(20)
    do {
        $healthStatus = docker inspect --format '{{.State.Health.Status}}' $target
        if ($LASTEXITCODE -ne 0) { throw 'Could not check the restarted replica' }
        if ($healthStatus -eq 'healthy') { break }
        if ([DateTimeOffset]::UtcNow -ge $readyDeadline) { throw 'The restarted replica did not become healthy' }
        Start-Sleep -Milliseconds 200
    } while ($true)
    $healthyAt = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
    if (-not $workerCrash) {
        $restoredAddress = docker inspect --format $addressFormat $target
        if ($LASTEXITCODE -ne 0 -or -not $restoredAddress) { throw 'Could not locate the restarted replica' }
        $upstreamAfterRestart = "${restoredAddress}:8000"
    }

    Wait-Job -Job $loadJob -Timeout ($DurationSeconds + 15) | Out-Null
    Receive-Job -Job $loadJob
    if ($loadJob.State -ne 'Completed') { throw "k6 did not finish successfully: $($loadJob.State)" }
    $metrics = (Get-Content -LiteralPath (Join-Path $runDirectory 'summary.json') -Raw | ConvertFrom-Json).metrics
    $dbCheck = Get-Content -LiteralPath $receiptFile |
        docker compose exec -T api python -m scripts.benchmark_db check --event-id $eventId `
            --attempts $metrics.iterations.count --allow-unresolved
    if ($LASTEXITCODE -ne 0) { throw 'Database invariant verification failed after the crash' }
    $dbCheck | Write-Host

    $receipts = @(Read-BenchmarkReceipts -ReceiptFile $receiptFile)
    $completed = @($receipts | Where-Object { $_.status -in @('confirmed', 'rejected') })
    $whileDown = @($completed | Where-Object {
        $_.started_at_ms -ge $killedAt -and $_.finished_at_ms -lt $restartRequestedAt
    } | Sort-Object -Property finished_at_ms)
    $reportFile = Join-Path $runDirectory 'crash-summary.json'
    $report = [ordered]@{
        strategy = $Strategy
        crash_service = $CrashService
        replicas_before_crash = 2
        event_id = $eventId
        configured_arrival_rate_per_second = $ArrivalRate
        duration_seconds = $DurationSeconds
        target_replica = $target
        kill_requested_at_ms = $killRequestedAt
        kill_completed_at_ms = $killedAt
        restart_requested_at_ms = $restartRequestedAt
        replica_down_ms = $restartRequestedAt - $killedAt
        restart_to_healthy_ms = $healthyAt - $restartRequestedAt
        decisions_while_replica_down = $whileDown.Count
        submitted_attempts = $receipts.Count
        dropped_iterations = [int]$metrics.dropped_iterations.count
        completed_decisions = $completed.Count
        confirmed_bookings = @($completed | Where-Object { $_.status -eq 'confirmed' }).Count
        initial_submission_errors = @($receipts | Where-Object { $_.first_submit_status -notin @(201, 202, 409) }).Count
        client_retries = @($receipts | Where-Object { $_.retried }).Count
        unresolved_client_requests = $receipts.Count - $completed.Count
        double_bookings = 0
        database_check = $dbCheck -join "`n"
    }
    if ($workerCrash) {
        $accepted = @($receipts | Where-Object { $_.submit_status -eq 202 })
        $acceptedWhileDown = @($accepted | Where-Object {
            $_.submitted_at_ms -ge $killedAt -and $_.submitted_at_ms -lt $restartRequestedAt
        })
        if ($acceptedWhileDown.Count -eq 0) { throw 'The test observed no broker acknowledgements during the outage' }
        $resolvedCohort = @($acceptedWhileDown | Where-Object { $_.status -in @('confirmed', 'rejected') } |
            Sort-Object -Property finished_at_ms)
        $report['accepted_total'] = $accepted.Count
        $report['accepted_without_client_decision'] = @($accepted | Where-Object { $_.status -eq 'unresolved' }).Count
        $report['accepted_while_worker_down'] = $acceptedWhileDown.Count
        $report['pending_observed_while_down_cohort'] = @($acceptedWhileDown | Where-Object { $_.observed_pending }).Count
        $report['resolved_while_down_cohort'] = $resolvedCohort.Count
        $report['unresolved_while_down_cohort'] = $acceptedWhileDown.Count - $resolvedCohort.Count
        $report['restart_to_last_outage_cohort_decision_ms'] = if ($resolvedCohort.Count -eq $acceptedWhileDown.Count) {
            $resolvedCohort[-1].finished_at_ms - $restartRequestedAt
        } else { $null }
    } else {
        if ($whileDown.Count -eq 0) { throw 'Could not verify that the surviving replica kept serving requests' }
        $returned = $completed | Where-Object {
            $_.started_at_ms -ge $restartRequestedAt -and $_.upstream -eq $upstreamAfterRestart
        } | Sort-Object -Property finished_at_ms | Select-Object -First 1
        if (-not $returned) { throw 'The restarted replica did not serve requests before the run ended' }
        $report['killed_upstream'] = $upstreamBeforeCrash
        $report['restarted_upstream'] = $upstreamAfterRestart
        $report['restart_to_first_routed_decision_ms'] = $returned.finished_at_ms - $restartRequestedAt
        $report['kill_to_first_surviving_decision_ms'] = $whileDown[0].finished_at_ms - $killedAt
    }
    $report | ConvertTo-Json | Set-Content -LiteralPath $reportFile -Encoding UTF8
    Write-Host "Crash test results saved to $reportFile"
} finally {
    if ($replicaStopped) { docker start $target | Out-Null }
    if ($loadJob) {
        if ($loadJob.State -eq 'Running') { Stop-Job -Job $loadJob }
        Remove-Job -Job $loadJob -Force
    }
    $env:RESERVATION_STRATEGY = $previousStrategy
    Pop-Location
}
