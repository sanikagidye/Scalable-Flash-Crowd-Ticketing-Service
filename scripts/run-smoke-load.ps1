param(
    [ValidateSet('postgres', 'redis', 'queue')]
    [string[]]$Strategy = @('postgres', 'redis', 'queue'),
    [ValidateRange(1, 65535)]
    [int]$VirtualUsers = 20,
    [ValidateRange(1, 10000)]
    [int]$Seats = 1,
    [ValidateRange(1, 8)]
    [int[]]$Replicas = @(1),
    [ValidateRange(1, 10)]
    [int]$Repetitions = 1,
    [switch]$AllowUnresolved
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'benchmark.ps1')
$previousStrategy = $env:RESERVATION_STRATEGY
Push-Location -LiteralPath (Join-Path $PSScriptRoot '..')
try {
    $batchName = "scaling-$(Get-Date -Format yyyyMMdd-HHmmss)-$([guid]::NewGuid().ToString('N').Substring(0, 6))"
    $batchDirectory = Join-Path 'results' $batchName
    $reportFile = Join-Path $batchDirectory 'scaling.csv'

    foreach ($mode in $Strategy) {
        $build = $true
        foreach ($replicaCount in $Replicas) {
            Start-BenchmarkStack -Mode $mode -ReplicaCount $replicaCount -Build:$build
            $build = $false

            foreach ($iteration in 1..$Repetitions) {
                $runName = "$mode-$replicaCount-replicas-run-$iteration"
                $runDirectory = Join-Path $batchDirectory $runName
                New-Item -ItemType Directory -Path $runDirectory -Force | Out-Null
                $eventId = New-BenchmarkEvent -Name "$batchName/$runName" -Seats $Seats
                Write-Host "Running $mode with $replicaCount replicas, $VirtualUsers users, $Seats seats, repetition $iteration"

                $k6Args = Get-K6DockerArgs -RunPath "/results/$batchName/$runName" -EventId $eventId `
                    -Seats $Seats -VirtualUsers $VirtualUsers -AllowUnresolved:$AllowUnresolved
                docker @k6Args
                $loadExitCode = $LASTEXITCODE

                $receiptFile = Join-Path $runDirectory 'receipts.log'
                $checkFlags = @(if ($AllowUnresolved) { '--allow-unresolved' })
                $checkOutput = @(Get-Content -LiteralPath $receiptFile |
                    docker compose exec -T api python -m scripts.benchmark_db check --event-id $eventId `
                        --attempts $VirtualUsers --json-summary @checkFlags)
                if ($LASTEXITCODE -ne 0 -or $loadExitCode -ne 0) { throw "Benchmark verification failed for $runName" }
                $checkOutput | Select-Object -SkipLast 1 | Write-Host
                $database = $checkOutput[-1] | ConvertFrom-Json

                $receipts = @(Read-BenchmarkReceipts -ReceiptFile $receiptFile)
                $upstreams = @($receipts | ForEach-Object { $_.upstream } | Where-Object { $_ } | Sort-Object -Unique)
                if (-not $AllowUnresolved -and $upstreams.Count -ne $replicaCount) {
                    throw "Expected $replicaCount NGINX backends during $runName, saw $($upstreams.Count)"
                }
                $metrics = (Get-Content -LiteralPath (Join-Path $runDirectory 'summary.json') -Raw | ConvertFrom-Json).metrics
                $decision = $metrics.decision_latency_ms
                $p50 = $p95 = $p99 = $null
                if ($decision) {
                    $p50 = [Math]::Round($decision.'p(50)', 2)
                    $p95 = [Math]::Round($decision.'p(95)', 2)
                    $p99 = [Math]::Round($decision.'p(99)', 2)
                }
                $unresolved = @($receipts | Where-Object { $_.status -eq 'unresolved' })
                [pscustomobject]@{
                    strategy = $mode
                    replicas = $replicaCount
                    repetition = $iteration
                    event_id = $eventId
                    virtual_users = $VirtualUsers
                    seats = $Seats
                    observed_backends = $upstreams.Count
                    decisions = [int]$metrics.decisions.count
                    decisions_per_second = [Math]::Round([double]$metrics.decisions.rate, 2)
                    confirmed = [int]$metrics.confirmed_bookings.count
                    confirmed_per_second = [Math]::Round([double]$metrics.confirmed_bookings.rate, 2)
                    rejected = @($receipts | Where-Object { $_.status -eq 'rejected' }).Count
                    p50_decision_ms = $p50
                    p95_decision_ms = $p95
                    p99_decision_ms = $p99
                    p95_submission_ms = [Math]::Round($metrics.submission_latency_ms.'p(95)', 2)
                    request_errors = $unresolved.Count
                    redis_lock_timeouts = @($unresolved | Where-Object { $_.error_detail -eq 'Timed out waiting for the seat lock' }).Count
                    client_timeouts = @($unresolved | Where-Object {
                        ($_.submit_status -eq 0 -or ($null -ne $_.last_poll_status -and $_.last_poll_status -eq 0)) -and
                        $_.error_detail -match 'timed out|timeout|deadline exceeded'
                    }).Count
                    unresolved_final_in_database = [int]$database.unresolved_final_in_database
                    pending_in_database = [int]$database.pending
                    accepted = [int]$database.accepted
                    accepted_final_in_database = [int]$database.accepted_final_in_database
                    retries = @($receipts | Where-Object { $_.retried }).Count
                    double_bookings = 0
                    artifacts = $runName
                } | Export-Csv -Path $reportFile -Append -NoTypeInformation
                Write-Host "Saved $runName to $runDirectory"
            }
        }
    }
    Write-Host "Benchmark results saved to $reportFile"
} finally {
    $env:RESERVATION_STRATEGY = $previousStrategy
    Pop-Location
}
