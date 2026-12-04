function Wait-BenchmarkBackends {
    param([int]$ReplicaCount)

    $apiContainers = @(docker compose ps --status running --quiet api)
    if ($LASTEXITCODE -ne 0 -or $apiContainers.Count -ne $ReplicaCount) {
        throw "Expected $ReplicaCount running API replicas"
    }
    $addressFormat = '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}'
    $backendAddresses = @(docker inspect --format $addressFormat @apiContainers | ForEach-Object { "${_}:8000" })
    if ($LASTEXITCODE -ne 0 -or $backendAddresses.Count -ne $ReplicaCount) {
        throw 'Could not discover the running API replica addresses'
    }

    $hostPort = if ($env:TICKETING_PORT) { $env:TICKETING_PORT } else { '8000' }
    $deadline = [DateTimeOffset]::UtcNow.AddSeconds(25)
    $observed = @()
    $healthyResponses = 0
    $lastProbe = 'No response'
    while ([DateTimeOffset]::UtcNow -lt $deadline) {
        $upstream = ''
        try {
            $reply = Invoke-WebRequest -Uri "http://127.0.0.1:$hostPort/health" -UseBasicParsing `
                -DisableKeepAlive -TimeoutSec 3
            $upstream = ([string]$reply.Headers['X-Ticketing-Upstream'] -split ',' | Select-Object -Last 1).Trim()
            $lastProbe = "HTTP $($reply.StatusCode), upstream $upstream"
        } catch {
            $lastProbe = $_.Exception.Message
        }
        if ($upstream -in $backendAddresses) {
            $healthyResponses++
            if ($upstream -notin $observed) { $observed += $upstream }
            if ($observed.Count -eq $ReplicaCount -and $healthyResponses -ge 2 * $ReplicaCount) {
                return $observed
            }
        } else {
            $observed = @()
            $healthyResponses = 0
        }
        Start-Sleep -Milliseconds 150
    }
    throw "NGINX did not reach all $ReplicaCount current API replicas ($lastProbe)"
}

function Start-BenchmarkStack {
    param([string]$Mode, [int]$ReplicaCount, [switch]$Build)

    $env:RESERVATION_STRATEGY = $Mode
    $composeProfiles = @(if ($Mode -ne 'postgres') { '--profile'; $Mode })
    $idleServices = @(switch ($Mode) {
        'postgres' { 'redis'; 'worker'; 'rabbitmq' }
        'redis' { 'worker'; 'rabbitmq' }
        'queue' { 'redis' }
    })
    docker compose --profile redis --profile queue stop @idleServices
    if ($LASTEXITCODE -ne 0) { throw 'Could not stop inactive strategy services' }

    $buildFlags = @(if ($Build) { '--build' })
    docker compose --progress quiet @composeProfiles up @buildFlags --wait --wait-timeout 120 --scale "api=$ReplicaCount"
    if ($LASTEXITCODE -ne 0) { throw "Could not start $Mode with $ReplicaCount API replicas" }
    # Clear old upstream state after changing the API stack, before measuring any traffic.
    docker compose @composeProfiles restart nginx
    if ($LASTEXITCODE -ne 0) { throw 'Could not refresh NGINX before the benchmark' }
    Wait-BenchmarkBackends -ReplicaCount $ReplicaCount | Out-Null
}

function New-BenchmarkEvent {
    param([string]$Name, [int]$Seats)

    $eventNumber = docker compose exec -T api python -m scripts.benchmark_db seed --name $Name --seats $Seats
    if ($LASTEXITCODE -ne 0 -or $eventNumber -notmatch '^[1-9][0-9]*$') { throw 'Could not create a benchmark event' }
    return [int]$eventNumber
}

function Get-K6DockerArgs {
    param([string]$RunPath, [int]$EventId, [int]$Seats, [int]$VirtualUsers = 20,
        [int]$ArrivalRate = 0, [int]$DurationSeconds = 0, [string]$CrashService = 'api',
        [switch]$AllowUnresolved)

    $k6Environment = @('-e', "EVENT_ID=$EventId", '-e', "SEATS=$Seats", '-e', "VIRTUAL_USERS=$VirtualUsers")
    if ($ArrivalRate -gt 0) {
        $k6Environment += @('-e', 'SCENARIO=fault', '-e', "ARRIVAL_RATE=$ArrivalRate",
            '-e', "DURATION_SECONDS=$DurationSeconds", '-e', "CRASH_SERVICE=$CrashService")
    }
    if ($AllowUnresolved) { $k6Environment += @('-e', 'ALLOW_UNRESOLVED=true') }
    return @('compose', 'run', '--rm', '--no-deps', '-T') + $k6Environment + @(
        'k6', 'run', '--quiet', '--log-format=raw', "--log-output=file=$RunPath/receipts.log",
        "--summary-export=$RunPath/summary.json", "--out=json=$RunPath/metrics.jsonl", '/load/flash_crowd.js'
    )
}

function Read-BenchmarkReceipts {
    param([string]$ReceiptFile)

    Get-Content -LiteralPath $ReceiptFile | ForEach-Object {
        if ($_.StartsWith('receipt ')) { $_.Substring(8) | ConvertFrom-Json }
    }
}
