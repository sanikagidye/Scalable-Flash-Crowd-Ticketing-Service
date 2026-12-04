param(
    [ValidateSet('postgres', 'redis', 'queue')]
    [string]$Strategy = 'postgres',
    [ValidateRange(10, 100)]
    [int]$ArrivalRate = 50,
    [ValidateRange(25, 90)]
    [int]$DurationSeconds = 30
)

& (Join-Path $PSScriptRoot 'run-crash.ps1') -CrashService api -Strategy $Strategy `
    -ArrivalRate $ArrivalRate -DurationSeconds $DurationSeconds
