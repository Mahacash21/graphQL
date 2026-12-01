# End-to-end smoke test for the GraphQL + Kafka + Redis project.
# Run from the project folder:
#   powershell -ExecutionPolicy Bypass -File .\smoke-test.ps1

$ErrorActionPreference = "Stop"
$Api = "http://localhost:8000/graphql"
$script:Failures = 0

function Gql([string]$Query) {
    $body = @{ query = $Query } | ConvertTo-Json -Compress
    $resp = Invoke-RestMethod -Uri $Api -Method Post -ContentType "application/json" -Body $body
    if ($resp.errors) { throw "GraphQL error: $($resp.errors | ConvertTo-Json -Compress)" }
    return $resp.data
}

function Pass([string]$Msg) { Write-Host "  PASS  $Msg" -ForegroundColor Green }
function Fail([string]$Msg) { Write-Host "  FAIL  $Msg" -ForegroundColor Red; $script:Failures++ }

# Polls a condition until it is true or the timeout passes (for the async write path).
function WaitFor([scriptblock]$Condition, [int]$TimeoutSec = 30) {
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        if (& $Condition) { return $true }
        Start-Sleep -Milliseconds 500
    }
    return $false
}

Write-Host "`n[1/6] Waiting for the API to be healthy..." -ForegroundColor Cyan
$healthy = WaitFor {
    try { (Invoke-RestMethod http://localhost:8000/health).status -eq "ok" } catch { $false }
} 120
if ($healthy) { Pass "API /health is ok" } else { Fail "API never became healthy"; exit 1 }

Write-Host "`n[2/6] Read path: first query (expect postgres or cache)" -ForegroundColor Cyan
$r1 = (Gql "{ tasks { source elapsedMs items { id title status } } }").tasks
Pass "Got $($r1.items.Count) task(s) from '$($r1.source)' in $($r1.elapsedMs) ms"

Write-Host "`n[3/6] Read path: second query (expect redis-cache)" -ForegroundColor Cyan
$r2 = (Gql "{ tasks { source elapsedMs items { id } } }").tasks
if ($r2.source -eq "redis-cache") { Pass "Cache hit in $($r2.elapsedMs) ms" }
else { Fail "Expected redis-cache, got '$($r2.source)'" }

Write-Host "`n[4/6] Write path: createTask -> Kafka -> consumer -> Postgres" -ForegroundColor Cyan
$title = "Smoke test $(Get-Date -Format 'HH:mm:ss')"
$ack = (Gql "mutation { createTask(title: `"$title`", description: `"from smoke-test.ps1`") { accepted taskId } }").createTask
$id = $ack.taskId
if ($ack.accepted) { Pass "Mutation accepted, taskId $id" } else { Fail "Mutation not accepted" }

$created = WaitFor { (Gql "{ task(id: `"$id`") { item { id } } }").task.item -ne $null }
if ($created) { Pass "Task appeared in Postgres after event processing" }
else { Fail "Task never appeared - check: docker compose logs consumer" }

Write-Host "`n[5/6] Update + cache invalidation" -ForegroundColor Cyan
# Prime the list cache so we can prove the consumer invalidates it.
Gql "{ tasks { items { id } } }" | Out-Null
Gql "mutation { updateTaskStatus(id: `"$id`", status: DONE) { accepted } }" | Out-Null
$updated = WaitFor { (Gql "{ task(id: `"$id`") { item { status } } }").task.item.status -eq "DONE" }
if ($updated) { Pass "Status is DONE (stale cache was invalidated)" }
else { Fail "Status never changed to DONE" }

$listAfter = (Gql "{ tasks(status: DONE) { items { id } } }").tasks.items.id
if ($listAfter -contains $id) { Pass "Task shows up in filtered list tasks(status: DONE)" }
else { Fail "Task missing from DONE list" }

Write-Host "`n[6/6] Delete" -ForegroundColor Cyan
Gql "mutation { deleteTask(id: `"$id`") { accepted } }" | Out-Null
$deleted = WaitFor { (Gql "{ task(id: `"$id`") { item { id } } }").task.item -eq $null }
if ($deleted) { Pass "Task deleted" } else { Fail "Task still exists after delete" }

Write-Host ""
if ($script:Failures -eq 0) {
    Write-Host "ALL CHECKS PASSED - GraphQL, Redis, Kafka, consumer and Postgres are all working." -ForegroundColor Green
} else {
    Write-Host "$script:Failures CHECK(S) FAILED - run: docker compose logs api consumer" -ForegroundColor Red
    exit 1
}
