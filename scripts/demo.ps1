# Live demo runner (Windows PowerShell). Pauses between steps so you can talk.
#   powershell -ExecutionPolicy Bypass -File scripts\demo.ps1            # full demo
#   powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -NoPause   # rehearsal, no pauses
param([switch]$NoPause)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
$Py = Join-Path $Root ".venv\Scripts\python.exe"

function Step([string]$Title, [string]$Say) {
    Write-Host ""
    Write-Host ("=" * 78) -ForegroundColor DarkGray
    Write-Host "  $Title" -ForegroundColor Cyan
    if ($Say) { Write-Host "  say: $Say" -ForegroundColor DarkYellow }
    Write-Host ("=" * 78) -ForegroundColor DarkGray
    if (-not $NoPause) { Read-Host "  [enter] to run" | Out-Null }
}
function EL { & $Py -m eventlog.cli.main @args; if ($LASTEXITCODE -ne 0) { throw "eventlog $args failed" } }

Step "1. Start the cluster: 3 Raft controllers + 3 brokers (separate OS processes)" `
     "Every node is its own process; killing one is a real crash."
EL dev up --clean

Step "2. Create a topic: 4 partitions, replication factor 3" `
     "Each partition gets a leader and two followers, spread round-robin."
EL topic create orders --partitions 4 --rf 3

Step "3. Produce 2000 keyed records (acks = majority)" `
     "A send is acknowledged only once 2 of 3 replicas stored it. Same key -> same partition."
EL produce orders --count 2000 --key-space 10

Step "4. Inspect: Raft roles, leaders, epochs, per-replica LEO and HW" `
     "HW = highest offset on a majority. Consumers can never read beyond it."
EL cluster status

Step "5. DEMO 1 - kill a partition leader in the middle of writes" `
     "Detection 3 s, then fence -> pick most up-to-date -> commit. Verifier checks every acked record."
EL demo leader-failure

Step "6. DEMO 2 - a consumer crashes after committing; its replacement resumes" `
     "Commit after processing = at-least-once. Only uncommitted records repeat."
EL demo consumer-restart

Step "7. DEMO 3 - rebalancing while data flows" `
     "Each generation is a Raft entry; a zombie commit from an old generation is rejected."
EL demo rebalance

Step "7b. PHASE 2 - double failure: a follower restarts, then the leader dies" `
     "Leader-epoch truncation (KIP-101): the restarted follower cuts only its divergent tail, never committed data."
EL demo double-failure

Step "8. Bonus - kill the Raft leader of the ownership service, keep producing" `
     "Raft elects a new controller in under a second; brokers' 2 s leases survive it."
EL chaos kill-controller-leader
EL produce orders --count 500
EL cluster status

Step "9. Clean up" ""
EL dev down
Write-Host "`nDemo complete." -ForegroundColor Green
