param([ValidateSet('setup','workload','scheduling','quota','collect','all')][string]$Stage = 'all')
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$manifest = Join-Path $PSScriptRoot 'manifests'
$logs = Join-Path $PSScriptRoot 'logs'
New-Item -ItemType Directory -Force -Path $logs | Out-Null

function Invoke-Checked([string[]]$Command) {
    & $Command[0] $Command[1..($Command.Length-1)]
    if ($LASTEXITCODE -ne 0) { throw "Command failed: $($Command -join ' ')" }
}
function Save-Command([string]$Name, [string[]]$Command) {
    & $Command[0] $Command[1..($Command.Length-1)] 2>&1 |
        Out-File -Encoding utf8 (Join-Path $logs $Name)
}
function Wait-Job([string]$Name, [int]$Minutes = 90) {
    & kubectl -n hw-k8s wait "job/$Name" --for=condition=complete "--timeout=$($Minutes)m" 2>&1 |
        Out-File -Encoding utf8 (Join-Path $logs "$Name-wait.log")
    Save-Command "$Name-pods.json" @('kubectl','-n','hw-k8s','get','pods','-l',"job-name=$Name",'-o','json')
    Save-Command "$Name-logs.txt" @('kubectl','-n','hw-k8s','logs','-l',"job-name=$Name",'--all-containers=true','--prefix=true','--max-log-requests=10','--tail=-1')
    if ($LASTEXITCODE -ne 0) { throw "Job $Name failed; inspect $logs" }
    $state = Get-Content -Raw -Encoding utf8 (Join-Path $logs "$Name-pods.json") | ConvertFrom-Json
    if (-not $state.items -or @($state.items | Where-Object { $_.status.phase -eq 'Succeeded' }).Count -ne $state.items.Count) {
        throw "Job $Name did not complete successfully; inspect pod JSON"
    }
}

if ($Stage -in @('setup','all')) {
    Invoke-Checked @('docker','info','--format','{{.ServerVersion}}')
    if ((& kubectl config current-context) -ne 'docker-desktop') {
        throw 'Enable Docker Desktop Kubernetes with kubeadm, then select docker-desktop context.'
    }
    Invoke-Checked @('kubectl','get','nodes')
    Invoke-Checked @('docker','build','-f','kubernetes-lab/Dockerfile','-t','hh-k8s:local','.')
    Invoke-Checked @('kubectl','apply','-f',(Join-Path $manifest '00-namespace.yaml'))
    # Read credentials from the user's HW2 container without printing or persisting them.
    $old = (& docker inspect rustfs-lab2 | ConvertFrom-Json)[0]
    if (-not $old) { throw 'Original RustFS container rustfs-lab2 is missing' }
    if (-not $old.State.Running) { Invoke-Checked @('docker','start','rustfs-lab2') }
    $pairs = @{}
    foreach ($name in @('RUSTFS_ACCESS_KEY','RUSTFS_SECRET_KEY')) {
        $entry = $old.Config.Env | Where-Object { $_.StartsWith("$name=") } | Select-Object -First 1
        if (-not $entry) { throw "The old container has no $name" }
        $pairs[$name] = $entry.Substring($name.Length + 1)
    }
    # kubectl --from-literal arguments stay within this PowerShell process; no secret file is made.
    & kubectl -n hw-k8s create secret generic rustfs-keys `
        "--from-literal=RUSTFS_ACCESS_KEY=$($pairs.RUSTFS_ACCESS_KEY)" `
        "--from-literal=RUSTFS_SECRET_KEY=$($pairs.RUSTFS_SECRET_KEY)" `
        --dry-run=client -o yaml | kubectl apply -f - | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Could not create the Kubernetes Secret' }
    $pairs.Clear()
    Invoke-Checked @('kubectl','apply','-f',(Join-Path $manifest '01-rustfs.yaml'))
    Invoke-Checked @('kubectl','-n','hw-k8s','rollout','status','deployment/rustfs','--timeout=300s')
    Save-Command 'cluster-nodes.txt' @('kubectl','get','nodes','-o','wide')
    Save-Command 'rustfs-pvc.txt' @('kubectl','-n','hw-k8s','get','pvc')
}

if ($Stage -in @('workload','all')) {
    foreach ($name in @('copy-source','split-source','pairs-map','pairs-reduce','pairs-oom','pairs-baseline','pairs-adjusted')) {
        & kubectl -n hw-k8s delete "job/$name" --ignore-not-found --wait=true | Out-Null
    }
    $jobs = (Get-Content -Raw -Encoding utf8 (Join-Path $manifest '02-jobs.yaml')) -split '(?m)^---\s*$'
    foreach ($name in @('copy-source','split-source','pairs-map','pairs-reduce')) {
        $yaml = $jobs | Where-Object { $_ -match "(?m)^  name: $name\s*$" } | Select-Object -First 1
        if (-not $yaml) { throw "No manifest for $name" }
        $path = Join-Path $logs "$name.yaml"
        Set-Content -Encoding utf8 -LiteralPath $path -Value $yaml
        Invoke-Checked @('kubectl','apply','-f',$path)
        Wait-Job $name
    }
    $oom = Get-Content -Raw -Encoding utf8 (Join-Path $manifest '03-single.yaml')
    $oomPath = Join-Path $logs 'pairs-oom.yaml'
    Set-Content -Encoding utf8 -LiteralPath $oomPath -Value $oom
    Invoke-Checked @('kubectl','apply','-f',$oomPath)
    & kubectl -n hw-k8s wait job/pairs-oom --for=condition=failed --timeout=600s 2>&1 |
        Out-File -Encoding utf8 (Join-Path $logs 'pairs-oom-wait.log')
    Save-Command 'pairs-oom-pods.json' @('kubectl','-n','hw-k8s','get','pods','-l','job-name=pairs-oom','-o','json')
    Save-Command 'pairs-oom-describe.txt' @('kubectl','-n','hw-k8s','describe','job/pairs-oom')
    $oomState = Get-Content -Raw -Encoding utf8 (Join-Path $logs 'pairs-oom-pods.json') | ConvertFrom-Json
    $reasons = @($oomState.items | ForEach-Object { $_.status.containerStatuses.state.terminated.reason })
    if ('OOMKilled' -notin $reasons) { throw "Expected OOMKilled, got: $reasons" }

    $baseline = $oom.Replace('name: pairs-oom','name: pairs-baseline').Replace('memory: "64Mi"','memory: "256Mi"').Replace('memory: "96Mi"','memory: "512Mi"')
    $baselinePath = Join-Path $logs 'pairs-baseline.yaml'
    Set-Content -Encoding utf8 -LiteralPath $baselinePath -Value $baseline
    Invoke-Checked @('kubectl','apply','-f',$baselinePath)
    Wait-Job 'pairs-baseline'
    $log = Get-Content -Raw -Encoding utf8 (Join-Path $logs 'pairs-baseline-logs.txt')
    $match = [regex]::Match($log, 'CGROUP_MEMORY_PEAK_MIB=(\d+(?:\.\d+)?)')
    if (-not $match.Success) { throw 'No cgroup memory peak in baseline logs' }
    $peakMi = [double]::Parse($match.Groups[1].Value, [cultureinfo]::InvariantCulture)
    $limitMi = [int]([math]::Ceiling(($peakMi * 1.25 + 64) / 64) * 64)
    "MEASURED_PEAK_MIB=$peakMi`nADJUSTED_LIMIT_MIB=$limitMi`nFORMULA=ceil_to_64Mi(1.25*peak+64Mi)" |
        Set-Content -Encoding utf8 (Join-Path $logs 'memory-selection.txt')
    $adjusted = $baseline.Replace('name: pairs-baseline','name: pairs-adjusted').Replace('512Mi',"${limitMi}Mi")
    $adjustedPath = Join-Path $logs 'pairs-adjusted.yaml'
    Set-Content -Encoding utf8 -LiteralPath $adjustedPath -Value $adjusted
    Invoke-Checked @('kubectl','apply','-f',$adjustedPath)
    Wait-Job 'pairs-adjusted'
}

if ($Stage -in @('scheduling','all')) {
    Invoke-Checked @('kubectl','apply','-f',(Join-Path $manifest '00-namespace.yaml'))
    $doc = (Get-Content -Raw -Encoding utf8 (Join-Path $manifest '04-scheduling.yaml')) -split '(?m)^---\s*$'
    $classes = ($doc | Select-Object -First 2) -join "`n---`n"
    $classPath = Join-Path $logs 'priority-classes.yaml'
    Set-Content -Encoding utf8 -LiteralPath $classPath -Value $classes
    Invoke-Checked @('kubectl','apply','-f',$classPath)
    foreach ($name in @('cpu-holder','cpu-waiter','cpu-preemptor')) {
        & kubectl -n hw-k8s delete "pod/$name" --ignore-not-found --wait=true | Out-Null
    }
    $nodes = & kubectl get nodes -o json | ConvertFrom-Json
    if ($nodes.items.Count -ne 1) { throw 'The scheduling demonstration expects one kubeadm node' }
    $node = $nodes.items[0]
    $alloc = [string]$node.status.allocatable.cpu
    $allocM = if ($alloc.EndsWith('m')) { [int]$alloc.TrimEnd('m') } else { [int]$alloc * 1000 }
    $pods = & kubectl get pods -A -o json | ConvertFrom-Json
    $usedM = 0
    foreach ($pod in $pods.items) {
        if ($pod.spec.nodeName -ne $node.metadata.name -or $pod.status.phase -in @('Succeeded','Failed')) { continue }
        foreach ($container in $pod.spec.containers) {
            $cpu = [string]$container.resources.requests.cpu
            if ($cpu) { $usedM += if ($cpu.EndsWith('m')) { [int]$cpu.TrimEnd('m') } else { [int]([double]$cpu * 1000) } }
        }
    }
    $requestM = [int]([math]::Floor((($allocM - $usedM) * 0.60) / 10) * 10)
    if ($requestM -lt 200) { throw "Insufficient unreserved CPU for scheduling test: $($allocM - $usedM)m" }
    "ALLOCATABLE_CPU_M=$allocM`nALLOCATED_CPU_M=$usedM`nTEST_REQUEST_CPU_M=$requestM" |
        Set-Content -Encoding utf8 (Join-Path $logs 'cpu-capacity.txt')
    foreach ($name in @('cpu-holder','cpu-waiter','cpu-preemptor')) {
        $yaml = ($doc | Where-Object { $_ -match "(?m)^  name: $name\s*$" } | Select-Object -First 1).Replace('SCHED_CPU',"${requestM}m")
        $path = Join-Path $logs "$name.yaml"
        Set-Content -Encoding utf8 -LiteralPath $path -Value $yaml
        Invoke-Checked @('kubectl','apply','-f',$path)
        if ($name -eq 'cpu-holder') {
            Invoke-Checked @('kubectl','-n','hw-k8s','wait','pod/cpu-holder','--for=condition=Ready','--timeout=180s')
        }
        if ($name -eq 'cpu-waiter') {
            Start-Sleep -Seconds 15
            Save-Command 'cpu-pending.txt' @('kubectl','-n','hw-k8s','describe','pod/cpu-waiter')
        }
    }
    Start-Sleep -Seconds 20
    Save-Command 'cpu-preemption-pods.json' @('kubectl','-n','hw-k8s','get','pods','-o','json')
    Save-Command 'cpu-preemption-events.txt' @('kubectl','-n','hw-k8s','get','events','--sort-by=.lastTimestamp')
}

if ($Stage -in @('scheduling','quota','all')) {
    $quota = (Get-Content -Raw -Encoding utf8 (Join-Path $manifest '05-quota.yaml')) -split '(?m)^---\s*$'
    foreach ($name in @('quota-first','quota-second')) {
        & kubectl -n hw-quota delete "pod/$name" --ignore-not-found --wait=true | Out-Null
    }
    $first = Join-Path $logs 'quota-first.yaml'
    $second = Join-Path $logs 'quota-second.yaml'
    Set-Content -Encoding utf8 -LiteralPath $first -Value $quota[0]
    Set-Content -Encoding utf8 -LiteralPath $second -Value $quota[1]
    Invoke-Checked @('kubectl','apply','-f',$first)
    $previousPreference = $ErrorActionPreference
    try {
        # PowerShell 5 turns native stderr into a terminating ErrorRecord under Stop.
        # This particular rejection is the expected result of the experiment.
        $ErrorActionPreference = 'Continue'
        & kubectl apply -f $second 2>&1 | ForEach-Object { $_.ToString() } |
            Out-File -Encoding utf8 (Join-Path $logs 'quota-rejection.txt')
        $quotaExit = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $previousPreference
    }
    if ($quotaExit -eq 0) { throw 'Expected ResourceQuota rejection for quota-second' }
    Save-Command 'quota-status.txt' @('kubectl','-n','hw-quota','describe','resourcequota/compute-budget')
}

if ($Stage -eq 'collect') {
    foreach ($name in @('copy-source','split-source','pairs-map','pairs-reduce','pairs-baseline','pairs-adjusted')) {
        Save-Command "$name-logs.txt" @('kubectl','-n','hw-k8s','logs','-l',"job-name=$name",'--all-containers=true','--prefix=true','--max-log-requests=10','--tail=-1')
        if ($LASTEXITCODE -ne 0) { throw "Cannot collect logs for $name" }
        Write-Host "Collected: $name"
    }
}
