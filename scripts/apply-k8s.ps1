param(
    [string]$EnvFile = ".env"
)

$ErrorActionPreference = "Stop"


function Read-EnvFile {
    param([string]$Path)

    if (-not (Test-Path $Path)) {
        throw "Environment file not found: $Path"
    }

    $settings = @{}

    foreach ($line in Get-Content $Path) {
        if ($line -match "^\s*([^#=]+)=(.*)$") {
            $settings[$matches[1].Trim()] = $matches[2].Trim()
        }
    }

    return $settings
}


function Get-RequiredSetting {
    param(
        [hashtable]$Settings,
        [string]$Name
    )

    if (
        -not $Settings.ContainsKey($Name) -or
        [string]::IsNullOrWhiteSpace($Settings[$Name])
    ) {
        throw "$Name is required in $EnvFile"
    }

    return $Settings[$Name]
}


function Invoke-Kubectl {
    param([string[]]$Arguments)

    & kubectl @Arguments

    if ($LASTEXITCODE -ne 0) {
        throw "kubectl command failed: kubectl $($Arguments -join ' ')"
    }
}


function Invoke-GeneratedResource {
    param([string[]]$Arguments)

    $yaml = & kubectl @Arguments

    if ($LASTEXITCODE -ne 0) {
        throw "Failed to generate Kubernetes resource"
    }

    $yaml | & kubectl apply -f -

    if ($LASTEXITCODE -ne 0) {
        throw "Failed to apply generated Kubernetes resource"
    }
}


function Wait-ForDatabaseTable {
    param(
        [string]$User,
        [string]$Database,
        [int]$TimeoutSeconds = 120
    )

    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)

    while ((Get-Date) -lt $deadline) {
        $table = & kubectl exec postgres-0 -- psql `
            -U $User `
            -d $Database `
            -At `
            -c "SELECT to_regclass('public.results')" 2>$null

        if (
            $LASTEXITCODE -eq 0 -and
            $table.ToString().Trim() -eq "results"
        ) {
            return
        }

        Start-Sleep -Seconds 2
    }

    throw "Database table 'results' was not created. Check application logs."
}


$settings = Read-EnvFile $EnvFile

$kafkaBootstrap = Get-RequiredSetting $settings "KAFKA_K8S_BOOTSTRAP"
$eventTopic = Get-RequiredSetting $settings "EVENT_TOPIC"
$dlqTopic = Get-RequiredSetting $settings "DLQ_TOPIC"

$databaseUser = Get-RequiredSetting $settings "POSTGRES_USER"
$databaseName = Get-RequiredSetting $settings "POSTGRES_DB"
$password = Get-RequiredSetting $settings "POSTGRES_PASSWORD"

$analyticsReplicas = Get-RequiredSetting $settings "ANALYTICS_REPLICAS"
$fraudReplicas = Get-RequiredSetting $settings "FRAUD_REPLICAS"

$encodedPassword = [Uri]::EscapeDataString($password)
$databaseUrl = (
    "postgresql://{0}:{1}@postgres:5432/{2}" -f
    $databaseUser,
    $encodedPassword,
    $databaseName
)


# Create ConfigMap
Invoke-GeneratedResource @(
    "create", "configmap", "finance-config",
    "--from-literal=KAFKA_BOOTSTRAP=$kafkaBootstrap",
    "--from-literal=EVENT_TOPIC=$eventTopic",
    "--from-literal=DLQ_TOPIC=$dlqTopic",
    "--dry-run=client",
    "-o", "yaml"
)


# Create Secret
Invoke-GeneratedResource @(
    "create", "secret", "generic", "finance-db",
    "--from-literal=DATABASE_URL=$databaseUrl",
    "--from-literal=POSTGRES_PASSWORD=$password",
    "--dry-run=client",
    "-o", "yaml"
)


# Deploy Kafka and PostgreSQL
Invoke-Kubectl @(
    "apply",
    "-f", "k8s/kafka.yaml",
    "-f", "k8s/postgres.yaml"
)

Invoke-Kubectl @(
    "rollout", "status",
    "statefulset/kafka",
    "--timeout=900s"
)

Invoke-Kubectl @(
    "rollout", "status",
    "statefulset/postgres",
    "--timeout=900s"
)


# Recreate the topic initialization Job
Invoke-Kubectl @(
    "delete", "job", "topics",
    "--ignore-not-found",
    "--wait=true"
)

Invoke-Kubectl @(
    "apply",
    "-f", "k8s/apps.yaml"
)

Invoke-Kubectl @(
    "wait",
    "--for=condition=complete",
    "job/topics",
    "--timeout=300s"
)


# Set application replicas
Invoke-Kubectl @(
    "scale",
    "deployment", "analytics",
    "--replicas=$analyticsReplicas"
)

Invoke-Kubectl @(
    "scale",
    "deployment", "fraud",
    "--replicas=$fraudReplicas"
)


# Restart applications with the latest configuration
Invoke-Kubectl @(
    "rollout", "restart",
    "deployment/analytics",
    "deployment/fraud",
    "deployment/producer"
)


# Wait for application deployments
foreach ($deployment in @("analytics", "fraud", "producer")) {
    Invoke-Kubectl @(
        "rollout", "status",
        "deployment/$deployment",
        "--timeout=300s"
    )
}


# Verify database initialization
Wait-ForDatabaseTable `
    -User $databaseUser `
    -Database $databaseName

Write-Host "Deployment completed successfully."