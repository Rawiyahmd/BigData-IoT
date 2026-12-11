param(
    [switch]$RefreshML
)

$ErrorActionPreference = "Stop"

$StorageDir = Join-Path $HOME "Desktop\medical-monitoring"
$SparkDir = Join-Path $HOME "Desktop\medical-ml-alerts"
$EnvFile = Join-Path $StorageDir ".env"

function Run-SparkJob {
    param(
        [string]$Name,
        [string]$ProjectDir,
        [string]$Script,
        [string]$Config,
        [string[]]$ExtraArgs = @()
    )

    Write-Host ""
    Write-Host "STARTING: $Name" -ForegroundColor Cyan

    $Timer = [System.Diagnostics.Stopwatch]::StartNew()

    $DockerArgs = @(
        "run", "--rm", "--pull", "never",
        "--name", $Name,
        "--network", "medical-monitoring_default",
        "-v", "${ProjectDir}:/opt/project",
        "-v", "medical-spark-ivy-cache:/ivy:ro",
        "--env-file", $EnvFile
    )

    $DockerArgs += $ExtraArgs

    $DockerArgs += @(
        "--entrypoint", "/bin/bash",
        "medical-spark-hudi:1.1",
        "-c",
        ('JARS=$(ls /ivy/jars/*.jar | paste -sd, -); /opt/spark/bin/spark-submit --properties-file ' + $Config + ' --master local[2] --jars "$JARS" ' + $Script)
    )

    & docker @DockerArgs

    if ($LASTEXITCODE -ne 0) {
        throw "Pipeline stopped: $Name failed."
    }

    $Timer.Stop()

    Write-Host "COMPLETED: $Name" -ForegroundColor Green
    Write-Host "Duration: $($Timer.Elapsed)"
}

$StorageConfig = "/opt/project/spark/spark-offline.conf"
$SparkConfig = "/opt/project/spark-kafka-only.conf"

Run-SparkJob `
    -Name "pipeline-bronze" `
    -ProjectDir $StorageDir `
    -Script "/opt/project/scripts/kafka_to_hudi_v2.py" `
    -Config $StorageConfig `
    -ExtraArgs @(
        "-v", "$StorageDir/checkpoints:/opt/spark/checkpoints"
    )

Run-SparkJob `
    -Name "pipeline-silver" `
    -ProjectDir $StorageDir `
    -Script "/opt/project/scripts/bronze_to_silver_v2.py" `
    -Config $StorageConfig

Run-SparkJob `
    -Name "pipeline-alerts" `
    -ProjectDir $SparkDir `
    -Script "/opt/project/src/spark/medical_alerts.py" `
    -Config $SparkConfig `
    -ExtraArgs @(
        "-e", "KAFKA_TOPIC=medical_sensors",
        "-e", "STREAM_MODE=test",
        "-e", "ALERT_OUTPUT_PATH=s3a://gold/medical_alerts_v2",
        "-e", "ALERT_CHECKPOINT_PATH=/opt/project/data/checkpoints/medical_alerts_production_v2"
    )

Run-SparkJob `
    -Name "pipeline-streaming" `
    -ProjectDir $SparkDir `
    -Script "/opt/project/src/spark/medical_streaming_v2.py" `
    -Config $SparkConfig `
    -ExtraArgs @(
        "-e", "KAFKA_TOPIC=medical_sensors",
        "-e", "STREAM_MODE=test"
    )

if ($RefreshML) {

    Run-SparkJob `
        -Name "pipeline-ml" `
        -ProjectDir $SparkDir `
        -Script "/opt/project/src/spark/medical_ml_evaluation.py" `
        -Config "/opt/project/spark-offline.conf" `
        -ExtraArgs @(
            "-v", "$StorageDir/spark/spark-offline.conf:/opt/project/spark-offline.conf:ro"
        )

    Run-SparkJob `
        -Name "pipeline-validation" `
        -ProjectDir $SparkDir `
        -Script "/opt/project/src/spark/verify_ml_gold.py" `
        -Config $SparkConfig
}

Write-Host ""
Write-Host "PIPELINE COMPLETED SUCCESSFULLY" -ForegroundColor Green
