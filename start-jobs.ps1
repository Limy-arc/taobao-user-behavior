# ============================================================
# 恢复 Flink 作业
# 背景：Flink 作业不持久化，容器重启后 3 个流作业会丢失，用本脚本一次性重新提交。
# 用法：
#   powershell -ExecutionPolicy Bypass -File .\start-jobs.ps1
#   powershell -ExecutionPolicy Bypass -File .\start-jobs.ps1 -Force   # 已有作业时也强制重提
# ============================================================

param(
    [switch]$Force
)

# 用 Continue：wsl.exe 会往 stderr 打 localhost 转发警告，Stop 模式下会被当成致命错误
$ErrorActionPreference = 'Continue'
$sqlFile = Join-Path $PSScriptRoot 'flink-user_behavior-local.sql'
$flinkApi = 'http://localhost:8081'

if (-not (Test-Path $sqlFile)) {
    Write-Host "找不到 SQL 文件: $sqlFile" -ForegroundColor Red
    exit 1
}

# 1. 检查依赖容器
$names = (& wsl.exe -d Ubuntu-22.04 -- docker ps --format '{{.Names}}' 2>$null) -join "`n"
foreach ($c in @('tb-zookeeper', 'tb-kafka', 'tb-mysql', 'tb-elasticsearch', 'tb-jobmanager', 'tb-taskmanager')) {
    if ($names -notmatch [regex]::Escape($c)) {
        Write-Host "容器 $c 未运行，请先在项目目录执行: docker compose up -d" -ForegroundColor Red
        exit 1
    }
}
Write-Host "容器检查通过"

# 2. 已有作业在跑时不重复提交（会重复消费 Kafka 产生重复数据）
try {
    $overview = Invoke-RestMethod "$flinkApi/jobs/overview" -TimeoutSec 10
} catch {
    Write-Host "无法访问 Flink REST API ($flinkApi)，请确认 tb-jobmanager 已启动" -ForegroundColor Red
    exit 1
}
$running = @($overview.jobs | Where-Object { $_.state -eq 'RUNNING' })
if ($running.Count -gt 0 -and -not $Force) {
    Write-Host "已有 $($running.Count) 个作业在 RUNNING，未重复提交：" -ForegroundColor Yellow
    $running | ForEach-Object { Write-Host ("  {0}  {1}" -f $_.jid.Substring(0, 8), $_.name) }
    Write-Host "如需强制重提请加 -Force；重跑前建议先删除 ES 索引，避免 upsert 不去重导致数据堆积" -ForegroundColor Yellow
    exit 0
}

# 3. 提交 SQL。sql-client 会把 -- 注释行和空行当成非法语句，所以先过滤
$sql = (Get-Content -Encoding UTF8 $sqlFile) | Where-Object { $_ -notmatch '^\s*--' -and $_.Trim() -ne '' }
$sql -join "`n" | & wsl.exe -d Ubuntu-22.04 -- docker exec -i tb-jobmanager ./bin/sql-client.sh embedded

# 4. 校验提交结果
Start-Sleep -Seconds 8
$overview = Invoke-RestMethod "$flinkApi/jobs/overview" -TimeoutSec 10
$running = @($overview.jobs | Where-Object { $_.state -eq 'RUNNING' })
Write-Host "当前 RUNNING 作业数: $($running.Count)"
$running | ForEach-Object { Write-Host ("  {0}  {1}" -f $_.jid.Substring(0, 8), $_.name) }
if ($running.Count -lt 3) {
    Write-Host "作业数少于 3 个，请检查 Flink Web UI: $flinkApi" -ForegroundColor Red
    exit 1
}
Write-Host "完成。看板: http://localhost:5601/app/kibana#/dashboard/tb_realtime_dashboard" -ForegroundColor Green
