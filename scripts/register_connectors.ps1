$ConnectUrl = "http://localhost:8083"
$ConnectorFile = ".\connectors\debezium-postgres-connector.json"
$ConnectorName = "cryptosentinel-postgres-cdc"

Write-Host "Vérification de Kafka Connect ($ConnectUrl)..." -ForegroundColor Cyan
try {
    Invoke-RestMethod -Uri "$ConnectUrl/" -Method Get | Out-Null
} catch {
    Write-Error "Kafka Connect ne répond pas sur $ConnectUrl. Vérifie 'docker logs cs-kafka-connect'."
    exit 1
}

# Supprimer l'ancien connecteur s'il existe déjà (pour relance propre)
try {
    Invoke-RestMethod -Uri "$ConnectUrl/connectors/$ConnectorName" -Method Delete | Out-Null
    Write-Host "Ancien connecteur '$ConnectorName' supprimé." -ForegroundColor Yellow
    Start-Sleep -Seconds 2
} catch {
    # N'existait pas encore : normal
}

Write-Host "Enregistrement du connecteur Debezium '$ConnectorName'..." -ForegroundColor Cyan
$Body = Get-Content -Path $ConnectorFile -Raw
Invoke-RestMethod -Uri "$ConnectUrl/connectors" -Method Post -ContentType "application/json" -Body $Body | Out-Null

Start-Sleep -Seconds 3
$Status = Invoke-RestMethod -Uri "$ConnectUrl/connectors/$ConnectorName/status" -Method Get
Write-Host "Statut du connecteur :" -ForegroundColor Green
$Status | ConvertTo-Json -Depth 5