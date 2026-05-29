Write-Host "Probando API KafkaMed..."
Invoke-RestMethod http://localhost:5000/
Invoke-RestMethod http://localhost:5000/stats
Invoke-RestMethod http://localhost:5000/risk-summary
