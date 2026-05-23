python infra/create_infra.py

Start-Process powershell -ArgumentList "python dashboard.py"

Start-Sleep -Seconds 5

python producer.py

#Start-Sleep -Seconds 20

#python infra/destroy_infra.py