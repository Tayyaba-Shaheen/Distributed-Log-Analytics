# Running Workers on a Second Laptop

## 1. Overview

The project supports running worker processes on a second physical laptop while Kafka and PostgreSQL remain on the main laptop.

The remote worker communicates with the Kafka broker through the main laptop's Tailscale network address.

The worker laptop does not require Docker, Kafka, or PostgreSQL.

## 2. Requirements

### Main Laptop

- Windows and Python 3.12 virtual environment
- Docker Desktop
- Running Kafka and PostgreSQL containers
- Tailscale installed and connected
- Project repository

### Worker Laptop

- Windows
- Python 3.12
- Git
- Tailscale
- Internet access for initial setup

## 3. Network Setup

Install Tailscale on both laptops and sign in using the same authorized Tailscale network.

On each laptop, run:

```powershell
tailscale status
```

Confirm that both devices appear as connected peers.

On the main laptop, obtain its Tailscale IPv4 address:

```powershell
tailscale ip -4
```

Use this address as `MAIN_TS_IP` in the following instructions.

## 4. Main Laptop Configuration

1. Open the project directory.
2. Ensure Tailscale is running.
3. Configure `KAFKA_TAILSCALE_IP` in the local `.env` file using the main laptop's Tailscale address.
4. Start or recreate Kafka:

```powershell
docker compose up -d --force-recreate kafka
```

5. Check the container status:

```powershell
docker compose ps
```

6. Verify that Kafka's external listener is bound to the intended Tailscale address:

```powershell
Get-NetTCPConnection -LocalPort 9094 -State Listen |
    Select-Object LocalAddress, LocalPort
```

The listener should use the configured Tailscale address rather than `0.0.0.0`.

## 5. Worker Laptop Installation

Open PowerShell on the second laptop.

Install Python 3.12 and Git if they are not already installed.

Clone the repository:

```powershell
git clone https://github.com/Tayyaba-Shaheen/Distributed-Log-Analytics.git
cd Distributed-Log-Analytics
```

Create and activate a virtual environment:

```powershell
py -3.12 -m venv .venv
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
```

Install worker dependencies:

```powershell
pip install -r requirements-worker.txt
```

Configure the remote Kafka connection in the worker laptop's `.env` file.

The following command safely updates the Kafka address while preserving other existing environment variables:

```powershell
if (Test-Path .env) {
    if (Select-String -Path .env -Pattern '^KAFKA_BOOTSTRAP_SERVERS=' -Quiet) {
        (Get-Content .env) -replace '^KAFKA_BOOTSTRAP_SERVERS=.*$', 'KAFKA_BOOTSTRAP_SERVERS=MAIN_TS_IP:9094' | Set-Content -Encoding ascii .env
    } else {
        Add-Content -Encoding ascii .env 'KAFKA_BOOTSTRAP_SERVERS=MAIN_TS_IP:9094'
    }
} else {
    Set-Content -Encoding ascii .env 'KAFKA_BOOTSTRAP_SERVERS=MAIN_TS_IP:9094'
}
```

Replace `MAIN_TS_IP` with the actual Tailscale IPv4 address of the main laptop.

## 6. Test the Connection

On the worker laptop:

```powershell
Test-NetConnection -ComputerName MAIN_TS_IP -Port 9094
```

Replace `MAIN_TS_IP` with the actual address.

The connection should report:

```text
TcpTestSucceeded : True
```

Then run the project's Kafka smoke test:

```powershell
python -m scripts.kafka_smoke_test
```

The test should complete successfully before starting a remote worker.

## 7. Start a Remote Worker

Start a worker process on the second laptop:

```powershell
python -m worker.log_worker --worker-id laptop2-worker-1 --cpu-work 2000
```

Use a unique worker ID so it does not conflict with another worker.

On the main laptop, monitor the consumer group:

```powershell
python -m scripts.group_status --watch 2
```

The remote worker should appear as a member of the shared Kafka consumer group.

Press `Ctrl+C` in the worker terminal to stop it.

## 8. Troubleshooting

| Problem | Possible cause |
|---|---|
| TCP connection fails | Tailscale is disconnected, the address is incorrect, or port 9094 is unavailable. |
| Kafka connection uses port 9092 | The worker's `.env` file has the wrong bootstrap address. |
| Docker cannot bind the external listener | Tailscale is not running or the configured address is incorrect. |
| Remote worker does not appear | Check its terminal logs and the Kafka consumer group status. |
| Slow remote processing | Network conditions or shared laptop resources may be limiting performance. |

## 9. University Demonstration Checklist

Before the demonstration:

1. Connect both laptops to the university network.
2. Confirm that both Tailscale devices are online.
3. Test connectivity between the laptops.
4. Start Docker and verify that Kafka and PostgreSQL are healthy.
5. Test the remote Kafka connection on the worker laptop.
6. Start a remote worker and verify its consumer group membership.
7. Confirm that the dashboard displays the worker.

If the university network prevents remote connectivity, use local workers and present previously recorded multi-machine experiment evidence.

## 10. Deployment Limitation

The second laptop provides additional worker-processing capacity, but the central Kafka broker, PostgreSQL database, aggregator, and dashboard remain on the main laptop.

Consequently, the main laptop remains a single point of failure.