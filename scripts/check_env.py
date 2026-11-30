import os
import sys
import psutil

from common.config import load_kafka_settings, get_worker_id


def main():
    print("\n===== PROJECT ENVIRONMENT CHECK =====\n")

    # Python version
    print(f"Python version: {sys.version.split()[0]}")
    if sys.version_info[:2] == (3, 12):
        print("[OK] Python 3.12")
    else:
        print("[WARNING] Project requires Python 3.12")

    # Virtual environment
    if sys.prefix != sys.base_prefix:
        print("[OK] Virtual environment is active")
    else:
        print("[WARNING] Virtual environment is not active")

    # Required libraries
    for package in ("dotenv", "psutil", "pytest", "confluent_kafka"):
        try:
            __import__(package)
            print(f"[OK] {package} installed")
        except ImportError:
            print(f"[ERROR] {package} is missing")

    # Environment file
    if os.path.exists(".env"):
        print("[OK] .env file found")
    else:
        print("[WARNING] .env file not found")

    # Kafka configuration
    settings = load_kafka_settings()
    print(f"\nKafka server: {settings.bootstrap_servers}")
    print(f"Input topic: {settings.input_topic}")
    print(f"Output topic: {settings.output_topic}")
    print(f"Consumer group: {settings.consumer_group}")

    # Worker identity
    print(f"Worker ID: {get_worker_id()}")

    # System resources
    memory = psutil.virtual_memory()
    print(f"\nCPU cores: {psutil.cpu_count(logical=True)}")
    print(f"Total RAM: {memory.total / (1024 ** 3):.2f} GB")
    print(f"Available RAM: {memory.available / (1024 ** 3):.2f} GB")

    print("\n===== CHECK COMPLETED =====")


if __name__ == "__main__":
    main()
