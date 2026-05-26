"""
Client ticket producer.
Generates random tickets and publishes them to the client_tickets topic.
"""

import json
import logging
import os
import random
import time
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable


# Load environment variables
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

# Configuration
BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "localhost:19092")
TOPIC = os.getenv("TOPIC", "client_tickets")
LOG_DIR = os.getenv("LOG_DIR", "./logs")

# Logger
Path(LOG_DIR).mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(f"{LOG_DIR}/producer.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger(__name__)

# Simulation data
REQUEST_TYPES = [
    "Technical incident",
    "Information request",
    "Complaint",
    "Refund request",
    "Installation support",
    "Account update",
]

PRIORITIES = ["low", "medium", "high", "critical"]

REQUESTS = {
    "Technical incident": [
        "IoT sensor has stopped sending data since this morning.",
        "Error 503 on the monitoring dashboard for the past 2 hours.",
        "The log collection server is unreachable.",
        "Kickboxer module is unresponsive since this morning.",
        "Temperature sensor is sending incorrect values.",
    ],
    "Information request": [
        "What are the retention periods for IoT data?",
        "How can I access the monthly performance reports?",
        "How do I access the Bloodsport analytics dashboard?",
        "Where can I find the monitoring API documentation?",
        "What export formats are available for the data?",
    ],
    "Complaint": [
        "Last month's production data is incomplete.",
        "The automated report was not generated this week.",
        "Threshold alerts are not working.",
        "Data quality has degraded since the last update.",
        "Support response time is too long.",
    ],
    "Refund request": [
        "Double billing for the month of February.",
        "Service was unavailable for 3 days, requesting a credit.",
        "Premium feature was billed but never activated.",
        "Unjustified surcharge on the latest invoice.",
    ],
    "Installation support": [
        "Need help configuring the SQL Server connector.",
        "How to install the collection agent on a Linux server?",
        "SSL certificate issue when connecting to the broker.",
        "Installation script fails on Windows Server 2019.",
        "VPN configuration for cloud data access.",
    ],
    "Account update": [
        "Billing address change.",
        "Adding 3 additional users to the account.",
        "Access rights update for the Data team.",
        "Main technical contact update.",
        "Upgrade to Enterprise plan.",
    ],
}


def generate_ticket(ticket_id: int) -> dict:
    """
    Generate a random client ticket.

    :param ticket_id: Ticket ID
    :type ticket_id: int
    :return: Dict representing the ticket
    :rtype: dict
    """

    request_type = random.choice(REQUEST_TYPES)
    request = random.choice(REQUESTS[request_type])
    priority = random.choices(PRIORITIES, weights=[30, 40, 20, 10], k=1)[0]

    ticket = {
        "ticket_id": ticket_id,
        "client_id": random.randint(1, 200),
        "created_at": datetime.now().isoformat(),
        "request": request,
        "request_type": request_type,
        "priority": priority
    }

    return ticket


def main():
    """
    Entry point.
    """

    # Connect to Redpanda broker
    logger.info("Connecting to Redpanda (%s)...", BOOTSTRAP_SERVERS)

    # Retry connection (Redpanda may take a few seconds to start)
    producer = None
    for attempt in range(1, 11):
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
            )
            break
        except NoBrokersAvailable:
            logger.warning("Redpanda not ready (attempt %d/10). Retrying in 5s...", attempt)
            time.sleep(5)

    if producer is None:
        logger.error("Could not connect to Redpanda after 10 attempts.")
        return

    logger.info("Connected. Publishing to topic '%s'.", TOPIC)

    ticket_id = 1

    try:
        while True:
            ticket = generate_ticket(ticket_id)
            key = str(ticket["client_id"])

            producer.send(TOPIC, key=key, value=ticket)

            logger.info(
                "Ticket #%04d | Client %3d | %-22s | Priority: %-10s",
                ticket["ticket_id"],
                ticket["client_id"],
                ticket["request_type"],
                ticket["priority"],
            )

            ticket_id += 1

            time.sleep(random.uniform(0.5, 5.0))

    except KeyboardInterrupt:
        logger.info("Stopped. %d tickets published.", ticket_id - 1)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
