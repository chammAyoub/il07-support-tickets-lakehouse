import json
import os
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

IDS_FILE = "data/kafka_test_ids.json"
TOPIC = "mises_a_jour_tickets"

if not os.path.exists(IDS_FILE):
    raise FileNotFoundError(
        "Lance d'abord producer_tickets.py"
    )

with open(IDS_FILE, "r", encoding="utf-8") as f:
    ticket_ids = json.load(f)

if len(ticket_ids) < 3:
    raise ValueError("Il faut 3 IDs publiés")

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(
        v, ensure_ascii=False
    ).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8")
)

# Résolution des deux premiers tickets.
# Le troisième reste ouvert.
updates = [
    {
        "ticket_id": ticket_ids[0],
        "ancien_statut": "ouvert",
        "nouveau_statut": "resolu"
    },
    {
        "ticket_id": ticket_ids[1],
        "ancien_statut": "ouvert",
        "nouveau_statut": "resolu"
    }
]

try:
    for update in updates:
        update["date_mise_a_jour"] = (
            datetime.now(timezone.utc).isoformat()
        )

        producer.send(
            TOPIC,
            key=update["ticket_id"],
            value=update
        ).get(timeout=10)

        print(
            f"Ticket {update['ticket_id']} : "
            f"ouvert -> resolu"
        )

        time.sleep(1)

    producer.flush()

finally:
    producer.close()

print("\nDeux mises à jour publiées !")
print("Le troisième ticket reste ouvert.")