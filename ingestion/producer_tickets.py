import json
import os
import time
from datetime import datetime, timezone, timedelta

from kafka import KafkaProducer

INPUT_FILE = "data/tickets.jsonl"
IDS_FILE = "data/kafka_test_ids.json"

TOPIC = "tickets"

print("Lecture des tickets...")

tickets = []

with open(INPUT_FILE, "r", encoding="utf-8") as f:
    for line in f:
        if line.strip():
            tickets.append(json.loads(line))

if len(tickets) < 3:
    raise ValueError("Il faut au moins 3 tickets dans tickets.jsonl")

# Sélection de trois tickets avec leurs vrais identifiants
tickets = tickets[:3]

now = datetime.now(timezone.utc)

# Simulation du SLA pour le test :
# HIGH = 8 heures dans notre scénario de test.
# Ticket 1 : résolu après 1 heure.
# Ticket 2 : résolu après 10 heures.
# Ticket 3 : reste ouvert.

tickets[0]["priorite"] = "haute"
tickets[0]["date_creation"] = (
    now - timedelta(hours=1)
).isoformat()

tickets[1]["priorite"] = "haute"
tickets[1]["date_creation"] = (
    now - timedelta(hours=10)
).isoformat()

tickets[2]["priorite"] = "moyenne"
tickets[2]["date_creation"] = now.isoformat()

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(
        v, ensure_ascii=False
    ).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8")
)

published_ids = []

try:
    for ticket in tickets:
        ticket["statut"] = "ouvert"

        producer.send(
            TOPIC,
            key=ticket["ticket_id"],
            value=ticket
        ).get(timeout=10)

        published_ids.append(ticket["ticket_id"])

        print(f"Ticket envoyé : {ticket['ticket_id']}")
        time.sleep(1)

    producer.flush()

finally:
    producer.close()

# Sauvegarde des IDs réellement publiés
with open(IDS_FILE, "w", encoding="utf-8") as f:
    json.dump(published_ids, f, ensure_ascii=False, indent=4)

print("\nTickets publiés avec succès !")
print("IDs publiés :", published_ids)
print("Fichier des IDs :", IDS_FILE)