import json
import os
from datetime import datetime, timezone

import numpy as np
import pandas as pd

# Fichiers sources
BITEXT_FILE = "data/Bitext_Sample_Customer_Support_Training_Dataset_27K_responses-v11.csv"
KAGGLE_FILE = "data/customer_support_tickets.csv"

# Fichiers de sortie
TRAIN_FILE = "data/train_tickets.csv"
JSONL_FILE = "data/tickets.jsonl"

os.makedirs("data", exist_ok=True)

print("1. Chargement des datasets...")

bitext = pd.read_csv(BITEXT_FILE)
kaggle = pd.read_csv(KAGGLE_FILE)

# Vérification des colonnes
required_bitext = {"instruction", "category", "intent"}
required_kaggle = {"Ticket Priority"}

if not required_bitext.issubset(bitext.columns):
    raise ValueError("Colonnes Bitext manquantes")

if not required_kaggle.issubset(kaggle.columns):
    raise ValueError("Colonne Ticket Priority manquante")

print("2. Préparation des priorités Kaggle...")

# Distribution réelle des priorités dans Kaggle
priority_distribution = (
    kaggle["Ticket Priority"]
    .dropna()
    .str.strip()
    .str.lower()
    .value_counts(normalize=True)
)

priority_mapping = {
    "critical": "critique",
    "high": "haute",
    "medium": "moyenne",
    "low": "basse"
}

priorities = list(priority_distribution.index)
probabilities = priority_distribution.values

# Pseudo-labels : distribution Kaggle appliquée à Bitext.
# Ce ne sont pas des priorités réelles associées individuellement
# aux textes Bitext.
np.random.seed(42)

bitext["priority"] = np.random.choice(
    priorities,
    size=len(bitext),
    p=probabilities
)

bitext["priority"] = bitext["priority"].map(priority_mapping)

print("3. Création de train_tickets.csv...")

train = pd.DataFrame({
    "description": bitext["instruction"].fillna("").astype(str),
    "category": bitext["category"].fillna("").astype(str),
    "priority": bitext["priority"]
})

train = train[
    (train["description"].str.strip() != "") &
    (train["category"].str.strip() != "")
]

train.to_csv(TRAIN_FILE, index=False, encoding="utf-8-sig")

print("4. Création de tickets.jsonl...")

with open(JSONL_FILE, "w", encoding="utf-8") as f:
    now = datetime.now(timezone.utc)

    for i, row in bitext.iterrows():
        ticket = {
            "ticket_id": f"T{i+1:06d}",
            "texte": str(row["instruction"]),
            "categorie": str(row["category"]),
            "intent": str(row["intent"]),
            "priorite": str(row["priority"]),
            "statut": "ouvert",
            "date_creation": now.isoformat()
        }

        f.write(json.dumps(ticket, ensure_ascii=False) + "\n")

print("\nTerminé !")
print(f"CSV créé : {TRAIN_FILE}")
print(f"JSONL créé : {JSONL_FILE}")

print("\nDistribution des priorités :")
print(train["priority"].value_counts())
print(f"\nNombre de tickets : {len(train)}")