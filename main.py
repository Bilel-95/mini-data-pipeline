# main.py
# Point d'entrée principal du projet.
# Lance une API REST avec FastAPI qui permet d'ingérer et de consulter des données.

import csv
import json
import random
from datetime import date, timedelta
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import JSONResponse

# On importe notre simulateur Kafka (la liste en mémoire)
import sys
sys.path.append(str(Path(__file__).parent / "scripts"))
from kafka_simulator import envoyer_message, lire_messages, vider_topic

app = FastAPI(title="Mini Data Pipeline", version="1.0")

# ─── Chemins des fichiers ───────────────────────────────────────────────────
DOSSIER_RAW = Path("data/raw")
DOSSIER_OUTPUT = Path("data/output")
DOSSIER_DATALAKE = Path("datalake")

# Création des dossiers si besoin
DOSSIER_OUTPUT.mkdir(parents=True, exist_ok=True)
DOSSIER_DATALAKE.mkdir(parents=True, exist_ok=True)


# ─── 1. INGESTION DEPUIS CSV ────────────────────────────────────────────────

@app.post("/ingerer/csv", summary="Lit le CSV local et envoie les données dans Kafka")
def ingerer_csv():
    """Lit le fichier ventes.csv et envoie chaque ligne dans le topic Kafka."""
    fichier = DOSSIER_RAW / "ventes.csv"

    if not fichier.exists():
        return JSONResponse({"erreur": "Fichier ventes.csv introuvable"}, status_code=404)

    # On lit le CSV ligne par ligne et on envoie chaque ligne dans Kafka
    with open(fichier, newline="", encoding="utf-8") as f:
        lecteur = csv.DictReader(f)
        compteur = 0
        for ligne in lecteur:
            envoyer_message({"source": "csv", "donnees": dict(ligne)})
            compteur += 1

    return {"message": f"{compteur} lignes envoyées dans Kafka depuis le CSV"}


# ─── 2. INGESTION DEPUIS API EXTERNE SIMULÉE ────────────────────────────────

@app.post("/ingerer/api-externe", summary="Génère des données fictives et les envoie dans Kafka")
def ingerer_api_externe():
    """Simule des données venant d'une API externe (ex: météo, commandes en ligne)."""
    categories = ["Electronique", "Vetements", "Alimentaire", "Sport"]
    produits = ["Article A", "Article B", "Article C", "Article D"]

    # On génère 5 commandes aléatoires pour simuler une API externe
    donnees_generees = []
    for i in range(5):
        commande = {
            "date": str(date.today() - timedelta(days=random.randint(0, 5))),
            "categorie": random.choice(categories),
            "produit": random.choice(produits),
            "montant": round(random.uniform(5.0, 500.0), 2),
            "quantite": random.randint(1, 10),
        }
        envoyer_message({"source": "api_externe", "donnees": commande})
        donnees_generees.append(commande)

    return {"message": f"{len(donnees_generees)} commandes envoyées dans Kafka", "apercu": donnees_generees}


# ─── 3. VOIR LE CONTENU DU TOPIC KAFKA ──────────────────────────────────────

@app.get("/kafka/messages", summary="Affiche tous les messages dans le topic Kafka")
def voir_messages_kafka():
    """Retourne tous les messages actuellement dans le topic Kafka simulé."""
    messages = lire_messages()
    return {"total": len(messages), "messages": messages}


@app.delete("/kafka/vider", summary="Vide le topic Kafka")
def vider_kafka():
    """Supprime tous les messages du topic Kafka (utile pour recommencer)."""
    vider_topic()
    return {"message": "Topic Kafka vidé avec succès"}


# ─── 4. RÉSULTATS APRÈS TRAITEMENT SPARK ────────────────────────────────────

@app.get("/resultats/par-categorie", summary="Affiche les agrégats par catégorie (résultat Spark)")
def resultats_par_categorie():
    """Lit le fichier de résultat produit par le job Spark et l'affiche."""
    fichier = DOSSIER_DATALAKE / "agregats_categorie.csv"

    if not fichier.exists():
        return JSONResponse(
            {"erreur": "Aucun résultat trouvé. Lance d'abord le job Spark : python scripts/spark_job.py"},
            status_code=404
        )

    # On lit le CSV de résultats et on le retourne en JSON
    resultats = []
    with open(fichier, newline="", encoding="utf-8") as f:
        lecteur = csv.DictReader(f)
        for ligne in lecteur:
            resultats.append(dict(ligne))

    return {"resultats_par_categorie": resultats}


@app.get("/resultats/par-date", summary="Affiche les agrégats par date (résultat Spark)")
def resultats_par_date():
    """Lit le fichier de résultat par date produit par le job Spark."""
    fichier = DOSSIER_DATALAKE / "agregats_date.csv"

    if not fichier.exists():
        return JSONResponse(
            {"erreur": "Aucun résultat trouvé. Lance d'abord le job Spark : python scripts/spark_job.py"},
            status_code=404
        )

    resultats = []
    with open(fichier, newline="", encoding="utf-8") as f:
        lecteur = csv.DictReader(f)
        for ligne in lecteur:
            resultats.append(dict(ligne))

    return {"resultats_par_date": resultats}


# ─── 5. ENDPOINT DE SANTÉ ────────────────────────────────────────────────────

@app.get("/", summary="Vérifie que l'API fonctionne")
def accueil():
    return {
        "statut": "API opérationnelle ✅",
        "endpoints_disponibles": [
            "POST /ingerer/csv",
            "POST /ingerer/api-externe",
            "GET  /kafka/messages",
            "DELETE /kafka/vider",
            "GET  /resultats/par-categorie",
            "GET  /resultats/par-date",
            "GET  /docs  ← documentation interactive"
        ]
    }
