# spark_job.py
# Ce script simule un job PySpark qui lit, nettoie et agrège les données.
# Il lit depuis data/raw/ventes.csv, traite les données, et sauvegarde dans datalake/.

import csv
from pathlib import Path
from collections import defaultdict

# ─── CONFIGURATION ────────────────────────────────────────────────────────────
FICHIER_SOURCE = Path("data/raw/ventes.csv")
DOSSIER_DATALAKE = Path("datalake")
DOSSIER_DATALAKE.mkdir(parents=True, exist_ok=True)


# ─── ÉTAPE 1 : LECTURE DES DONNÉES ───────────────────────────────────────────
def lire_donnees(chemin_fichier):
    """Lit le CSV et retourne une liste de dictionnaires (comme un DataFrame Spark)."""
    donnees = []
    with open(chemin_fichier, newline="", encoding="utf-8") as f:
        lecteur = csv.DictReader(f)
        for ligne in lecteur:
            donnees.append(dict(ligne))
    print(f"✅ {len(donnees)} lignes lues depuis {chemin_fichier}")
    return donnees


# ─── ÉTAPE 2 : NETTOYAGE DES DONNÉES ─────────────────────────────────────────
def nettoyer_donnees(donnees):
    """
    Nettoie les données :
    - Supprime les lignes avec des valeurs manquantes
    - Convertit montant et quantite en nombres
    """
    donnees_propres = []
    for ligne in donnees:
        # On ignore les lignes incomplètes
        if not all([ligne.get("date"), ligne.get("categorie"), ligne.get("montant"), ligne.get("quantite")]):
            print(f"⚠️  Ligne ignorée (données manquantes) : {ligne}")
            continue

        try:
            # Conversion des types (comme un cast Spark)
            ligne["montant"] = float(ligne["montant"])
            ligne["quantite"] = int(ligne["quantite"])
            ligne["chiffre_affaires"] = round(ligne["montant"] * ligne["quantite"], 2)
            donnees_propres.append(ligne)
        except ValueError as e:
            print(f"⚠️  Ligne ignorée (erreur de conversion) : {e}")

    print(f"✅ {len(donnees_propres)} lignes après nettoyage")
    return donnees_propres


# ─── ÉTAPE 3 : AGRÉGATION PAR CATÉGORIE ──────────────────────────────────────
def agreger_par_categorie(donnees):
    """
    Calcule pour chaque catégorie :
    - Le chiffre d'affaires total
    - Le nombre de ventes
    - La quantité totale vendue
    """
    agregats = defaultdict(lambda: {"chiffre_affaires_total": 0, "nb_ventes": 0, "quantite_totale": 0})

    for ligne in donnees:
        cat = ligne["categorie"]
        agregats[cat]["chiffre_affaires_total"] += ligne["chiffre_affaires"]
        agregats[cat]["nb_ventes"] += 1
        agregats[cat]["quantite_totale"] += ligne["quantite"]

    # Arrondi final
    resultat = []
    for cat, valeurs in agregats.items():
        resultat.append({
            "categorie": cat,
            "chiffre_affaires_total": round(valeurs["chiffre_affaires_total"], 2),
            "nb_ventes": valeurs["nb_ventes"],
            "quantite_totale": valeurs["quantite_totale"],
        })

    return sorted(resultat, key=lambda x: x["chiffre_affaires_total"], reverse=True)


# ─── ÉTAPE 4 : AGRÉGATION PAR DATE ───────────────────────────────────────────
def agreger_par_date(donnees):
    """Calcule le chiffre d'affaires total et le nombre de ventes pour chaque jour."""
    agregats = defaultdict(lambda: {"chiffre_affaires_total": 0, "nb_ventes": 0})

    for ligne in donnees:
        jour = ligne["date"]
        agregats[jour]["chiffre_affaires_total"] += ligne["chiffre_affaires"]
        agregats[jour]["nb_ventes"] += 1

    resultat = []
    for jour, valeurs in agregats.items():
        resultat.append({
            "date": jour,
            "chiffre_affaires_total": round(valeurs["chiffre_affaires_total"], 2),
            "nb_ventes": valeurs["nb_ventes"],
        })

    return sorted(resultat, key=lambda x: x["date"])


# ─── ÉTAPE 5 : SAUVEGARDE DANS LE DATALAKE ───────────────────────────────────
def sauvegarder_csv(donnees, nom_fichier, dossier):
    """Sauvegarde une liste de dictionnaires dans un fichier CSV."""
    if not donnees:
        print(f"⚠️  Aucune donnée à sauvegarder dans {nom_fichier}")
        return

    chemin = dossier / nom_fichier
    colonnes = list(donnees[0].keys())

    with open(chemin, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=colonnes)
        writer.writeheader()
        writer.writerows(donnees)

    print(f"✅ Résultat sauvegardé : {chemin}")


# ─── PIPELINE PRINCIPAL ───────────────────────────────────────────────────────
if __name__ == "__main__":
    print("\n🚀 Démarrage du job Spark (simulé)\n" + "="*40)

    # 1. Lecture
    donnees_brutes = lire_donnees(FICHIER_SOURCE)

    # 2. Nettoyage
    donnees_propres = nettoyer_donnees(donnees_brutes)

    # 3. Agrégations
    par_categorie = agreger_par_categorie(donnees_propres)
    par_date = agreger_par_date(donnees_propres)

    # 4. Sauvegarde dans le datalake
    sauvegarder_csv(par_categorie, "agregats_categorie.csv", DOSSIER_DATALAKE)
    sauvegarder_csv(par_date, "agregats_date.csv", DOSSIER_DATALAKE)

    # 5. Aperçu des résultats
    print("\n📊 Résultats par catégorie :")
    for ligne in par_categorie:
        print(f"  {ligne['categorie']:15} → CA: {ligne['chiffre_affaires_total']:>10} € | Ventes: {ligne['nb_ventes']}")

    print("\n📅 Résultats par date :")
    for ligne in par_date:
        print(f"  {ligne['date']} → CA: {ligne['chiffre_affaires_total']:>10} € | Ventes: {ligne['nb_ventes']}")

    print("\n✅ Job terminé ! Les résultats sont dans le dossier 'datalake/'")
