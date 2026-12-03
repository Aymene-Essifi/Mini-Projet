# Soutenance — MaintiPredict

## Diapositive 1 — Titre

**MaintiPredict : maintenance prédictive d'équipements industriels**

- Processus Décisionnel Big Data · EMSI
- BANANI Oussama · ESSIFI Aymene
- Sujet déclaré validé par le binôme
- Données de démonstration synthétiques

*À dire : le prototype démontre toute la chaîne de données à l'aide à la décision.*

---

## Diapositive 2 — Problème métier

- Les arrêts non planifiés perturbent l'exploitation et la maintenance.
- Objectif : repérer les machines à inspecter en priorité.
- Question : les mesures indiquent-elles une panne dans les prochaines 24 h?
- Le modèle aide l'expert; il ne déclenche pas automatiquement d'intervention.

*À dire : le résultat est un prototype pédagogique, pas une preuve de performance industrielle.*

---

## Diapositive 3 — Données utilisées

- Température, vibration, pression, charge et heures d'utilisation.
- Identifiants machine artificiels; étiquette synthétique `failure_next_24h`.
- Lot historique configurable et flux continu de démonstration.
- Aucun renseignement personnel ou jeu de données industriel privé.

*Visuel à ajouter : exemple anonymisé/synthétique d'une ligne de capteur.*

---

## Diapositive 4 — Architecture Kappa

```text
Générateur → PostgreSQL → Debezium → Kafka → Spark Streaming → Delta Bronze
                                                     ↓
            Airflow → qualité → Silver → Spark SQL Gold → MLlib → MLflow
                                      ↓
                           Streamlit · Prometheus · Grafana
```

- Un seul chemin événementiel.
- Kafka permet le rejeu dans la limite de la rétention.
- Bronze conserve une copie durable pour les traitements historiques.

---

## Diapositive 5 — Ingestion CDC

- PostgreSQL est configuré pour le WAL logique.
- Debezium / Kafka Connect capture les insertions.
- Spark Structured Streaming conserve le JSON CDC et ses offsets.
- Compteurs de lots pour vérifier l'arrivée du CDC dans le DAG.

*Démo : montrer le connecteur `maintipredict-source` en état RUNNING.*

---

## Diapositive 6 — Médaillon et qualité

- **Bronze** : événements bruts, métadonnées et horodatage d'ingestion.
- **Silver** : données typées et dédupliquées; les lignes non conformes sont exclues.
- **Gold** : agrégats journaliers par machine.
- Great Expectations vérifie les valeurs nulles et les plages de capteurs.
- Bronze conserve les messages bruts; aucune table de quarantaine séparée n'est implémentée.

*Visuel à ajouter : schéma du lakehouse et une capture du bilan qualité.*

---

## Diapositive 7 — Analytics et indicateurs

- Événements et défaillances par date et machine.
- Température, vibration, pression et charge moyennes.
- Le dashboard expose les KPI agrégés et les métriques du modèle, pas un classement des scores par machine.
- Indicateurs disponibles dans Streamlit et Grafana.

*Démo : afficher le dashboard métier et le monitoring temps réel.*

---

## Diapositive 8 — Modèle Spark MLlib

- Feature engineering : assemblage puis standardisation de cinq variables.
- Classifieur : régression logistique binaire.
- Partition aléatoire 80/20 reproductible, graine fixée.
- Évaluation : ROC-AUC, précision, rappel, F1 et matrice de confusion.

*Le découpage n'est pas temporel; une validation chronologique reste nécessaire. À compléter après exécution : inscrire les métriques réellement observées.*

---

## Diapositive 9 — MLOps : Airflow et MLflow

- DAG manuel : lot PostgreSQL → attente CDC → pipeline Spark.
- Timeout et retry limités.
- MLflow suit paramètres, métriques, qualité et artefact Spark.
- Historique accessible pour comparer les exécutions.

*Démo : montrer un DAG réussi puis son run dans MLflow.*

---

## Diapositive 10 — Gouvernance et RGPD

- Catalogue : propriétaire, schéma, classification et lignage.
- Données synthétiques, aucune donnée personnelle dans la démo.
- Secrets locaux dans `.env`, ports bindés à localhost.
- TLS, RBAC, conservation, effacement et revue DPO nécessaires avant production.

---

## Diapositive 11 — Résultats, limites et risques

- Les résultats sont collectés lors de l'exécution réelle du pipeline.
- Les labels synthétiques utilisent les caractéristiques : risque de score trop optimiste.
- Pas encore de scoring/palmarès opérationnel par machine.
- Un broker local, rétention Kafka limitée et ressources d'ordinateur portable.
- Modèle non validé sur un parc industriel; décisions sous contrôle humain.

*Ajouter la capture MLflow et les chiffres issus de `latest_run.json`.*

---

## Diapositive 12 — Conclusion et contribution

- Chaîne complète CDC → Delta → qualité → Gold → MLlib → dashboard.
- Kappa réduit la duplication d'ingestion et autorise le rejeu.
- BANANI Oussama : source, CDC et lakehouse.
- ESSIFI Aymene : analytics, ML, orchestration, restitution et gouvernance.
- Le cahier des charges prescrit un trinôme : faire confirmer l'acceptation du binôme.

**Merci — questions**
