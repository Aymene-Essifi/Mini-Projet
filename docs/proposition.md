# Fiche de proposition — MaintiPredict

**EMSI · Processus décisionnel Big Data**
**Binôme : BANANI Oussama et ESSIFI Aymene**
**Sujet : maintenance prédictive d'équipements industriels connectés**
**Validation : le binôme indique que le sujet est déjà validé.**

## Problème métier

Une équipe de maintenance souhaite repérer les équipements présentant un risque
accru de défaillance dans les prochaines 24 heures afin de prioriser les
inspections et de réduire les arrêts non planifiés. Le modèle fournit une aide
à la décision, pas une décision automatique ni une garantie de sécurité.

## Sources de données

- **Historique batch** : génération déterministe de mesures historiques
  synthétiques pour 80 machines (température, vibration, pression, charge,
  heures d'utilisation et cible binaire). 10 000 événements par exécution par
  défaut; le volume peut être augmenté pour les essais.
- **Temps réel / CDC** : mêmes événements insérés dans PostgreSQL, capturés
  depuis le WAL par Debezium, publiés dans Kafka et consommés par Spark
  Structured Streaming.
- Aucune donnée industrielle privée ni donnée personnelle n'est nécessaire.

## Architecture

**Kappa** : source événementielle unique, ingestion CDC continue, transformations
Spark et stockage Delta en médaillon. Un rejeu Kafka est possible dans la limite
de la rétention configurée; la couche Bronze préserve les événements pour les
traitements historiques ultérieurs. Le chemin batch Airflow rejoue les données
persistées et n'est pas une seconde voie d'ingestion.

## Questions et indicateurs

**Question ML** : les mesures d'une machine indiquent-elles une défaillance dans
les prochaines 24 heures? Le pipeline assemble cinq caractéristiques numériques,
les standardise et entraîne une régression logistique Spark MLlib.

**Indicateurs** : nombre d'événements valides et invalides, taux de défaillance
étiqueté, température/vibration/pression moyennes, délai et débit d'ingestion,
ROC-AUC, précision, rappel, F1-score et matrice de confusion. Les métriques
réelles ne sont écrites qu'après l'exécution du DAG.

## Données personnelles et RGPD

Les identifiants `MACHINE-xxx` et les mesures sont synthétiques; aucun attribut
de personne physique n'est généré. Les secrets locaux restent dans `.env`,
ignoré par Git. Les interfaces sont liées à `localhost`. En production, les
finalités, droits d'accès, chiffrement, durées de conservation, demandes
d'effacement et éventuelle analyse d'impact devront être déterminés par le
responsable de traitement / DPO.

## Répartition et stack

PostgreSQL, Debezium, Kafka, Spark Structured Streaming/SQL/MLlib, Delta Lake,
Great Expectations, Airflow, MLflow, Streamlit, Prometheus, Grafana et Docker
Compose.

- **BANANI Oussama** : générateur/source PostgreSQL, capture Debezium/Kafka,
  ingestion Bronze, Silver et contrôles qualité.
- **ESSIFI Aymene** : Gold et analytics Spark SQL, MLlib, DAG Airflow, MLflow,
  dashboard, monitoring et catalogue.
- **Ensemble** : architecture, intégration, tests, démonstration, rapport et
  soutenance.

Le cahier des charges prescrit un trinôme et prévoit trois lots de rôles.
L'acceptation de cette répartition en binôme doit être confirmée par
l'enseignant avant remise.