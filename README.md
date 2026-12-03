# MaintiPredict — maintenance prédictive IoT

Projet décisionnel Big Data réalisé par **BANANI Oussama** et **ESSIFI Aymene**.
Le sujet « maintenance prédictive d'équipements industriels » est indiqué comme
validé par le binôme. Cette implémentation est une démonstration locale,
reproductible et fondée exclusivement sur des données synthétiques.

## Objectif

Estimer, à partir de mesures de capteurs, le risque qu'une machine connaisse une
défaillance dans les prochaines 24 heures. Les événements CDC alimentent les
couches Bronze, Silver et Gold; Great Expectations vérifie leur qualité; Spark
MLlib entraîne un modèle; MLflow suit les expériences et les métriques.

## Architecture

```mermaid
flowchart LR
    G["Générateur de capteurs<br/>données synthétiques"] --> P[("PostgreSQL<br/>sensor_events")]
    P --> D["Debezium<br/>CDC PostgreSQL"]
    D --> K[["Kafka<br/>maintpredict.public.sensor_events"]]
    K --> S["Spark Structured Streaming"]
    S --> B[("Delta Bronze<br/>CDC brut + métadonnées")]
    B --> A["Airflow DAG<br/>qualité + transformations"]
    A --> Q["Great Expectations"]
    Q --> L[("Delta Silver<br/>événements validés")]
    L --> F["Spark SQL<br/>Gold + features"]
    F --> M["Spark MLlib<br/>régression logistique"]
    M --> T["MLflow<br/>modèle + métriques"]
    F --> BI["Dashboard métier<br/>Streamlit"]
    S --> X["Exporteur Prometheus"]
    F --> X
    X --> PR["Prometheus"] --> GR["Grafana"]
```

Le choix **Kappa** convient à des événements IoT immuables : l'ingestion CDC
emprunte un chemin unique. La reprise relit le journal Kafka tant que sa
rétention le permet; Bronze est la copie durable pour les traitements
historiques. Les transformations batch d'Airflow repartent de Bronze, et ne
constituent pas un second chemin d'ingestion. Le compromis principal est la
rétention du journal Kafka et le coût des rejeux.

## Prérequis

- Windows 10/11 et Docker Desktop démarré avec le moteur Linux.
- 8 Go de mémoire disponibles (12 Go recommandés), 4 cœurs et environ 10 Go libres.
- Ports locaux disponibles : 3000, 5000, 8080, 8501, 9090 et 29092.

Les services et comptes sont conçus pour un usage local de démonstration, pas
pour un déploiement public. Conservez des secrets personnels uniquement dans
`.env`, jamais dans Git.

## Démarrage (PowerShell)

```powershell
Copy-Item .env.example .env
docker compose up --build -d
docker compose ps
```

Le service `airflow-init` initialise la base Airflow et crée un compte local
configurable. Le générateur publie des événements en continu; Debezium les
capture et Spark les écrit en Delta Bronze.

Déclenchez le DAG `maintenance_pipeline` depuis http://localhost:8080. Il crée
un lot historique supplémentaire, attend sa capture CDC, exécute les
contrôles, met à jour Silver/Gold et entraîne le modèle MLlib. Le lancement
est manuel afin d'éviter de générer un lot à chaque redémarrage.

| Interface | URL | Rôle |
|---|---|---|
| Airflow | http://localhost:8080 | Orchestration du DAG |
| Dashboard métier | http://localhost:8501 | KPI, qualité et résultats du modèle |
| Grafana | http://localhost:3000 | Monitoring temps réel et métier |
| Prometheus | http://localhost:9090 | Séries temporelles |
| MLflow | http://localhost:5000 | Expériences et modèles |
| Kafka Connect | http://localhost:8083 | État du connecteur Debezium |
| Spark Master | http://localhost:8081 | État du cluster Spark |

### Démonstration

1. Vérifier que `maintipredict-source` est `RUNNING` dans Kafka Connect.
2. Observer la progression des compteurs Grafana.
3. Déclencher le DAG `maintenance_pipeline` dans Airflow.
4. Consulter Gold et les indicateurs du modèle dans le dashboard.
5. Vérifier l'expérience et les métriques du run dans MLflow.
6. Pour rejouer le journal dans une démonstration jetable, arrêter le
   consommateur puis supprimer uniquement `data/checkpoints/streaming` avant de
   le redémarrer. Cela réécrit Bronze. Ne pas effacer `data/lakehouse` pour un
   rejeu normal.

## Vérification et arrêt

```powershell
python -m unittest discover -s tests -v
docker compose logs --tail 100 stream-processor connect
docker compose down
```

Les tables Delta, checkpoints, métriques et rapports de démonstration résident
dans `data/`; bases et expériences dans les volumes Docker. `docker compose
down --volumes` supprime les volumes persistés et doit être utilisé uniquement
si leur effacement est volontaire.

## Structure

```text
app/maintpredict/       Génération, CDC, streaming, ETL, qualité, UI et métriques
dags/                   DAG Airflow
source/                 Schéma PostgreSQL
prometheus/              Scraping Prometheus
grafana/                 Dashboards et datasource provisionnés
catalog/                 Métadonnées et classification des données
docs/                    Sources Markdown du rapport, de la soutenance, RGPD et démonstration
Rapport_Maintenance_BigData.pdf   Rapport PDF aligné sur l'implémentation
Soutenance_Maintenance_BigData.pptx  Présentation alignée sur l'implémentation
tests/                   Tests automatisés sans dépendances externes
```

La fiche des contributions est une répartition prévisionnelle et doit être
ajustée au travail effectivement réalisé. Le cahier des charges prescrit un
trinôme : l'enseignant doit confirmer l'acceptation d'un binôme.
