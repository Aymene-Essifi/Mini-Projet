# Démonstration — MaintiPredict

## Préparation

1. Démarrer Docker Desktop en mode Linux et vérifier la mémoire disponible.
2. Dans PowerShell, depuis le dossier du projet :

   ```powershell
   Copy-Item .env.example .env
   docker compose up --build -d
   docker compose ps
   ```

3. Attendre les services `healthy` et inspecter les journaux :

   ```powershell
   docker compose logs --tail 100 connector-init stream-processor
   ```

## Scénario de soutenance (5–8 minutes)

1. Montrer PostgreSQL → Debezium → Kafka Connect et le statut `RUNNING` du
   connecteur `maintipredict-source`.
2. Observer la hausse des métriques d'événements CDC dans Grafana.
3. Lancer manuellement `maintenance_pipeline` dans Airflow; montrer les étapes
   génération, attente CDC, qualité, Gold et MLlib.
4. Montrer les KPI, contrôles et performances mesurées du modèle dans Streamlit.
5. Montrer l'expérience, paramètres et métriques du run dans MLflow.
6. Expliquer le choix Kappa, le rejeu, la rétention Kafka, les données
   synthétiques et l'écart binôme/trinôme.

## Diagnostic

- **Connecteur en échec** : examiner `docker compose logs connect postgres`;
  vérifier `wal_level=logical` et les variables `.env`.
- **Bronze ne progresse pas** : vérifier le connecteur, le topic du README et
  `docker compose logs stream-processor`.
- **Le DAG attend** : vérifier les compteurs CDC pour le `run_id` dans
  `data/monitoring/stream_metrics.json`; ne pas lancer plusieurs DAGs à la fois.
- **Aucune métrique dans le dashboard** : le DAG doit terminer en succès; les
  rapports se trouvent dans `data/reports/latest_run.json`.
- **Port déjà utilisé** : arrêter le service qui l'occupe ou modifier la
  correspondance du port dans `docker-compose.yml`.

## Arrêt

```powershell
docker compose down
```

Ne pas ajouter `--volumes` sans confirmer que l'on accepte de supprimer les
bases et expériences conservées dans les volumes Docker.