# Rapport technique — MaintiPredict

## Maintenance prédictive d'équipements industriels connectés

**Projet Processus Décisionnel Big Data · EMSI**
**Réalisé par : BANANI Oussama et ESSIFI Aymene**
**Période : 2026–2027**

> Rapport de référence à compléter avec les captures de votre exécution réelle,
> votre encadrant, votre classe, les résultats effectifs du modèle et la preuve
> de validation du sujet. Aucun résultat expérimental n'est inventé dans ce
> document. Les sauts de page aident à produire une version longue lors d'un
> export vers Word/PDF.

<div style="page-break-after: always;"></div>

## Résumé exécutif

Ce projet met en œuvre une chaîne décisionnelle Big Data locale autour d'un cas
de maintenance prédictive. Des événements synthétiques de capteurs (température,
vibration, pression, charge et heures d'utilisation) sont créés dans PostgreSQL.
Debezium capture les changements du journal WAL et les publie dans Kafka. Spark
Structured Streaming conserve les messages CDC dans une couche Bronze au
format Delta Lake. Un DAG Airflow lance ensuite un lot historique, attend sa
capture, contrôle les données, produit Silver et Gold, puis entraîne un modèle
de classification Spark MLlib. MLflow suit les paramètres, métriques et
artefacts. Streamlit présente les indicateurs métier; Prometheus et Grafana
suivent le flux.

Le choix Kappa s'appuie sur le caractère événementiel des mesures : la logique
d'ingestion ne possède qu'un chemin. Les relectures sont limitées par la
rétention Kafka, tandis que Bronze fournit une copie historique. Cette
architecture couvre ingestion batch et continue, lakehouse, qualité, SQL
analytique, modèle, orchestration, suivi et visualisation.

Les données sont synthétiques. Le projet prouve la faisabilité fonctionnelle,
mais pas la précision d'un modèle destiné à un atelier réel. Les performances
seront consignées après le run Airflow et ne doivent pas être interprétées
comme un résultat industriel.

**Mots-clés :** IoT, CDC, Kafka, Debezium, Spark, Delta Lake, Kappa, MLlib,
Airflow, MLflow, observabilité.

<div style="page-break-after: always;"></div>

## 1. Contexte et problématique

Une défaillance d'équipement peut provoquer un arrêt, une perte de production,
une intervention urgente ou un risque opérationnel. La maintenance préventive
calendaire est simple mais peut conduire à des opérations inutiles. Une
approche conditionnelle exploite les mesures de fonctionnement pour aider à
prioriser les inspections.

Le problème étudié est la production d'un indicateur de risque à partir d'une
série de mesures de capteurs, afin qu'un responsable puisse planifier une
inspection. La question de classification choisie est : **les conditions
mesurées sont-elles associées à une défaillance dans les prochaines
24 heures?**

La portée est pédagogique. Les événements et les étiquettes sont générés par
une fonction déterministe; aucun jeu industriel réel n'est disponible dans ce
prototype. La chaîne illustre des composants distribués et les étapes d'un
processus décisionnel sans prétendre reproduire la complexité d'un parc
industriel.

<div style="page-break-after: always;"></div>

## 2. Objectifs et critères de succès

### Objectifs

1. Produire des mesures synthétiques en batch et en continu.
2. Capturer les changements PostgreSQL avec Debezium et Kafka Connect.
3. Persister les événements bruts et les métadonnées dans Delta Bronze.
4. Vérifier les règles de qualité avant la publication Silver.
5. Construire des indicateurs analytiques Gold avec Spark SQL.
6. Construire et évaluer un pipeline Spark MLlib; suivre chaque run dans MLflow.
7. Orchestrer le scénario batch dans Airflow et exposer des vues métier et
   techniques.
8. Documenter le catalogue, les limites et la gouvernance.

### Critères vérifiables

- `docker compose config` valide la configuration sans démarrer les services.
- La table source et le connecteur Debezium sont opérationnels.
- Des événements de lot et de flux sont visibles en Bronze.
- Les contrôles Great Expectations retournent un résultat explicite.
- Silver déduplique et type les événements; Gold agrège par date et machine.
- Le DAG termine avec métriques de classification et run MLflow.
- Dashboard métier et Grafana affichent des résultats mesurés.
- Les tests unitaires de génération passent.

Les critères de performance industrielle, capacité maximale et temps de
reprise restent hors périmètre et nécessitent une mesure sur infrastructure
cible.

<div style="page-break-after: always;"></div>

## 3. Données et génération du jeu d'essai

Chaque ligne décrit un événement avec `id`, `run_id`, `machine_id`, `event_time`,
`temperature_c`, `vibration_mm_s`, `pressure_bar`, `load_pct`,
`operating_hours` et `failure_next_24h`. Les mesures sont produites avec des
générateurs pseudo-aléatoires initialisés par un index; les caractéristiques
sont ainsi reproductibles pour un index donné. Un UUID distinct identifie
chaque ligne et le temps varie dans l'historique généré.

La cible est dérivée d'une combinaison de seuils et poids déterministes des
mesures. Cela crée un signal de classification contrôlé pour démontrer la
chaîne, mais introduit une relation synthétique simplifiée entre features et
étiquette. Ce n'est pas une vérité terrain d'usine et la simulation ne tient
pas compte des dépendances temporelles complexes, des capteurs défectueux ou
du déséquilibre d'une panne réelle.

Le générateur accepte un identifiant de lot pour distinguer l'historique des
événements live. L'index de lot sert à répartir les événements entre
80 identifiants artificiels de machines. Le volume batch par défaut est
configurable dans `.env`.

<div style="page-break-after: always;"></div>

## 4. Architecture et justification Kappa

Le flux d'ingestion suit PostgreSQL → Debezium → Kafka → Spark Streaming →
Delta Bronze. Les messages CDC conservent le JSON brut, la source, la
partition/offset Kafka, l'horodatage Kafka et l'horodatage d'ingestion. Airflow
déclenche un batch de données et attend que son `run_id` soit observable dans
les métriques du consommateur; il lance alors les transformations et le modèle.

**Kappa** est choisi parce que les mesures sont des événements et qu'un journal
Kafka peut alimenter à la fois la première ingestion et le rattrapage. La
logique de capture reste unique, contrairement à deux implémentations batch et
temps réel indépendantes d'une architecture Lambda.

Le rejeu du consommateur s'effectue à partir du topic et dépend de la durée de
rétention. Un nouveau checkpoint peut relire l'historique; cette opération
peut ajouter des doublons en Bronze et les consommateurs aval doivent
dédupliquer sur l'identifiant de l'événement. Les modifications de logique de
transformation rejouent Bronze en batch. L'architecture locale à un broker ne
garantit ni haute disponibilité, ni tolérance à la perte d'un nœud.

<div style="page-break-after: always;"></div>

## 5. Environnement et choix techniques

| Composant | Rôle | Motif |
|---|---|---|
| Docker Compose | Environnement local reproductible | Démarrage coordonné des services |
| PostgreSQL | Source relationnelle | WAL logique pour CDC |
| Debezium / Kafka Connect | Capture CDC | Événements structurés à partir du WAL |
| Kafka | Journal d'événements | Consommation, découplage et rejeu limité |
| Apache Spark 3.5 | Calcul distribué | Streaming, SQL et MLlib |
| Delta Lake | Lakehouse | Tables ACID et évolution de schéma |
| Great Expectations | Qualité | Attentes explicites avant Silver |
| Airflow 2.10 | Orchestration | DAG batch, attente CDC et relance |
| MLflow 2.14 | Suivi ML | Paramètres, métriques et modèle |
| Streamlit | Tableau de bord métier | Interface locale compacte |
| Prometheus / Grafana | Observabilité | Séries temporelles et visualisation |

Ces versions forment un prototype cohérent, mais l'image composée doit être
construite et testée sur l'environnement du binôme. Les ressources d'un
ordinateur portable limitent le volume simultané. Les ports sont liés à
`localhost` et la configuration n'est pas destinée à un réseau public.

<div style="page-break-after: always;"></div>

## 6. Ingestion et flux CDC

PostgreSQL est configuré avec `wal_level=logical`. Le connecteur Debezium
surveille `public.sensor_events` et lit les événements d'insertion (ainsi que
les snapshots initiaux). La convention de topic est
`maintpredict.public.sensor_events`. Le convertisseur JSON désactive
l'enveloppe de schéma afin que le consommateur Spark puisse parser directement
les opérations Debezium.

Un service de génération continu insère un événement toutes les quelques
secondes. Le DAG crée un second lot identifié par le `run_id` Airflow. Le
consommateur écrit les messages y compris opérations et offsets, préservant
ainsi la provenance. Il met à jour les compteurs employés par le monitoring et
par le capteur Airflow.

En production, on ajouterait des stratégies de retry contrôlées, une gestion
des schémas, l'authentification TLS/SASL, une surveillance des offsets, des
quotas et une gestion explicite des erreurs de sérialisation. Les valeurs
locales en clair ne conviennent qu'à une démonstration isolée.

<div style="page-break-after: always;"></div>

## 7. Lakehouse médaillon et traçabilité

### Bronze

Bronze conserve le corps JSON reçu, l'opération CDC, le topic, la partition,
l'offset, l'horodatage Kafka et l'horodatage d'ingestion. Ce niveau minimise la
transformation et conserve les éléments nécessaires à l'audit et au rejeu.

### Silver

Silver parse les dates et nombres, filtre les opérations non pertinentes,
déduplique selon `event_id`, vérifie les valeurs attendues et ne publie que les
lignes valides. Une exécution Great Expectations résume les attentes de
non-nullité et de bornes sur des champs représentatifs. Les lignes invalides
sont comptées; l'extension future recommandée est une table de quarantaine avec
raison de rejet et conservation limitée.

### Gold

Gold agrège par date et machine : nombre d'événements, moyennes des capteurs,
nombre de labels de panne et taux associé. Le tableau de bord consomme les
indicateurs de rapport et peut utiliser Gold comme table d'analyse.

Le catalogue YAML décrit propriétaire, format, finalité, colonnes,
classification, rétention et lignage de chaque actif.

<div style="page-break-after: always;"></div>

## 8. Qualité des données

Les contrôles couvrent l'identité de la machine, le temps de l'événement, les
bornes de température et de vibration. Le typage est explicite avant les
agrégations; les valeurs nulles et physiques hors domaine sont exclues des
tables analytiques. Une erreur de validation arrête la publication plutôt que
de signaler un faux succès.

Le rapport sauvegarde le nombre de lignes reçues, valides et rejetées, ainsi
que les résultats Great Expectations. Les contrôles actuels sont adaptés au
générateur; des bornes métiers réelles doivent être confirmées avec un
responsable maintenance. Les tests de fraîcheur, monotonie, doublons à
l'échelle et dérive du schéma restent des axes d'amélioration.

Pour une extension, chaque règle devrait avoir un propriétaire métier, un
seuil d'alerte, une sévérité et une procédure de remédiation. Une quarantaine
éviterait de bloquer tous les lots lorsqu'un petit nombre de lignes est
anormal, sous réserve d'une politique explicitement validée.

<div style="page-break-after: always;"></div>

## 9. Cube analytique et modèle de données

La table Gold fournit une dimension temporelle (`event_date`), une dimension
machine (`machine_id`) et des mesures additives ou calculables : événements,
défaillances, température, vibration, pression, charge et taux. Elle permet de
répondre à des questions de pilotage telles que :

- quelles machines et journées ont les vibrations moyennes les plus élevées?
- quel est le taux d'événements étiquetés comme défaillance par machine?
- comment les niveaux moyens de température et charge évoluent-ils?

Le rapport du DAG stocke les KPI synthétiques globaux consommés par Streamlit.
Le DataFrame Gold est aussi persistant comme table Delta; il peut être interrogé
avec Spark SQL. Les taux s'obtiennent par ratio de compteurs et non par somme
des taux journaliers. Le label `failure_next_24h` représente l'horizon, mais
l'historique synthétique ne simule pas encore une fenêtre de capteurs
précurseurs réaliste.

<div style="page-break-after: always;"></div>

## 10. Feature engineering et apprentissage MLlib

Les caractéristiques sont `temperature_c`, `vibration_mm_s`, `pressure_bar`,
`load_pct` et `operating_hours`. `VectorAssembler` les rassemble en un vecteur;
`StandardScaler` centre et normalise les dimensions. Une régression logistique
binaire Spark MLlib est entraînée sur une partition apprentissage et évaluée
sur une partition test déterministe (graine 42).

La métrique ROC-AUC mesure la discrimination sur les scores de classement.
Précision, rappel, F1 et matrice de confusion complètent l'analyse au seuil par
défaut. Les métriques doivent être interprétées conjointement : un bon score
global peut masquer des pannes manquées, et le coût opérationnel d'un faux
négatif peut différer fortement de celui d'une fausse alerte.

Le label synthétique est défini par les mêmes variables explicatives : le
problème est volontairement apprenable pour valider la chaîne. Cela crée un
risque de résultats artificiellement élevés et ne prédit pas la généralisation
à de nouveaux équipements. La validation industrielle demanderait des données
indépendantes, une séparation temporelle, une référence métier, calibration,
analyse par machine et surveillance de dérive.

<div style="page-break-after: always;"></div>

## 11. Évaluation et résultats

Les métriques ne peuvent être renseignées honnêtement qu'après avoir exécuté le
pipeline dans l'environnement Docker. Le DAG écrit les valeurs mesurées dans
`data/reports/latest_run.json`, affiche les métriques sur le dashboard et
enregistre un run MLflow.

| Mesure | Valeur à reporter après le DAG | Interprétation |
|---|---|---|
| Nombre de lignes Silver | À renseigner depuis le rapport d'exécution | Taille après qualité |
| ROC-AUC | À renseigner depuis MLflow | Discrimination sur le test |
| Précision | À renseigner depuis MLflow | Proportion des alertes correctes |
| Rappel | À renseigner depuis MLflow | Proportion des positifs retrouvés |
| F1-score | À renseigner depuis MLflow | Moyenne harmonique précision/rappel |
| Qualité | À renseigner depuis le DAG | Lignes valides / lignes examinées |

Il faut joindre une capture d'écran de MLflow et une capture du dashboard dans
la version remise. Ne pas présenter ces résultats comme réels avant de les
avoir collectés. Comparer, si le temps le permet, une baseline naïve, une
régression logistique et une forêt aléatoire sur la même partition.

<div style="page-break-after: always;"></div>

## 12. Orchestration et suivi ML

Le DAG `maintenance_pipeline` contient trois tâches dépendantes :

1. produire et insérer un lot historique dans PostgreSQL;
2. attendre dans un capteur Airflow que le consommateur CDC ait écrit le nombre
   attendu d'événements pour le `run_id`;
3. lancer le pipeline Spark de qualité, Gold et MLlib.

Une seule exécution concurrente est autorisée. Un timeout protège l'attente de
CDC; les retries sont limités. Le DAG est déclenché manuellement pour éviter
les lots involontaires au redémarrage. Le run MLflow conserve les
caractéristiques, paramètre, taille d'échantillon, métriques, résultat de
qualité et artefact Spark.

Les limites actuelles incluent l'absence de registre de modèle gouverné, de
promotion automatisée, d'approbation humaine, de scoring en ligne et de
stratégie de rollback. Toute adoption en production devrait lier le modèle à
une version de données et ajouter un suivi du drift.

<div style="page-break-after: always;"></div>

## 13. Restitution métier et monitoring temps réel

Streamlit présente le volume validé, le nombre de machines, le taux de
défaillance observé, les moyennes des mesures, le bilan de qualité et les
métriques du dernier modèle. L'interface signale clairement l'absence de lot
avant la première exécution. Le tableau de bord ne remplace pas l'inspection
du modèle ni les protocoles d'intervention.

Le pipeline entraîne et évalue un classifieur, mais ne publie pas encore de
probabilité ni de classement de risque par machine. Les vues métier sont des
indicateurs agrégés et les métriques globales du dernier modèle.

Un exporteur HTTP local produit les mesures Prometheus : nombre cumulatif
d'événements traités, invalides, délai du dernier événement, taux de
défaillance Gold, ROC-AUC et taux de conformité. Prometheus les échantillonne
toutes les cinq secondes; un dashboard Grafana préconfiguré les visualise.

Les métriques sont lues depuis des fichiers d'état locaux partagés pour la
démonstration. Un déploiement robuste exporterait des compteurs via une
interface sûre et gérerait l'état de façon atomique et durable. Les métriques
techniques n'incluent pas encore un historique complet des temps de traitement
par microbatch ou les métriques JVM.

<div style="page-break-after: always;"></div>

## 14. Catalogue, sécurité et RGPD

Le catalogue YAML donne à chaque jeu de données un propriétaire, une couche,
un format, une description, des colonnes, une déclaration sur les données
personnelles et un lignage. L'architecture de démonstration se classe comme
données internes synthétiques; les secrets de connexion sont restreints et
exclus de Git.

Dans le prototype, il n'y a pas de donnée de personne physique. Le RGPD ne
s'applique pas aux données de machine seules en l'absence d'un lien avec une
personne, mais des mesures liées à des opérateurs pourraient changer cette
conclusion. Il faut alors déterminer finalité, base légale, minimisation,
rétention et droits des personnes, avec le DPO.

Les mots de passe et ports locaux ne sont pas une posture de production.
L'accès public, le TLS, le RBAC, la gestion externalisée des secrets, les
sauvegardes contrôlées, le journal d'accès, la politique d'effacement et une
analyse d'impact sont à traiter avant tout déploiement.

<div style="page-break-after: always;"></div>

## 15. Installation, exploitation et démonstration

Le dépôt se lance avec Docker Compose après copie de `.env.example` vers `.env`.
`docker compose up --build -d` construit l'image applicative et démarre les
services. La santé Kafka, PostgreSQL, Kafka Connect, Spark et MLflow conditionne
les composants dépendants. Les liens, commandes, diagnostic et plan de
démonstration figurent dans le README et `docs/demo-runbook.md`.

Le test unitaire pur vérifie le contrat et l'ordre temporel de la génération
sans service externe. `docker compose config` vérifie la syntaxe et la
résolution des variables. Le scénario de bout en bout demande le moteur Docker
Linux, une connexion réseau pour télécharger les images et dépendances, et un
run Airflow complet.

<div style="page-break-after: always;"></div>

## 16. Limites et risques

| Risque ou limite | Effet | Mesure proposée |
|---|---|---|
| Labels entièrement synthétiques | Mesures non représentatives | Collecter des données fiables et les faire valider |
| Un broker et un worker | Pas de haute disponibilité | Répliquer et dimensionner par charge |
| Rétention Kafka finie | Rejeu complet impossible après expiration | Définir une rétention et archiver Bronze |
| État de monitoring en fichiers | Robustesse limitée | Stockage transactionnel et exposition instrumentée |
| Pas de scoring en ligne | Aucun score à chaque événement affiché | Ajouter une API ou un traitement de score validé |
| Accès sans TLS dans le réseau compose | Non adapté à un réseau partagé | TLS, identité, RBAC et gestion des secrets |
| Ressources poste de travail | Volume et latence limités | Mesurer sur un cluster représentatif |
| Modèle sensible au générateur | Généralisation non démontrée | Validation temporelle, dérive et expertise métier |

Les alertes de maintenance doivent rester explicables, révisables par un
opérateur et soumises aux procédures de sécurité de l'organisation.

<div style="page-break-after: always;"></div>

## 17. Conclusion et perspectives

MaintiPredict illustre un pipeline analytique de bout en bout : ingestion CDC,
stockage Delta en médaillon, contrôles de qualité, agrégats Spark SQL,
classification MLlib, orchestration Airflow, suivi MLflow et visualisation.
La séparation Bronze/Silver/Gold structure la traçabilité et le rejeu; le choix
Kappa évite de dupliquer la logique d'ingestion.

Le résultat est un prototype pédagogique local alimenté par des données
synthétiques, et non une solution industrielle prête à déployer. Les prochaines
étapes sont la capture d'un run réel, la mesure des résultats du modèle,
l'ajout de données validées par un partenaire industriel, une évaluation
temporelle sans fuite, une quarantaine pour les anomalies, une sécurisation
complète et une validation formelle du binôme par l'enseignant.

## Références techniques

- Apache Kafka Documentation — https://kafka.apache.org/documentation/
- Debezium PostgreSQL Connector — https://debezium.io/documentation/reference/stable/connectors/postgresql.html
- Apache Spark Structured Streaming — https://spark.apache.org/docs/3.5.1/structured-streaming-programming-guide.html
- Delta Lake — https://docs.delta.io/3.2.0/
- Great Expectations — https://docs.greatexpectations.io/
- Apache Airflow — https://airflow.apache.org/docs/
- MLflow — https://mlflow.org/docs/latest/
- Streamlit — https://docs.streamlit.io/
- Prometheus — https://prometheus.io/docs/
- CNDP Maroc — https://www.cndp.ma/

## Annexes à ajouter avant la remise finale

- Captures d'écran des services et du DAG terminé.
- Sortie de tests et version des images effectivement utilisées.
- Tableau des résultats MLflow réellement obtenus, avec date et identifiant.
- Confirmation pédagogique que le sujet et le travail en binôme sont acceptés.
- Journal de contribution individuelle rempli par chaque membre.