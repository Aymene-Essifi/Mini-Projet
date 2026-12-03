# Sécurité et conformité RGPD

## État du prototype

Le prototype n'ingère que des mesures synthétiques de machines. Il ne collecte
ni nom, ni adresse, ni courriel, ni identifiant client, ni localisation d'une
personne. Les identifiants `MACHINE-xxx` sont artificiels. La cible
`failure_next_24h` représente un état simulé de la machine.

**Le jeu de données de démonstration ne contient pas de données personnelles.**
Cette conclusion ne vaut pas analyse juridique d'un éventuel déploiement réel.
Des identifiants d'opérateur, horaires individuels ou journaux d'intervention
pourraient devenir des données personnelles.

## Mesures actuellement mises en œuvre

- Variables de secrets configurables dans `.env`; `.env` est ignoré par Git.
- Ports exposés sur `127.0.0.1`; services communiquent dans un réseau Compose
  local; inscription Grafana désactivée.
- Les données du dashboard ne contiennent que des mesures synthétiques
  agrégées.
- Catalogue des actifs, description des colonnes et responsables dans
  `catalog/metadata.yml`.
- Séparation Bronze/Silver/Gold, journal de CDC, checkpoints, contrôles qualité
  et suivi MLflow.

## Mesures requises avant toute production

1. Définir les finalités et bases légales; informer les personnes et vérifier
   si des mesures d'opérateurs sont nécessaires.
2. Minimiser les données; pseudonymiser les identifiants et conserver
   séparément toute table de correspondance avec accès restreint.
3. Documenter les droits d'accès par rôle; authentifier et autoriser chaque
   service; gérer la rotation des secrets; chiffrer les communications par TLS.
4. Fixer des durées de conservation justifiées pour la source, Kafka, Bronze,
   logs, métriques, modèles et sauvegardes; automatiser l'effacement.
5. Traiter les demandes d'accès/effacement lorsque la loi l'exige et éviter de
   répliquer des informations supprimées dans les journaux.
6. Faire valider les bases légales, contrats, transferts et éventuelle analyse
   d'impact par le responsable de traitement / DPO.

## Limites de sécurité

Les ports et comptes de démonstration ne sont pas un contrôle de production.
Les services ne sont pas configurés en TLS dans le réseau compose; Debezium
utilise un compte PostgreSQL de démonstration; il n'existe pas de RBAC fin ni
de gestionnaire de secrets. Ne pas exposer cette configuration à Internet et
ne pas l'utiliser avec des données personnelles réelles.