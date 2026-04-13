# TP Noté Airflow — Data Platform Santé Publique ARS Occitanie
## Auteur
- Nom : BENYAICH
- Prénom : Hajar
- Formation : Master 2 Data Engineering
- Date : 13 avril 2026
## Prérequis
- Docker Desktop >= 4.0
- Docker Compose >= 2.0
- Python >= 3.11 (pour les tests locaux)
## Instructions de déploiement

### 1. Démarrage de la stack

Pour démarrer le projet, j’ai d’abord créé un fichier `.env` à la racine du projet afin de définir l’identifiant utilisateur Airflow.

Exemple de contenu du fichier `.env` :

```env
AIRFLOW_UID=50000
Ensuite, j’ai lancé les commandes suivantes :
docker compose down -v
docker compose up -d
docker compose ps
Ces commandes permettent d’arrêter et supprimer les anciens conteneurs et volumes, de relancer toute la stack Docker Compose, puis de vérifier que tous les services sont bien démarrés.

Les services attendus sont les suivants :

postgres
postgres-ars
redis
airflow-webserver
airflow-scheduler
airflow-worker
flower

J’ai ensuite vérifié l’accès aux interfaces :

Airflow UI : http://localhost:8080
Flower : http://localhost:5555

Identifiants Airflow utilisés :

login : admin
mot de passe : admin
2. Configuration des connexions et variables Airflow

Après le démarrage de la stack, j’ai configuré Airflow depuis l’interface web.

Connexion Airflow

Dans Admin > Connections, j’ai créé la connexion suivante :

Conn Id : postgres_ars
Conn Type : Postgres
Host : postgres-ars
Schema : ars_epidemio
Login : postgres
Password : postgres
Port : 5432

Cette connexion permet au DAG d’écrire les données dans la base PostgreSQL métier.

Variables Airflow

Dans Admin > Variables, j’ai créé les variables suivantes :

semaines_historique = 12
seuil_alerte_incidence = 150
seuil_urgence_incidence = 500
seuil_alerte_zscore = 1.5
seuil_urgence_zscore = 3.0
departements_occitanie = ["09","11","12","30","31","32","34","46","48","65","66","81","82"]
syndromes_surveilles = ["GRIPPE","GEA","SG","BRONCHIO","COVID19"]
archive_base_path = /data/ars

Cette étape permet d’éviter d’écrire les paramètres directement dans le code et rend la configuration plus propre et plus flexible.

3. Démarrage du pipeline

Une fois Airflow configuré, j’ai lancé le pipeline depuis l’interface.

Étapes suivies :

ouvrir Airflow
repérer le DAG ars_epidemio_dag
activer le DAG
lancer un run manuel
suivre l’exécution dans la vue Graph ou Grid
consulter les logs des tâches si nécessaire

Le DAG exécute les étapes suivantes :

initialisation de la base PostgreSQL
collecte des données IAS
archivage local des fichiers bruts
vérification de l’archive
calcul des indicateurs épidémiques
insertion des données dans PostgreSQL
évaluation de la situation sanitaire
génération du rapport JSON hebdomadaire

Le DAG contient aussi un branchement conditionnel avec les tâches suivantes :

declencher_alerte_ars
envoyer_bulletin_surveillance
confirmer_situation_normale

Dans mes exécutions, la situation détectée était NORMAL. La branche confirmer_situation_normale a donc été exécutée, tandis que les deux autres branches ont été marquées comme skipped, ce qui est normal avec un BranchPythonOperator.

Architecture des données

L’architecture du projet repose sur un volume Docker persistant nommé ars-data. Ce volume permet de conserver les fichiers produits même après l’arrêt des conteneurs.

Le partitionnement choisi est le suivant :

/data/ars/raw/<annee>/<semaine>/
/data/ars/indicateurs/
/data/ars/rapports/<annee>/<semaine>/

Ce choix permet :

d’archiver les données brutes par année et par semaine
de retrouver facilement une semaine précise
de stocker séparément les indicateurs calculés
de conserver les rapports JSON générés
de rendre le pipeline rejouable sur des semaines antérieures
Schéma PostgreSQL

La base ars_epidemio contient les tables principales suivantes :

syndromes
departements
donnees_hebdomadaires
indicateurs_epidemiques
rapports_ars

Ce schéma permet :

de stocker les données de référence
d’enregistrer les données hebdomadaires agrégées
de conserver les indicateurs calculés
d’archiver les rapports générés
d’assurer la traçabilité avec les colonnes created_at et updated_at
Décisions techniques

Plusieurs choix techniques ont été faits pour assurer le bon fonctionnement du projet.

J’ai utilisé l’image apache/airflow:2.8.0 afin de respecter la version demandée dans le sujet et de bénéficier d’un environnement stable.

Le mode CeleryExecutor a été choisi afin de séparer l’orchestration et l’exécution des tâches. Cette architecture repose sur :

un webserver pour l’interface Airflow
un scheduler pour la planification
un worker pour l’exécution des tâches
Flower pour la supervision
Redis comme broker Celery

Deux bases PostgreSQL ont été séparées :

une base pour les métadonnées Airflow
une base pour les données métier du projet ARS

Le projet a été structuré de manière modulaire :

dags/ars_epidemio_dag.py pour le DAG principal
scripts/collecte_ias.py pour la collecte
scripts/calcul_indicateurs.py pour le calcul
dags/sql/init_ars_epidemio.sql pour le schéma SQL

Cette séparation rend le code plus lisible, plus maintenable et plus simple à faire évoluer.

Pour garantir l’idempotence, les insertions SQL utilisent ON CONFLICT DO UPDATE. Ainsi, le pipeline peut être rejoué sur une même semaine sans créer de doublons.

Un volume Docker persistant a également été utilisé pour stocker les fichiers bruts et les rapports, ce qui est adapté à un cas de data engineering avec archivage.

Difficultés rencontrées et solutions

Plusieurs difficultés ont été rencontrées pendant la réalisation du TP.

1. Problème de démarrage du conteneur airflow-init

Au début, le conteneur airflow-init restait bloqué avec une erreur indiquant que le module Airflow n’était pas trouvé.

Solution mise en place :
j’ai corrigé la configuration du service afin que les commandes Airflow soient exécutées dans le bon contexte, puis j’ai relancé proprement la stack Docker Compose.

2. Problème de droits d’écriture sur /data/ars

Certaines tâches ne pouvaient pas écrire dans les dossiers /data/ars/raw, /data/ars/indicateurs ou /data/ars/rapports.

Solution mise en place :
j’ai vérifié la création des dossiers nécessaires et les permissions associées au volume Docker monté dans les conteneurs Airflow.

3. Problème de données IAS absentes pour certaines semaines

Lors d’un lancement sur la semaine courante, certaines valeurs IAS étaient nulles car les données n’étaient pas disponibles pour cette période.

Solution mise en place :
j’ai adapté le pipeline pour qu’il continue à fonctionner même lorsque certaines valeurs sont absentes, tout en générant un rapport JSON cohérent.

4. Problème de compatibilité Python dans calcul_indicateurs.py

Le script utilisait des annotations comme list[float], ce qui a provoqué une erreur dans l’environnement Airflow.

Solution mise en place :
j’ai remplacé ces annotations par une syntaxe compatible avec l’environnement utilisé, par exemple List[float] depuis le module typing.

5. Problème d’import de modules dans le DAG

Le DAG essayait d’importer des modules ou fonctions avec des noms incorrects.

Solution mise en place :
j’ai harmonisé les noms de fichiers, fonctions et imports dans le DAG pour qu’ils correspondent exactement aux scripts présents dans le projet.

6. Ajustement sur les codes région IAS

Le traitement de la région Occitanie a nécessité une adaptation par rapport aux colonnes réellement présentes dans les datasets.

Solution mise en place :
j’ai modifié le script de collecte pour utiliser les colonnes régionales appropriées et produire une valeur cohérente pour l’Occitanie.
