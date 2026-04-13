from __future__ import annotations

import json
import logging
import os
import shutil
import sys
from datetime import datetime, timedelta
from typing import Any, Dict

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger(__name__)

default_args = {
    "owner": "ars-occitanie",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}


def get_semaine_from_context(context: Dict[str, Any]) -> str:
    logical_date = context["logical_date"]
    return f"{logical_date.year}-S{logical_date.isocalendar()[1]:02d}"


def collecter_donnees_ias(**context: Any) -> str:
    """Télécharge les CSV IAS et retourne le chemin du JSON brut."""
    semaine = get_semaine_from_context(context)
    archive_path = Variable.get("archive_base_path", default_var="/data/ars")
    output_dir = f"{archive_path}/raw"

    sys.path.insert(0, "/opt/airflow/scripts")
    from collecte_sursaud import (  # type: ignore
        DATASETS_IAS,
        agreger_semaine,
        filtrer_semaine,
        sauvegarder_donnees,
        telecharger_csv_ias,
    )

    resultats = {}
    for syndrome, url in DATASETS_IAS.items():
        rows_all = telecharger_csv_ias(url)
        rows_sem = filtrer_semaine(rows_all, semaine)
        resultats[syndrome] = agreger_semaine(rows_sem, syndrome, semaine)

    return sauvegarder_donnees(resultats, semaine, output_dir)


def archiver_local(**context: Any) -> str:
    """Copie le JSON brut dans l'arborescence partitionnée."""
    semaine = get_semaine_from_context(context)
    annee, num_sem = semaine.split("-")

    chemin_source = context["task_instance"].xcom_pull(
        task_ids="collecter_donnees_sursaud"
    )
    if not chemin_source:
        raise ValueError("Chemin source introuvable dans XCom")

    archive_dir = f"/data/ars/raw/{annee}/{num_sem}"
    os.makedirs(archive_dir, exist_ok=True)

    chemin_dest = f"{archive_dir}/sursaud_{semaine}.json"
    shutil.copy2(chemin_source, chemin_dest)

    print(f"ARCHIVE_OK:{chemin_dest}")
    return chemin_dest


def verifier_archive(**context: Any) -> bool:
    """Vérifie que le fichier archivé existe et n'est pas vide."""
    semaine = get_semaine_from_context(context)
    annee, num_sem = semaine.split("-")
    chemin = f"/data/ars/raw/{annee}/{num_sem}/sursaud_{semaine}.json"

    if not os.path.exists(chemin):
        raise FileNotFoundError(f"Archive manquante : {chemin}")

    taille = os.path.getsize(chemin)
    if taille == 0:
        raise ValueError(f"Archive vide : {chemin}")

    print(f"ARCHIVE_VALIDE:{chemin} ({taille} octets)")
    return True


def calculer_indicateurs_epidemiques(**context: Any) -> str:
    """Lit le JSON brut archivé et produit le JSON d'indicateurs."""
    semaine = get_semaine_from_context(context)
    annee, num_sem = semaine.split("-")

    input_path = f"/data/ars/raw/{annee}/{num_sem}/sursaud_{semaine}.json"
    output_path = f"/data/ars/indicateurs/indicateurs_{semaine}.json"

    sys.path.insert(0, "/opt/airflow/scripts")
    from calcul_indicateurs import calculer_indicateurs_depuis_json  # type: ignore

    return calculer_indicateurs_depuis_json(
        input_path=input_path,
        output_path=output_path,
        db_host="postgres-ars",
        db_name="ars_epidemio",
        db_user="postgres",
        db_password="postgres",
        db_port=5432,
    )


def inserer_donnees_postgres(**context: Any) -> None:
    """Insère les données hebdomadaires et les indicateurs en base."""
    semaine = get_semaine_from_context(context)
    annee, num_sem = semaine.split("-")

    chemin_brut = f"/data/ars/raw/{annee}/{num_sem}/sursaud_{semaine}.json"
    chemin_indicateurs = f"/data/ars/indicateurs/indicateurs_{semaine}.json"

    with open(chemin_brut, encoding="utf-8") as f:
        donnees_brutes = json.load(f)

    with open(chemin_indicateurs, encoding="utf-8") as f:
        indicateurs = json.load(f)

    hook = PostgresHook(postgres_conn_id="postgres_ars")

    sql_donnees = """
    INSERT INTO donnees_hebdomadaires
    (semaine, syndrome, valeur_ias, seuil_min_saison, seuil_max_saison, nb_jours_donnees)
    VALUES
    (%(semaine)s, %(syndrome)s, %(valeur_ias)s, %(seuil_min_saison)s, %(seuil_max_saison)s, %(nb_jours_donnees)s)
    ON CONFLICT (semaine, syndrome)
    DO UPDATE SET
        valeur_ias = EXCLUDED.valeur_ias,
        seuil_min_saison = EXCLUDED.seuil_min_saison,
        seuil_max_saison = EXCLUDED.seuil_max_saison,
        nb_jours_donnees = EXCLUDED.nb_jours_donnees,
        updated_at = CURRENT_TIMESTAMP;
    """

    sql_indicateurs = """
    INSERT INTO indicateurs_epidemiques
    (semaine, syndrome, valeur_ias, z_score, r0_estime, nb_saisons_reference, statut, statut_ias, statut_zscore, commentaire)
    VALUES
    (%(semaine)s, %(syndrome)s, %(valeur_ias)s, %(z_score)s, %(r0_estime)s, %(nb_saisons_reference)s, %(statut)s, %(statut_ias)s, %(statut_zscore)s, %(commentaire)s)
    ON CONFLICT (semaine, syndrome)
    DO UPDATE SET
        valeur_ias = EXCLUDED.valeur_ias,
        z_score = EXCLUDED.z_score,
        r0_estime = EXCLUDED.r0_estime,
        nb_saisons_reference = EXCLUDED.nb_saisons_reference,
        statut = EXCLUDED.statut,
        statut_ias = EXCLUDED.statut_ias,
        statut_zscore = EXCLUDED.statut_zscore,
        commentaire = EXCLUDED.commentaire,
        updated_at = CURRENT_TIMESTAMP;
    """

    nb_donnees = 0
    nb_indicateurs = 0

    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            for syndrome, details in donnees_brutes.get("syndromes", {}).items():
                if details.get("valeur_ias") is None:
                    logger.warning(
                        "Aucune donnée exploitable pour %s sur la semaine %s",
                        syndrome,
                        semaine,
                    )
                    continue

                cur.execute(
                    sql_donnees,
                    {
                        "semaine": semaine,
                        "syndrome": syndrome,
                        "valeur_ias": details.get("valeur_ias"),
                        "seuil_min_saison": details.get("seuil_min"),
                        "seuil_max_saison": details.get("seuil_max"),
                        "nb_jours_donnees": details.get("nb_jours", 0),
                    },
                )
                nb_donnees += 1

            for indicateur in indicateurs:
                if indicateur.get("valeur_ias") is None:
                    continue
                cur.execute(sql_indicateurs, indicateur)
                nb_indicateurs += 1

        conn.commit()

    logger.info(
        "%s données hebdomadaires et %s indicateurs insérés/mis à jour pour la semaine %s",
        nb_donnees,
        nb_indicateurs,
        semaine,
    )


def evaluer_situation_epidemique(**context: Any) -> str:
    """Détermine la branche à exécuter selon le statut le plus sévère."""
    semaine = get_semaine_from_context(context)
    hook = PostgresHook(postgres_conn_id="postgres_ars")

    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT statut, COUNT(*) AS nb
                FROM indicateurs_epidemiques
                WHERE semaine = %s
                GROUP BY statut
                """,
                (semaine,),
            )
            resultats = {row[0]: row[1] for row in cur.fetchall()}

    nb_urgence = resultats.get("URGENCE", 0)
    nb_alerte = resultats.get("ALERTE", 0)

    context["task_instance"].xcom_push(key="nb_urgence", value=nb_urgence)
    context["task_instance"].xcom_push(key="nb_alerte", value=nb_alerte)

    logger.info("Semaine %s: %s urgences, %s alertes", semaine, nb_urgence, nb_alerte)

    if nb_urgence > 0:
        return "declencher_alerte_ars"
    if nb_alerte > 0:
        return "envoyer_bulletin_surveillance"
    return "confirmer_situation_normale"


def declencher_alerte_ars(**context: Any) -> None:
    logger.critical("ALERTE ARS DÉCLENCHÉE")


def envoyer_bulletin_surveillance(**context: Any) -> None:
    logger.warning("Bulletin de surveillance envoyé")


def confirmer_situation_normale(**context: Any) -> None:
    logger.info("Situation épidémiologique normale")


def generer_rapport_hebdomadaire(**context: Any) -> None:
    """Génère le rapport JSON et l'insère en base."""
    semaine = get_semaine_from_context(context)
    hook = PostgresHook(postgres_conn_id="postgres_ars")

    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT syndrome, valeur_ias, z_score, r0_estime, statut
                FROM indicateurs_epidemiques
                WHERE semaine = %s
                ORDER BY statut DESC, syndrome
                """,
                (semaine,),
            )
            indicateurs = cur.fetchall()

    statuts = [row[4] for row in indicateurs]
    if "URGENCE" in statuts:
        situation_globale = "URGENCE"
    elif "ALERTE" in statuts:
        situation_globale = "ALERTE"
    else:
        situation_globale = "NORMAL"

    recommandations_par_niveau = {
        "URGENCE": [
            "Activation du plan de réponse épidémique régional",
            "Renforcement de la surveillance dans les 48h",
        ],
        "ALERTE": [
            "Surveillance renforcée des indicateurs pour les 48h suivantes",
            "Envoi d'un bulletin de surveillance aux partenaires de santé",
        ],
        "NORMAL": [
            "Maintien de la surveillance standard",
            "Prochain point épidémiologique dans 7 jours",
        ],
    }

    rapport = {
        "semaine": semaine,
        "region": "Occitanie",
        "code_region": "76",
        "date_generation": datetime.utcnow().isoformat(),
        "situation_globale": situation_globale,
        "nb_departements_surveilles": 13,
        "indicateurs": [
            {
                "syndrome": row[0],
                "valeur_ias": row[1],
                "z_score": row[2],
                "r0_estime": row[3],
                "statut": row[4],
            }
            for row in indicateurs
        ],
        "recommandations": recommandations_par_niveau[situation_globale],
        "genere_par": "ars_epidemio_dag v1.0",
        "pipeline_version": "2.8",
    }

    annee, num_sem = semaine.split("-")
    local_path = f"/data/ars/rapports/{annee}/{num_sem}/rapport_{semaine}.json"
    os.makedirs(os.path.dirname(local_path), exist_ok=True)

    with open(local_path, "w", encoding="utf-8") as f:
        json.dump(rapport, f, ensure_ascii=False, indent=2)

    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO rapports_ars
                (semaine, situation_globale, nb_depts_alerte, nb_depts_urgence, rapport_json, chemin_local)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (semaine)
                DO UPDATE SET
                    situation_globale = EXCLUDED.situation_globale,
                    nb_depts_alerte = EXCLUDED.nb_depts_alerte,
                    nb_depts_urgence = EXCLUDED.nb_depts_urgence,
                    rapport_json = EXCLUDED.rapport_json,
                    chemin_local = EXCLUDED.chemin_local,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (
                    semaine,
                    situation_globale,
                    1 if situation_globale == "ALERTE" else 0,
                    1 if situation_globale == "URGENCE" else 0,
                    json.dumps(rapport, ensure_ascii=False),
                    local_path,
                ),
            )
        conn.commit()

    logger.info("Rapport %s généré — Statut : %s", semaine, situation_globale)


with DAG(
    dag_id="ars_epidemio_dag",
    default_args=default_args,
    description="Pipeline surveillance épidémiologique ARS Occitanie",
    schedule_interval="0 6 * * 1",
    start_date=datetime(2024, 1, 1),
    catchup=True,
    max_active_runs=1,
    tags=["sante-publique", "epidemio", "docker-compose"],
) as dag:

    init_base_donnees = PostgresOperator(
        task_id="init_base_donnees",
        postgres_conn_id="postgres_ars",
        sql="sql/init_ars_epidemio.sql",
        autocommit=True,
    )

    collecter_sursaud = PythonOperator(
        task_id="collecter_donnees_sursaud",
        python_callable=collecter_donnees_ias,
    )

    archiver = PythonOperator(
        task_id="archiver_local",
        python_callable=archiver_local,
    )

    verifier = PythonOperator(
        task_id="verifier_archive",
        python_callable=verifier_archive,
    )

    calculer_indicateurs = PythonOperator(
        task_id="calculer_indicateurs_epidemiques",
        python_callable=calculer_indicateurs_epidemiques,
    )

    inserer_postgres = PythonOperator(
        task_id="inserer_donnees_postgres",
        python_callable=inserer_donnees_postgres,
    )

    evaluer = BranchPythonOperator(
        task_id="evaluer_situation_epidemique",
        python_callable=evaluer_situation_epidemique,
    )

    alerte_ars = PythonOperator(
        task_id="declencher_alerte_ars",
        python_callable=declencher_alerte_ars,
    )

    bulletin = PythonOperator(
        task_id="envoyer_bulletin_surveillance",
        python_callable=envoyer_bulletin_surveillance,
    )

    normale = PythonOperator(
        task_id="confirmer_situation_normale",
        python_callable=confirmer_situation_normale,
    )

    generer_rapport = PythonOperator(
        task_id="generer_rapport_hebdomadaire",
        python_callable=generer_rapport_hebdomadaire,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    (
        init_base_donnees
        >> collecter_sursaud
        >> archiver
        >> verifier
        >> calculer_indicateurs
        >> inserer_postgres
        >> evaluer
    )

    evaluer >> [alerte_ars, bulletin, normale] >> generer_rapport