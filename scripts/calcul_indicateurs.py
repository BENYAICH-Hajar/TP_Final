#!/usr/bin/env python3
"""
Calcul des indicateurs épidémiques IAS® — ARS Occitanie
"""

import json
import logging
import os
from typing import Dict, List, Optional

import numpy as np
import psycopg2

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def calculer_zscore(valeur_actuelle: float, historique: List[float]) -> Optional[float]:
    """
    Calcule le z-score par rapport aux saisons historiques.
    Minimum 3 valeurs requises.
    """
    valeurs_valides = [v for v in historique if v is not None]
    if len(valeurs_valides) < 3:
        logger.warning("Historique insuffisant (%s saisons)", len(valeurs_valides))
        return None

    moyenne = np.mean(valeurs_valides)
    ecart_type = np.std(valeurs_valides, ddof=1)

    if ecart_type == 0:
        return 0.0

    return float((valeur_actuelle - moyenne) / ecart_type)


def classifier_statut_ias(
    valeur_ias: float,
    seuil_min: Optional[float],
    seuil_max: Optional[float],
) -> str:
    """Classifie selon les seuils IAS."""
    if seuil_max is not None and valeur_ias >= seuil_max:
        return "URGENCE"
    if seuil_min is not None and valeur_ias >= seuil_min:
        return "ALERTE"
    return "NORMAL"


def classifier_statut_zscore(
    z_score: Optional[float],
    seuil_alerte_z: float = 1.5,
    seuil_urgence_z: float = 3.0,
) -> str:
    """Classifie selon le z-score."""
    if z_score is None:
        return "NORMAL"
    if z_score >= seuil_urgence_z:
        return "URGENCE"
    if z_score >= seuil_alerte_z:
        return "ALERTE"
    return "NORMAL"


def classifier_statut_final(statut_ias: str, statut_zscore: str) -> str:
    """Retient le niveau le plus sévère."""
    if "URGENCE" in (statut_ias, statut_zscore):
        return "URGENCE"
    if "ALERTE" in (statut_ias, statut_zscore):
        return "ALERTE"
    return "NORMAL"


def calculer_r0_simplifie(series_hebdomadaire: List[float], duree_infectieuse: int = 5) -> Optional[float]:
    """
    Estimation simplifiée du R0 à partir des dernières valeurs hebdomadaires.
    """
    series_valides = [v for v in series_hebdomadaire if v is not None and v > 0]
    if len(series_valides) < 2:
        return None

    croissances = [
        (series_valides[i] - series_valides[i - 1]) / series_valides[i - 1]
        for i in range(1, len(series_valides))
        if series_valides[i - 1] > 0
    ]

    if not croissances:
        return None

    return max(0.0, float(1 + np.mean(croissances) * (duree_infectieuse / 7)))


def recuperer_historique_base(
    semaine: str,
    syndrome: str,
    db_host: str,
    db_name: str,
    db_user: str,
    db_password: str,
    db_port: int = 5432,
) -> List[float]:
    """
    Récupère les dernières valeurs IAS hebdomadaires en base pour calculer R0.
    """
    try:
        conn = psycopg2.connect(
            host=db_host,
            dbname=db_name,
            user=db_user,
            password=db_password,
            port=db_port,
        )
        cur = conn.cursor()
        cur.execute(
            """
            SELECT valeur_ias
            FROM donnees_hebdomadaires
            WHERE syndrome = %s
              AND semaine <> %s
            ORDER BY annee DESC, numero_semaine DESC
            LIMIT 4
            """,
            (syndrome, semaine),
        )
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return [row[0] for row in rows if row[0] is not None]
    except Exception as e:
        logger.warning("Impossible de récupérer l'historique base pour %s: %s", syndrome, e)
        return []


def calculer_indicateurs_depuis_json(
    input_path: str,
    output_path: str,
    db_host: str,
    db_name: str,
    db_user: str,
    db_password: str,
    db_port: int = 5432,
) -> str:
    """
    Lit le JSON brut et calcule les indicateurs pour chaque syndrome.
    """
    with open(input_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    semaine = data["semaine"]
    syndromes: Dict[str, Dict] = data["syndromes"]

    durees_infectieuses = {
        "GRIPPE": 5,
        "GEA": 3,
        "SG": 5,
        "BRONCHIO": 7,
        "COVID19": 7,
    }

    resultats = []

    for syndrome, details in syndromes.items():
        valeur_ias = details.get("valeur_ias")
        seuil_min = details.get("seuil_min")
        seuil_max = details.get("seuil_max")
        historique_dict = details.get("historique", {})

        if valeur_ias is None:
            logger.warning("Valeur IAS absente pour %s", syndrome)
            continue

        historique = list(historique_dict.values())
        z_score = calculer_zscore(valeur_ias, historique)

        statut_ias = classifier_statut_ias(valeur_ias, seuil_min, seuil_max)
        statut_zscore = classifier_statut_zscore(z_score)
        statut_final = classifier_statut_final(statut_ias, statut_zscore)

        historique_base = recuperer_historique_base(
            semaine=semaine,
            syndrome=syndrome,
            db_host=db_host,
            db_name=db_name,
            db_user=db_user,
            db_password=db_password,
            db_port=db_port,
        )
        serie_r0 = list(reversed(historique_base)) + [valeur_ias]
        r0_estime = calculer_r0_simplifie(
            serie_r0,
            duree_infectieuse=durees_infectieuses.get(syndrome, 5),
        )

        commentaire = (
            f"Analyse {syndrome}: IAS={valeur_ias}, "
            f"statut IAS={statut_ias}, statut z-score={statut_zscore}"
        )

        resultats.append(
            {
                "semaine": semaine,
                "syndrome": syndrome,
                "valeur_ias": valeur_ias,
                "z_score": round(z_score, 3) if z_score is not None else None,
                "r0_estime": round(r0_estime, 3) if r0_estime is not None else None,
                "nb_saisons_reference": len([v for v in historique if v is not None]),
                "statut": statut_final,
                "statut_ias": statut_ias,
                "statut_zscore": statut_zscore,
                "commentaire": commentaire,
            }
        )

    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(resultats, f, ensure_ascii=False, indent=2)

    logger.info("Indicateurs sauvegardés : %s", output_path)
    return output_path


if __name__ == "__main__":
    input_path = os.environ.get("INPUT_PATH", "/data/ars/raw/ias.json")
    output_path = os.environ.get("OUTPUT_PATH", "/data/ars/indicateurs/indicateurs.json")

    db_host = os.environ.get("DB_HOST", "postgres-ars")
    db_name = os.environ.get("DB_NAME", "ars_epidemio")
    db_user = os.environ.get("DB_USER", "postgres")
    db_password = os.environ.get("DB_PASSWORD", "postgres")
    db_port = int(os.environ.get("DB_PORT", "5432"))

    chemin = calculer_indicateurs_depuis_json(
        input_path=input_path,
        output_path=output_path,
        db_host=db_host,
        db_name=db_name,
        db_user=db_user,
        db_password=db_password,
        db_port=db_port,
    )
    print(f"INDICATEURS_OK:{chemin}")