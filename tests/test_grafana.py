"""Les vues, les requêtes du tableau de bord et celles des alertes sont exécutées sur un vrai PostgreSQL."""
import json
import re
from datetime import datetime, timedelta, timezone

import pytest
import yaml

from redditorial.config import RACINE

TABLEAU = json.loads((RACINE / "grafana/tableaux/veille.json").read_text(encoding="utf-8"))
ALERTES = yaml.safe_load((RACINE / "grafana/provisioning/alerting/regles.yml").read_text(encoding="utf-8"))
REGLES = {r["uid"]: r["data"][0]["model"]["rawSql"] for g in ALERTES["groups"] for r in g["rules"]}
PANNEAUX = {p["title"]: p["targets"][0]["rawSql"] for p in TABLEAU["panels"]}


def developper(sql):
    """Équivalent des macros de Grafana."""
    sql = re.sub(r"\$__timeFilter\((.*?)\)", r"\1 BETWEEN now() - interval '3 hours' AND now()", sql)
    sql = re.sub(r"\$__timeGroupAlias\((.*?),.*?\)", r"""date_trunc('minute', \1) AS "time\"""", sql)
    sql = sql.replace("${subreddit:sqlstring}", "'Android','apple'")
    assert "$" not in sql, sql
    return sql


def executer(bdd, sql):
    cur = bdd.cnx.execute(developper(sql))
    colonnes = [c.name for c in cur.description]
    return [dict(zip(colonnes, ligne)) for ligne in cur.fetchall()]


@pytest.fixture
def ajouter(bdd):
    """Ajoute des commentaires à un fil, répartis entre `debut` et `fin` (minutes avant maintenant)."""
    numero = iter(range(10**6))

    def _ajouter(fil, nombre, debut, fin, ton="neutre", comptes=50, mots=(), genre="commentaire", titre=None, releve=0):
        maintenant, lot = datetime.now(timezone.utc), []
        iso = lambda minutes: (maintenant - timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")
        for i in range(nombre):
            n = next(numero)
            lot.append({"id": fil if genre == "publication" else f"t1_{n}", "genre": genre, "fil": fil, "subreddit": "Android", "titre": titre, "texte": "x",
                        "auteur": f"u{i % comptes}", "cree_le": iso(debut + (fin - debut) * i / nombre), "releve_le": iso(releve), "score": 1,
                        "commentaires": 3 if genre == "publication" else None, "lien": f"https://exemple.com/{fil}", "sentiment": {"negatif": -0.6}.get(ton, 0.0),
                        "ton": ton, "mots": list(mots)})
        bdd.enregistrer("f", "p", "1", lot, [])

    return _ajouter


def test_fil_qui_s_emballe(bdd, ajouter):
    ajouter("polemique", 1, 8, 8, genre="publication", titre="Battery is swelling")
    ajouter("polemique", 30, 9, 1, "negatif")
    ajouter("engouement", 30, 9, 1)
    ajouter("regulier", 25, 9, 1)
    ajouter("regulier", 150, 69, 11)                # aussi actif que d'habitude
    ajouter("dispute", 40, 9, 1, "negatif", comptes=2)  # deux comptes qui se répondent
    ajouter("petit", 5, 9, 1, "negatif")
    polemiques, engouements = executer(bdd, REGLES["fil-polemique"]), executer(bdd, REGLES["fil-engouement"])
    assert [(l["titre"], l["recents"]) for l in polemiques] == [("Battery is swelling", 30)]
    assert [l["titre"] for l in engouements] == ["engouement"]  # publication inconnue : identifiant du fil


def test_tendances_comparees_aux_heures_precedentes(bdd, ajouter):
    ajouter("a", 10, 50, 5, mots=["swelling"])
    ajouter("a", 10, 50, 5, mots=["camera"])
    ajouter("a", 240, 1400, 70, mots=["camera"])    # 10 par heure : rien de nouveau
    ajouter("a", 3, 50, 5, mots=["rare"])
    lignes = executer(bdd, "SELECT * FROM tendances ORDER BY progression DESC")
    assert [l["mot"] for l in lignes] == ["swelling", "camera"]
    assert lignes[0]["progression"] == 10 and lignes[1]["progression"] < 1


def test_collecte_arretee(bdd, ajouter):
    assert executer(bdd, REGLES["collecte-arretee"])[0]["minutes"] is None
    ajouter("a", 1, 30, 30, releve=20)
    assert 19 < executer(bdd, REGLES["collecte-arretee"])[0]["minutes"] < 22


@pytest.mark.parametrize("titre", PANNEAUX)
def test_requetes_des_panneaux(bdd, ajouter, titre):
    ajouter("a", 1, 8, 8, genre="publication", titre="Titre")
    ajouter("a", 20, 9, 1, "negatif", mots=["battery"])
    assert executer(bdd, PANNEAUX[titre])


def test_provisionnement_coherent():
    source = yaml.safe_load((RACINE / "grafana/provisioning/datasources/postgres.yml").read_text(encoding="utf-8"))["datasources"][0]
    cibles = [t["datasource"] for p in TABLEAU["panels"] for t in p["targets"]]
    assert all(c == {"type": source["type"], "uid": source["uid"]} for c in cibles)
    assert {r["data"][0]["datasourceUid"] for g in ALERTES["groups"] for r in g["rules"]} == {source["uid"]}
    assert len({p["id"] for p in TABLEAU["panels"]}) == len(TABLEAU["panels"])
