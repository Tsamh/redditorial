import json
from datetime import datetime, timezone

import psycopg
import pytest

from redditorial import base, consommateur, producteur
from redditorial.analyse import Resultat
from redditorial.consommateur import Consommateur, decoder

FLUX = "reddit-messages"


class FauxAnalyseur:
    def __init__(self, panne_sur=None):
        self.panne_sur = panne_sur

    def analyser(self, messages):
        if any(m["texte"] == self.panne_sur for m in messages):
            raise RuntimeError("panne")
        return [Resultat(-0.5, "negatif", sorted(set(m["texte"].split()))) if "bad" in m["texte"] else Resultat(0.0, "neutre", sorted(set(m["texte"].split()))) for m in messages]


def message(i, texte="ok", releve="2026-12-18T10:00:00Z", genre="commentaire", **autres):
    return {"id": f"t_{i}", "genre": genre, "fil": "t3_x", "subreddit": "Android", "titre": None, "texte": texte, "auteur": "a", "lien": None,
            "cree_le": "2026-12-18T09:59:00Z", "releve_le": releve, "score": 1, "commentaires": 0 if genre == "publication" else None, **autres}


def lire(kinesis, bdd, analyseur=None):
    Consommateur(kinesis, bdd, analyseur or FauxAnalyseur(), FLUX).lancer(une_fois=True, dormir=lambda s: None)


def compter(bdd, table):
    return bdd.cnx.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def test_reprise_sans_perte_ni_doublon(kinesis, bdd):
    producteur.publier(kinesis, FLUX, [message(i) for i in range(1203)])
    lire(kinesis, bdd)
    assert compter(bdd, "messages") == 1203
    producteur.publier(kinesis, FLUX, [message("suite")])
    relus = []
    analyseur = FauxAnalyseur()
    original = analyseur.analyser
    analyseur.analyser = lambda ms: relus.extend(ms) or original(ms)
    lire(kinesis, bdd, analyseur)
    assert [m["id"] for m in relus] == ["t_suite"] and compter(bdd, "messages") == 1204


def test_panne_pendant_un_lot_rien_n_est_valide(kinesis, bdd):
    producteur.publier(kinesis, FLUX, [message(1), message(2, "boum")])
    with pytest.raises(RuntimeError):
        lire(kinesis, bdd, FauxAnalyseur(panne_sur="boum"))
    assert compter(bdd, "messages") == 0 and compter(bdd, "positions") == 0
    lire(kinesis, bdd)
    assert compter(bdd, "messages") == 2


def test_message_illisible_mis_de_cote(kinesis, bdd):
    kinesis.put_records(StreamName=FLUX, Records=[
        {"Data": d, "PartitionKey": "x"} for d in (b"\xff\x00pas du json", json.dumps(message(1)).encode(), json.dumps(message(2, score="3")).encode())])
    lire(kinesis, bdd)
    raisons = [r for r, in bdd.cnx.execute("SELECT raison FROM rejets ORDER BY sequence")]
    assert compter(bdd, "messages") == 1 and "JSON" in raisons[0] and "score" in raisons[1]


def test_la_mesure_la_plus_recente_est_gardee(kinesis, bdd):
    p = dict(genre="publication", titre="T")
    producteur.publier(kinesis, FLUX, [
        message(1, "vieux texte", "2026-12-18T10:00:00Z", **p, score=1), message(1, "bad texte", "2026-12-18T10:05:00Z", **p, score=9),
        message(1, "autre", "2026-12-18T10:02:00Z", **p, score=5)])
    lire(kinesis, bdd)
    producteur.publier(kinesis, FLUX, [message(1, "ancien", "2026-12-18T09:00:00Z", **p, score=0)])
    lire(kinesis, bdd)
    assert bdd.cnx.execute("SELECT score, ton, texte FROM messages").fetchall() == [(9, "negatif", "bad texte")]
    assert [s for s, in bdd.cnx.execute("SELECT score FROM releves ORDER BY releve_le")] == [0, 1, 5, 9]
    assert [m for m, in bdd.cnx.execute("SELECT mot FROM mots_cles ORDER BY mot")] == ["bad", "texte"]


class FluxDivise:
    """Partition "p" divisée en "g" et "d", avec le comportement d'AWS que moto n'imite pas : une partition fermée se termine."""

    class exceptions:
        class ExpiredIteratorException(Exception): ...
        class ProvisionedThroughputExceededException(Exception): ...

    def __init__(self, messages):
        self.messages, self.ouvertures = messages, []

    def describe_stream_summary(self, StreamName):
        return {"StreamDescriptionSummary": {"StreamCreationTimestamp": datetime.now(timezone.utc).replace(year=2026, month=1, day=1, hour=0, minute=0, second=0)}}

    def get_paginator(self, _):
        partitions = [{"ShardId": "g", "ParentShardId": "p"}, {"ShardId": "d", "ParentShardId": "p"}, {"ShardId": "p", "ParentShardId": "supprimee"}]
        return type("P", (), {"paginate": lambda _, StreamName: [{"Shards": partitions[:1]}, {"Shards": partitions[1:]}]})()

    def get_shard_iterator(self, ShardId, StartingSequenceNumber="0", **_):
        self.ouvertures.append(ShardId)
        return {"ShardIterator": f"{ShardId}:{StartingSequenceNumber}"}

    def get_records(self, ShardIterator, Limit):
        nom, position = ShardIterator.split(":")
        position, tous = int(position), self.messages[nom]
        lot = [{"Data": json.dumps(m).encode(), "SequenceNumber": str(n)} for n, m in enumerate(tous, 1) if n > position][:2]
        fin = position + len(lot)
        return {"Records": lot, "MillisBehindLatest": 0, **({} if nom == "p" and fin == len(tous) else {"NextShardIterator": f"{nom}:{fin}"})}


def test_partition_divisee_lue_dans_l_ordre(bdd):
    k = FluxDivise({"p": [message(i) for i in range(5)], "g": [message("g")], "d": [message("d")]})
    lire(k, bdd)
    assert k.ouvertures == ["p", "g", "d"] and compter(bdd, "messages") == 7
    k.ouvertures.clear()
    lire(k, bdd)
    assert k.ouvertures == ["g", "d"]  # la partition terminée n'est pas relue


def test_flux_recree_relu_depuis_le_debut(kinesis, bdd):
    producteur.publier(kinesis, FLUX, [message(1)])
    lire(kinesis, bdd)
    # la partition du nouveau flux porte le même nom, mais sa position enregistrée ne vaut plus rien
    bdd.cnx.execute("UPDATE positions SET flux = %s, terminee = true", (f"{FLUX}@1",))
    producteur.publier(kinesis, FLUX, [message(2)])
    lire(kinesis, bdd)
    assert compter(bdd, "messages") == 2


def test_iterateur_expire_et_debit_depasse(kinesis, bdd, monkeypatch):
    producteur.publier(kinesis, FLUX, [message(1)])
    erreurs = [kinesis.exceptions.ExpiredIteratorException({"Error": {}}, "GetRecords"),
               kinesis.exceptions.ProvisionedThroughputExceededException({"Error": {}}, "GetRecords")]
    original = kinesis.get_records

    def get_records(**options):
        if erreurs:
            raise erreurs.pop()
        return original(**options)

    monkeypatch.setattr(kinesis, "get_records", get_records)
    lire(kinesis, bdd)
    assert not erreurs and compter(bdd, "messages") == 1


def test_un_seul_consommateur_par_base(bdd, url):
    with pytest.raises(base.BaseError, match="autre consommateur"):
        base.Base(url)


def test_purge(kinesis, bdd):
    producteur.publier(kinesis, FLUX, [message(1, releve="2020-01-01T00:00:00Z", genre="publication"),
                                       message(2, releve=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))])
    lire(kinesis, bdd)
    assert bdd.purger(30) == 1
    assert compter(bdd, "messages") == 1 and compter(bdd, "releves") == 0


def test_caracteres_refuses_par_postgresql(kinesis, bdd):
    kinesis.put_record(StreamName=FLUX, Data=json.dumps(message(1, "a\x00b \ud800c \\u0000")).encode(), PartitionKey="x")
    lire(kinesis, bdd)
    assert bdd.cnx.execute("SELECT texte FROM messages").fetchone() == ("ab c \\u0000",)


@pytest.mark.parametrize("defaut", [{"id": None}, {"genre": "vote"}, {"cree_le": "hier"}, {"releve_le": None}, {"score": True}, {"score": 2**40}, {"commentaires": "2"}])
def test_message_invalide(defaut):
    with pytest.raises(ValueError, match=next(iter(defaut))):
        decoder(json.dumps({**message(1), **defaut}).encode())


def test_commande_complete(kinesis, url, monkeypatch, caplog):
    monkeypatch.setenv("DATABASE_URL", url)
    monkeypatch.setattr(consommateur, "Analyseur", lambda lexique: FauxAnalyseur())
    monkeypatch.setattr(consommateur, "PAUSE", 0)
    assert producteur.main(["--demo", "--releves", "3", "--intervalle", "0"]) == 0
    assert consommateur.main(["--une-fois"]) == 0
    with psycopg.connect(url) as cnx:
        assert cnx.execute("SELECT count(*) FROM messages").fetchone()[0] >= 6
    monkeypatch.setenv("DATABASE_URL", "postgresql://localhost:1/x")
    assert consommateur.main(["--une-fois"]) == 1 and "connection" in caplog.text
