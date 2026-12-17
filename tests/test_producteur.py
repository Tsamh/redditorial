import json
from collections import Counter
from datetime import datetime, timezone

import pytest
from moto import mock_aws

from redditorial import demo, producteur
from redditorial.modele import normaliser

INSTANT = datetime(2026, 12, 17, 12, tzinfo=timezone.utc)


@pytest.fixture
def kinesis(monkeypatch):
    for nom, valeur in {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test", "AWS_DEFAULT_REGION": "eu-west-1", "KINESIS_ENDPOINT": ""}.items():
        monkeypatch.setenv(nom, valeur)
    with mock_aws():
        client = producteur.client_kinesis(producteur.charger_config())
        producteur.preparer_flux(client, "reddit-messages", 1)
        yield client


def _lire(kinesis):
    partition = kinesis.list_shards(StreamName="reddit-messages")["Shards"][0]["ShardId"]
    it = kinesis.get_shard_iterator(StreamName="reddit-messages", ShardId=partition, ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
    messages = []
    while lot := (rep := kinesis.get_records(ShardIterator=it))["Records"]:
        messages += [(r["PartitionKey"], json.loads(r["Data"])) for r in lot]
        it = rep["NextShardIterator"]
    return messages


def _message(i, texte="a"):
    return {"id": f"t1_{i}", "fil": "t3_x", "texte": texte}


def test_commande_complete_en_demonstration(kinesis):
    assert producteur.main(["--demo", "--releves", "3", "--intervalle", "0"]) == 0  # le flux existe déjà
    recus = _lire(kinesis)
    assert len(recus) >= 6 and all(cle == m["fil"] for cle, m in recus)


def test_grand_volume_decoupe_et_ordre_conserve(kinesis):
    messages = [_message(i) for i in range(1203)]
    assert [len(l) for l in producteur.decouper(messages)] == [500, 500, 203]
    assert producteur.publier(kinesis, "reddit-messages", messages) == 1203
    assert [m for _, m in _lire(kinesis)] == messages


def test_decoupe_selon_la_taille():
    lots = list(producteur.decouper(_message(i, "é" * 500_000) for i in range(9)))
    assert [len(l) for l in lots] == [4, 4, 1]


class KinesisSature:
    """Refuse un message sur deux pendant `refus` appels."""

    def __init__(self, refus):
        self.refus, self.acceptes = refus, []

    def put_records(self, StreamName, Records):
        self.refus -= 1
        resultats = [{"ErrorCode": "ProvisionedThroughputExceededException"} if self.refus >= 0 and i % 2 == 0 else {} for i in range(len(Records))]
        self.acceptes += [json.loads(m["Data"])["id"] for m, r in zip(Records, resultats) if not r]
        return {"Records": resultats}


def test_seuls_les_messages_refuses_sont_renvoyes():
    k, pauses = KinesisSature(2), []
    assert producteur.publier(k, "f", [_message(i) for i in range(8)], pauses.append) == 8
    assert Counter(k.acceptes) == Counter(f"t1_{i}" for i in range(8)) and pauses == [0.2, 0.4]


def test_refus_persistant():
    with pytest.raises(producteur.PublicationError, match="refusés"):
        producteur.publier(KinesisSature(99), "f", [_message(1)], lambda s: None)


def test_sans_identifiants_message_clair(monkeypatch, caplog):
    monkeypatch.setenv("REDDIT_CLIENT_ID", "")
    assert producteur.main([]) == 1 and "REDDIT_CLIENT_ID" in caplog.text


def test_demo_simule_une_discussion_qui_s_emballe():
    def jouer():
        client = demo.ClientDemo(graine=1, debut=INSTANT)
        return [client.relever(["a", "b"]) for _ in range(demo.PERIODE_CRISE)], client

    lots, client = jouer()
    assert lots == jouer()[0]
    objets = [o for lot in lots for o in lot]
    assert all(normaliser(o, INSTANT) for o in objets) and len({o["data"]["name"] for o in objets}) == len(objets)
    debut = demo.PERIODE_CRISE // 2 - 1
    fin = debut + demo.DUREE_CRISE
    assert min(map(len, lots[debut:fin])) > 2 * max(map(len, lots[:debut] + lots[fin:]))
    active = client.relever_actives(["a"])[0]["data"]
    assert "swelling" in active["title"] and active["num_comments"] > 150
