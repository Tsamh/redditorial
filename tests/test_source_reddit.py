import io
import itertools
import json

import pytest
import requests

from redditorial import source_reddit
from redditorial.source_reddit import ClientReddit, Memoire, SourceError, surveiller


def _rep(code=200, corps=None, **entetes):
    rep = requests.Response()
    rep.status_code, rep.raw = code, io.BytesIO(json.dumps(corps or {}).encode())
    rep.headers.update({k.replace("_", "-"): str(v) for k, v in entetes.items()})
    return rep


JETON = {"access_token": "j", "expires_in": 3600}


class Reddit:
    """Serveur simulé : listes paginées, du plus récent au plus ancien. `incidents` est consommé en priorité."""

    def __init__(self):
        self.listes, self.incidents, self.appels, self.headers = {"new": [], "comments": [], "hot": []}, [], [], {}

    def ajouter(self, liste, *numeros):
        genre = "t1" if liste == "comments" else "t3"
        for n in numeros:
            self.listes[liste].insert(0, {"kind": genre, "data": {"name": f"{genre}_{n}", "created_utc": n}})

    def request(self, methode, url, **options):
        self.appels.append(url.rsplit("/", 1)[-1])
        if self.incidents:
            incident = self.incidents.pop(0)
            if isinstance(incident, Exception):
                raise incident
            return incident
        if url == source_reddit.URL_JETON:
            return _rep(corps=JETON)
        liste, p = self.listes[url.rsplit("/", 1)[-1]], options["params"]
        debut = next((i + 1 for i, o in enumerate(liste) if o["data"]["name"] == p.get("after")), 0)
        page = liste[debut:debut + p["limit"]]
        return _rep(corps={"data": {"children": page, "after": page[-1]["data"]["name"] if debut + p["limit"] < len(liste) else None}})


@pytest.fixture
def reddit():
    return Reddit()


def _client(reddit, **kw):
    pauses = []
    return ClientReddit("id", "secret", "test", reddit, pauses.append, **kw), pauses


def _noms(objets):
    return [o["data"]["name"] for o in objets]


def test_identifiants_obligatoires():
    with pytest.raises(SourceError, match="--demo"):
        ClientReddit("id", "", "agent")


def test_seules_les_nouveautes_sont_rendues_dans_l_ordre(reddit):
    client, _ = _client(reddit)
    reddit.ajouter("new", 1, 4)
    reddit.ajouter("comments", 2)
    assert _noms(client.relever(["a", "b"])) == ["t3_1", "t1_2", "t3_4"]
    assert client.relever(["a", "b"]) == []
    reddit.ajouter("comments", 5)
    assert _noms(client.relever(["a", "b"])) == ["t1_5"] and reddit.appels.count("access_token") == 1


def test_premier_releve_limite_puis_rattrapage_d_un_pic(reddit):
    client, _ = _client(reddit)
    reddit.ajouter("new", *range(500))
    assert len(client.relever(["a"])) == 100
    reddit.ajouter("new", *range(500, 750))
    assert _noms(client.relever(["a"])) == [f"t3_{n}" for n in range(500, 750)]


def test_pic_trop_grand_signale(reddit, caplog):
    client, _ = _client(reddit)
    reddit.ajouter("new", 0)
    client.relever(["a"])
    reddit.ajouter("new", *range(1, 1500))
    assert len(client.relever(["a"])) == 1000 and "perdues" in caplog.text


def test_pannes_passageres(reddit):
    client, pauses = _client(reddit)
    reddit.ajouter("hot", 1)
    reddit.incidents = [_rep(corps=JETON), requests.ConnectionError(), _rep(503), _rep(429, x_ratelimit_reset=42)]
    assert _noms(client.relever_actives(["a"])) == ["t3_1"] and pauses == [2, 4, 42]


def test_panne_durable(reddit):
    client, pauses = _client(reddit)
    reddit.incidents = [_rep(500)] * 5
    with pytest.raises(SourceError, match="5 essais"):
        client.relever_actives(["a"])
    assert len(pauses) == 4


def test_quota_epuise_attend_la_periode_suivante(reddit):
    client, pauses = _client(reddit)
    reddit.incidents = [_rep(corps=JETON), _rep(corps={"data": {}}, x_ratelimit_remaining="0.0", x_ratelimit_reset="77")]
    client.relever_actives(["a"])
    assert pauses == [77]


def test_jeton_renouvele_avant_expiration_ou_si_revoque(reddit):
    heure = [0.0]
    client, _ = _client(reddit, horloge=lambda: heure[0])
    client.relever_actives(["a"])
    heure[0] = 3550
    client.relever_actives(["a"])
    assert reddit.appels.count("access_token") == 2
    reddit.incidents = [_rep(401)]
    client.relever_actives(["a"])
    assert reddit.appels.count("access_token") == 3


@pytest.mark.parametrize("incidents, motif", [([_rep(401)], "identifiants"), ([_rep(corps=JETON), _rep(403)], "403.*hot")])
def test_refus_definitif(reddit, incidents, motif):
    client, pauses = _client(reddit)
    reddit.incidents = incidents
    with pytest.raises(SourceError, match=motif):
        client.relever_actives(["a"])
    assert not pauses


def test_memoire_limitee():
    m = Memoire(2)
    for i in "abc":
        m.ajouter(i)
    assert "a" not in m and "b" in m and "c" in m


def test_cadence_et_releve_des_discussions_actives():
    class Client:
        relever = staticmethod(lambda s: ["neuf"])
        relever_actives = staticmethod(lambda s: ["active"])

    pauses, heures = [], iter([0, 4, 30, 70, 70])  # le deuxième relevé dépasse l'intervalle
    lots = list(itertools.islice(surveiller(Client, ["a"], 30, 2, pauses.append, lambda: next(heures)), 3))
    assert lots == [["neuf"], ["neuf", "active"], ["neuf"]] and pauses == [26, 0]
