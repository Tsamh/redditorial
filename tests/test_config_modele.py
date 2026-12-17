from datetime import datetime, timezone

import pytest

from redditorial.config import ConfigError, charger_config
from redditorial.modele import normaliser, serialiser

INSTANT = datetime(2026, 12, 17, 12, tzinfo=timezone.utc)


def test_configuration_livree():
    cfg = charger_config(env={"REDDIT_CLIENT_SECRET": " secret ", "KINESIS_ENDPOINT": ""})
    assert cfg.subreddits and cfg.flux == "reddit-messages" and cfg.kinesis_endpoint is None
    assert cfg.client_secret == "secret" and "secret" not in repr(cfg)


@pytest.mark.parametrize("texte", ["collecte: {}", "collecte: {subreddits: [r/python]}", "collecte: {subreddits: [python], intervalle: 0}", "a: ["])
def test_configuration_refusee(tmp_path, texte):
    f = tmp_path / "c.yml"
    f.write_text(texte, encoding="utf-8")
    with pytest.raises(ConfigError):
        charger_config(f, env={})


def _publication(**d):
    return {"kind": "t3", "data": {"name": "t3_a", "title": " Un  titre ", "selftext": "[removed]", "created_utc": INSTANT.timestamp(),
                                   "author": "bob", "subreddit": "python", "score": 4, "num_comments": 2, "permalink": "/r/python/a", **d}}


def test_publication():
    m = normaliser(_publication(), INSTANT)
    assert (m["genre"], m["fil"], m["titre"], m["texte"], m["commentaires"]) == ("publication", "t3_a", "Un titre", "", 2)
    assert m["cree_le"] == m["releve_le"] == "2026-12-17T12:00:00Z" and m["lien"] == "https://www.reddit.com/r/python/a"
    assert m["auteur"] and b"bob" not in serialiser(m)


def test_commentaire_rattache_a_son_fil():
    m = normaliser({"kind": "t1", "data": {"name": "t1_b", "body": "ok", "link_id": "t3_a", "created_utc": 1, "author": "[deleted]"}}, INSTANT)
    assert (m["genre"], m["fil"], m["titre"], m["commentaires"], m["auteur"]) == ("commentaire", "t3_a", None, None, None)


@pytest.mark.parametrize("objet", [{}, {"kind": "t5", "data": {"name": "t5_x", "created_utc": 1}}, _publication(created_utc=None),
                                   _publication(title=""), {"kind": "t1", "data": {"name": "t1_b", "body": "[deleted]", "created_utc": 1}}])
def test_objet_inexploitable(objet):
    assert normaliser(objet, INSTANT) is None
