"""Lecture de la configuration : fichier YAML, complété par les variables d'environnement."""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from dotenv import load_dotenv

RACINE = Path(__file__).resolve().parent.parent
CHEMIN_DEFAUT = RACINE / "config" / "redditorial.yml"
NOM_SUBREDDIT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_]{1,20}$")


class ConfigError(ValueError):
    """Configuration invalide."""


@dataclass
class Config:
    subreddits: list[str]
    intervalle: int = 30
    releve_actives: int = 10
    flux: str = "reddit-messages"
    partitions: int = 1
    kinesis_endpoint: str | None = None
    region: str = "eu-west-1"
    client_id: str = field(default="", repr=False)
    client_secret: str = field(default="", repr=False)
    user_agent: str = ""


def _positif(section: dict, nom: str, defaut: int) -> int:
    valeur = section.get(nom, defaut)
    if not isinstance(valeur, int) or isinstance(valeur, bool) or valeur < 1:
        raise ConfigError(f"{nom} : entier strictement positif attendu, reçu {valeur!r}")
    return valeur


def charger_config(chemin: str | Path | None = None, env: dict | None = None) -> Config:
    if env is None:
        load_dotenv(RACINE / ".env")  # les variables déjà définies (Docker) priment
        env = os.environ
    chemin = Path(chemin) if chemin else CHEMIN_DEFAUT
    try:
        brut = yaml.safe_load(chemin.read_text(encoding="utf-8")) or {}
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigError(f"fichier de configuration illisible : {chemin} ({exc})") from exc
    collecte, kinesis = brut.get("collecte") or {}, brut.get("kinesis") or {}
    subreddits = [str(s) for s in collecte.get("subreddits") or []]
    invalides = [s for s in subreddits if not NOM_SUBREDDIT.match(s)]
    if not subreddits or invalides:
        raise ConfigError(f"noms de subreddits attendus, sans le préfixe r/ : {invalides or 'liste vide'}")
    return Config(
        subreddits=subreddits,
        intervalle=_positif(collecte, "intervalle", Config.intervalle),
        releve_actives=_positif(collecte, "releve_actives", Config.releve_actives),
        flux=env.get("KINESIS_FLUX") or kinesis.get("flux") or Config.flux,
        partitions=_positif(kinesis, "partitions", Config.partitions),
        kinesis_endpoint=env.get("KINESIS_ENDPOINT") or None,
        region=env.get("AWS_DEFAULT_REGION") or Config.region,
        client_id=(env.get("REDDIT_CLIENT_ID") or "").strip(),
        client_secret=(env.get("REDDIT_CLIENT_SECRET") or "").strip(),
        user_agent=(env.get("REDDIT_USER_AGENT") or "").strip(),
    )
