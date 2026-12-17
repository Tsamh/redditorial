"""Collecte par l'API officielle de Reddit (OAuth, lecture seule).

Reddit ne propose pas de flux continu : les dernières publications et les derniers commentaires sont relevés à
intervalle régulier. La pagination remonte jusqu'au premier message déjà vu, ce qui rattrape un pic d'activité.
"""
from __future__ import annotations

import logging
import time
from collections import OrderedDict
from typing import Callable, Iterator

import requests

log = logging.getLogger("redditorial")
URL_JETON = "https://www.reddit.com/api/v1/access_token"
URL_API = "https://oauth.reddit.com"
PAGE, PAGES_MAX = 100, 10       # l'API ne donne pas accès au-delà des 1000 derniers éléments
ESSAIS = 5


class SourceError(RuntimeError):
    """Erreur définitive : identifiants refusés, subreddit inaccessible, ou service toujours en panne."""


class Memoire:
    """Identifiants déjà vus, en nombre limité : les plus anciens sont oubliés."""

    def __init__(self, capacite: int = 20_000):
        self.capacite, self._vus = capacite, OrderedDict()

    def __contains__(self, identifiant: str) -> bool:
        return identifiant in self._vus

    def ajouter(self, identifiant: str) -> None:
        self._vus[identifiant] = None
        if len(self._vus) > self.capacite:
            self._vus.popitem(last=False)


class ClientReddit:
    def __init__(self, client_id: str, client_secret: str, user_agent: str, session: requests.Session | None = None,
                 dormir: Callable[[float], None] = time.sleep, horloge: Callable[[], float] = time.monotonic):
        if not (client_id and client_secret and user_agent):
            raise SourceError("REDDIT_CLIENT_ID, REDDIT_CLIENT_SECRET et REDDIT_USER_AGENT sont nécessaires : renseigner .env ou utiliser --demo")
        self.session = session or requests.Session()
        self.session.headers["User-Agent"] = user_agent
        self.identifiants, self.dormir, self.horloge = (client_id, client_secret), dormir, horloge
        self.jeton, self.expiration = "", 0.0
        self.vus: dict[str, Memoire] = {}  # une mémoire par liste : publications et commentaires

    def _renouveler_jeton(self) -> None:
        rep = self._envoyer("POST", URL_JETON, auth=self.identifiants, data={"grant_type": "client_credentials"})
        corps = rep.json() if rep.ok else {}
        if not corps.get("access_token"):
            raise SourceError(f"identifiants refusés par Reddit (HTTP {rep.status_code})")
        # renouvelé une minute avant la fin annoncée
        self.jeton, self.expiration = corps["access_token"], self.horloge() + corps.get("expires_in", 3600) - 60

    def _envoyer(self, methode: str, url: str, **options) -> requests.Response:
        """Nouvel essai, avec une attente doublée à chaque fois, si le réseau ou le serveur est en panne."""
        for essai in range(ESSAIS):
            try:
                rep = self.session.request(methode, url, timeout=30, **options)
                if rep.status_code != 429 and rep.status_code < 500:
                    return rep
                raison, attente = f"HTTP {rep.status_code}", _secondes(rep, "retry-after") or _secondes(rep, "x-ratelimit-reset")
            except requests.RequestException as exc:
                raison, attente = type(exc).__name__, None
            if essai < ESSAIS - 1:
                attente = min(attente or 2 ** (essai + 1), 600)
                log.warning("Reddit indisponible (%s), nouvel essai dans %.0f s", raison, attente)
                self.dormir(attente)
        raise SourceError(f"Reddit injoignable après {ESSAIS} essais ({raison})")

    def _lire(self, chemin: str, **parametres) -> dict:
        for tentative in (1, 2):
            if not self.jeton or self.horloge() >= self.expiration:
                self._renouveler_jeton()
            rep = self._envoyer("GET", URL_API + chemin, params={"limit": PAGE, "raw_json": 1, **parametres},
                                headers={"Authorization": f"Bearer {self.jeton}"})
            if rep.status_code != 401 or tentative == 2:
                break
            self.jeton = ""  # jeton révoqué avant sa date : un seul nouvel essai
        if not rep.ok:
            raise SourceError(f"lecture refusée par Reddit (HTTP {rep.status_code}) : {chemin}")
        # quota presque épuisé : attendre la période suivante évite un refus
        restantes = _secondes(rep, "x-ratelimit-remaining")
        if restantes is not None and restantes < 2:
            self.dormir(_secondes(rep, "x-ratelimit-reset") or 60)
        return rep.json().get("data") or {}

    def _nouveautes(self, chemin: str) -> list[dict]:
        premier = chemin not in self.vus
        vus = self.vus.setdefault(chemin, Memoire())
        trouves, suite = {}, None
        for _ in range(PAGES_MAX):
            donnees = self._lire(chemin, **({"after": suite} if suite else {}))
            objets = donnees.get("children") or []
            neufs = [o for o in objets if o["data"]["name"] not in vus]
            trouves.update((o["data"]["name"], o) for o in neufs)  # la pagination glisse si un message arrive entre deux pages
            suite = donnees.get("after")
            # au premier relevé, une page suffit : le but n'est pas de charger l'historique
            if premier or len(neufs) < len(objets) or not suite:
                break
        else:
            log.warning("%s : plus de %d nouveautés depuis le dernier relevé, certaines sont perdues", chemin, PAGE * PAGES_MAX)
        for identifiant in trouves:
            vus.ajouter(identifiant)
        return list(trouves.values())

    def relever(self, subreddits: list[str]) -> list[dict]:
        """Publications et commentaires apparus depuis l'appel précédent, du plus ancien au plus récent."""
        groupe = "/r/" + "+".join(subreddits)
        nouveaux = self._nouveautes(groupe + "/new") + self._nouveautes(groupe + "/comments")
        return sorted(nouveaux, key=lambda o: o["data"].get("created_utc") or 0)

    def relever_actives(self, subreddits: list[str]) -> list[dict]:
        """Discussions en vue, déjà collectées ou non : leur score et leur nombre de commentaires sont actualisés."""
        return self._lire("/r/" + "+".join(subreddits) + "/hot").get("children") or []


def surveiller(client, subreddits: list[str], intervalle: float, releve_actives: int,
               dormir: Callable[[float], None] = time.sleep, horloge: Callable[[], float] = time.monotonic) -> Iterator[list[dict]]:
    """Relevés sans fin, un lot à la fois."""
    numero = 0
    while True:
        debut, numero = horloge(), numero + 1
        lot = client.relever(subreddits)
        if numero % releve_actives == 0:
            lot += client.relever_actives(subreddits)
        yield lot
        dormir(max(0, intervalle - (horloge() - debut)))


def _secondes(rep: requests.Response, entete: str) -> float | None:
    try:
        return float(rep.headers[entete])
    except (KeyError, ValueError):
        return None
