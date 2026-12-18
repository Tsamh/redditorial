"""Message échangé dans Kinesis : une publication ou un commentaire, sous une forme commune."""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone

EFFACES = {"[deleted]", "[removed]", ""}


def _iso(secondes: float) -> str:
    return datetime.fromtimestamp(secondes, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def normaliser(objet: dict, releve_le: datetime) -> dict | None:
    """Convertit un objet de l'API (t3 = publication, t1 = commentaire) ; None s'il est inexploitable.

    Le score et le nombre de commentaires évoluent : `releve_le` date la mesure.
    """
    donnees, genre = objet.get("data") or {}, {"t3": "publication", "t1": "commentaire"}.get(objet.get("kind"))
    identifiant, cree = donnees.get("name"), donnees.get("created_utc")
    if not genre or not identifiant or isinstance(cree, bool) or not isinstance(cree, (int, float)):
        return None
    publication = genre == "publication"
    titre = " ".join((donnees.get("title") or "").split()) if publication else None
    texte = (donnees.get("selftext" if publication else "body") or "").strip()
    texte = "" if texte in EFFACES else texte
    if not (titre or texte):
        return None
    auteur = donnees.get("author")
    return {
        "id": identifiant,
        "genre": genre,
        # une publication ouvre son propre fil ; un commentaire est rattaché à la publication commentée
        "fil": identifiant if publication else donnees.get("link_id") or identifiant,
        "subreddit": donnees.get("subreddit"),
        "titre": titre,
        "texte": texte,
        # l'auteur sert seulement à compter des comptes distincts : son nom n'est pas conservé
        "auteur": hashlib.sha256(auteur.encode()).hexdigest()[:16] if auteur and auteur not in EFFACES else None,
        "cree_le": _iso(cree),
        "releve_le": _iso(releve_le.timestamp()),
        "score": int(donnees.get("score") or 0),
        "commentaires": int(donnees.get("num_comments") or 0) if publication else None,
        "lien": "https://www.reddit.com" + donnees["permalink"] if donnees.get("permalink") else None,
    }


def serialiser(message: dict) -> bytes:
    return json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8", "replace")
