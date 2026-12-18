"""Reddit simulé, au format de l'API : permet d'essayer la chaîne sans compte développeur.

Les marques et les textes sont fictifs. Une discussion s'emballe à intervalle régulier : beaucoup de commentaires,
surtout négatifs, sur une batterie qui gonfle.
"""
from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

SUJETS = [("{m} battery life after six months", "Is anyone else happy with it?"), ("Thinking of switching to {m}", "Convince me."),
          ("{m} camera comparison", "Some samples from my weekend trip."), ("{m} update is rolling out", "")]
COMMENTAIRES = {
    "positif": ["Best phone I have ever owned, love it", "Camera is amazing for the price", "Support was great, fixed in a day"],
    "neutre": ["Which model do you have?", "Same here, got it last week", "Waiting for the next release"],
    "negatif": ["Terrible battery, dead by noon", "Worst update ever, everything is slow", "Screen broke after a week, awful quality"],
}
MARQUES = ["Baobab Phone", "Teranga Mobile"]
CRISE = ("Warning: my {m} battery is swelling", "It started last night. Very dangerous, stop using it!")
PERIODE_CRISE, DUREE_CRISE = 40, 8  # en relevés


class ClientDemo:
    """Même interface que ClientReddit ; chaque relevé avance l'horloge simulée de `pas` secondes."""

    def __init__(self, graine: int | None = None, debut: datetime | None = None, pas: float = 30):
        self.alea, self.instant, self.pas = random.Random(graine), debut or datetime.now(timezone.utc), pas
        self.numero, self.prochain, self.publications, self.crise = 0, int(self.instant.timestamp()) * 1000, [], None

    def _objet(self, kind: str, subreddit: str, **donnees) -> dict:
        self.prochain += 1
        cree = self.instant - timedelta(seconds=self.alea.uniform(0, self.pas))
        return {"kind": kind, "data": {"name": f"{kind}_{self.prochain:x}", "subreddit": subreddit, "created_utc": cree.timestamp(),
                                       "author": f"user{self.alea.randrange(800)}", "score": 1, **donnees}}

    def _publier(self, subreddit: str, modele: tuple[str, str]) -> dict:
        marque = self.alea.choice(MARQUES)
        titre, texte = (t.format(m=marque) for t in modele)
        publication = self._objet("t3", subreddit, title=titre, selftext=texte, num_comments=0)
        self.publications = [publication, *self.publications][:20]
        return publication

    def _commenter(self, publication: dict, poids: tuple[int, int, int]) -> dict:
        publication["data"]["num_comments"] += 1
        publication["data"]["score"] += self.alea.randrange(5)
        ton = self.alea.choices(list(COMMENTAIRES), poids)[0]
        return self._objet("t1", publication["data"]["subreddit"], body=self.alea.choice(COMMENTAIRES[ton]), link_id=publication["data"]["name"])

    def relever(self, subreddits: list[str]) -> list[dict]:
        self.numero, self.instant = self.numero + 1, self.instant + timedelta(seconds=self.pas)
        phase, lot = self.numero % PERIODE_CRISE, []
        if phase == PERIODE_CRISE // 2:
            self.crise = self._publier(subreddits[0], CRISE)
            lot.append(self.crise)
        if not self.publications or self.alea.random() < 0.4:
            lot.append(self._publier(self.alea.choice(subreddits), self.alea.choice(SUJETS)))
        lot += [self._commenter(self.alea.choice(self.publications), (4, 4, 2)) for _ in range(self.alea.randrange(2, 8))]
        if self.crise and PERIODE_CRISE // 2 <= phase < PERIODE_CRISE // 2 + DUREE_CRISE:
            lot += [self._commenter(self.crise, (1, 2, 12)) for _ in range(self.alea.randrange(25, 40))]
        # copie : le score d'une publication continue d'évoluer après son envoi
        return [{**o, "data": dict(o["data"])} for o in lot]

    def relever_actives(self, subreddits: list[str]) -> list[dict]:
        actives = sorted(self.publications, key=lambda p: -p["data"]["num_comments"])[:10]
        return [{**o, "data": dict(o["data"])} for o in actives]
