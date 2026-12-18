"""Analyse des messages : ton avec NLTK (VADER) et mots-clés avec spaCy. Les textes sont supposés en anglais."""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Iterable

MODELE = "en_core_web_sm"
SEUIL = 0.05        # seuil conseillé par les auteurs de VADER
# mots très fréquents dans les discussions, sans intérêt comme sujet
BANALS = {"anyone", "day", "edit", "guy", "lol", "lot", "month", "people", "person", "post", "reddit", "thing", "time", "today", "way", "week", "year"}
NETTOYAGES = [(re.compile(motif, re.M | re.S), par) for motif, par in [
    (r"```.*?(```|\Z)", " "),                   # blocs de code
    (r"^\s*(>|&gt;)[^\n]*", " "),               # citations : le ton est celui d'un autre message
    (r"!?\[([^\]]*)\]\([^)\s]*\)", r"\1"),      # liens Markdown : seul le libellé est gardé
    (r"https?://\S+|\b[ru]/\w+", " "),
    (r"[*_~`#^]+", ""),
]]


class AnalyseError(RuntimeError):
    """Modèle de langue ou lexique absent."""


@dataclass
class Resultat:
    sentiment: float
    ton: str
    mots: list[str]


def nettoyer(texte: str) -> str:
    for motif, par in NETTOYAGES:
        texte = motif.sub(par, texte)
    return "\n".join(filter(None, (" ".join(ligne.split()) for ligne in texte.splitlines())))


def qualifier(score: float) -> str:
    return "positif" if score >= SEUIL else "negatif" if score <= -SEUIL else "neutre"


def mots_cles(doc) -> list[str]:
    """Noms communs au singulier ; les noms propres qui se suivent restent groupés ("baobab phone")."""
    mots, propre = set(), []
    for token in [*doc, None]:
        if token is not None and token.pos_ == "PROPN" and token.text[0].isalnum():
            propre.append(token.lower_)
            if not token.is_sent_end:
                continue
            token = None
        if propre:
            mots.add(" ".join(propre[:4]))
            propre = []
        if token is not None and token.pos_ == "NOUN" and token.is_alpha and not token.is_stop:
            mots.add(token.lemma_.lower())
    return sorted(m for m in mots if 3 <= len(m) <= 80 and m not in BANALS)


class Analyseur:
    def __init__(self, lexique: dict[str, float] | None = None):
        import spacy
        from nltk.sentiment.vader import SentimentIntensityAnalyzer

        try:
            self.nlp = spacy.load(MODELE, exclude=["ner"])
        except OSError as exc:
            raise AnalyseError(f"modèle spaCy absent : pip install -r requirements-analyse.txt ({exc})") from exc
        try:
            self.vader = SentimentIntensityAnalyzer()
        except LookupError as exc:
            raise AnalyseError("lexique VADER absent : python -m nltk.downloader vader_lexicon") from exc
        self.vader.lexicon.update(lexique or {})

    def _sentiment(self, doc) -> float:
        """Moyenne des phrases qui expriment une opinion : sur un texte entier, VADER sature vite à -1 ou 1."""
        scores = [s for s in (self.vader.polarity_scores(p.text)["compound"] for p in doc.sents) if s]
        return round(sum(scores) / len(scores), 4) if scores else 0.0

    def analyser(self, messages: Iterable[dict]) -> list[Resultat]:
        textes = (nettoyer("\n".join(filter(None, (m.get("titre"), m.get("texte"))))) for m in messages)
        resultats = []
        for doc in self.nlp.pipe(textes, batch_size=64):
            score = self._sentiment(doc)
            resultats.append(Resultat(score, qualifier(score), mots_cles(doc)))
        return resultats
