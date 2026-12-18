"""Traitement : lit le flux Kinesis, analyse les messages et les enregistre dans PostgreSQL.

Utilisation :
    python -m redditorial.consommateur                # sans fin
    python -m redditorial.consommateur --une-fois     # s'arrête quand tout le flux a été lu
"""
from __future__ import annotations

import argparse
import json
import logging
import signal
import time
from datetime import datetime
from typing import Callable

import psycopg
from botocore.exceptions import BotoCoreError, ClientError

from .analyse import AnalyseError, Analyseur
from .base import Base, BaseError
from .config import ConfigError, charger_config
from .producteur import client_kinesis, preparer_flux

log = logging.getLogger("redditorial")
LOT = 500
PAUSE = 1.0             # Kinesis limite la lecture à 5 appels par seconde et par partition
ACTUALISATION = 60.0    # recherche de nouvelles partitions
PURGE = 3600.0


def _nettoyer(texte: str) -> str:
    """PostgreSQL refuse le caractère nul et les demi-caractères UTF-16, que JSON autorise."""
    return texte.replace("\x00", "").encode("utf-8", "ignore").decode("utf-8")


def decoder(donnees: bytes) -> dict:
    """Message vérifié ; ValueError décrit le défaut."""
    try:
        m = json.loads(donnees.decode("utf-8"))
    except ValueError as exc:
        raise ValueError(f"JSON illisible : {exc}") from exc
    if not isinstance(m, dict):
        raise ValueError("objet JSON attendu")
    m = {cle: _nettoyer(v) if isinstance(v, str) else v for cle, v in m.items()}
    for champ in ("id", "fil", "texte"):
        if not isinstance(m.get(champ), str):
            raise ValueError(f"{champ} : texte attendu")
    if m.get("genre") not in ("publication", "commentaire"):
        raise ValueError(f"genre inconnu : {m.get('genre')!r}")
    if not all(type(n) is int and abs(n) < 2**31 for n in (m.get("score"), m.get("commentaires") or 0)):
        raise ValueError("score et commentaires : entiers attendus")
    for champ in ("cree_le", "releve_le"):
        try:
            datetime.strptime(m.get(champ), "%Y-%m-%dT%H:%M:%SZ")
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{champ} : date invalide") from exc
    return m


class Consommateur:
    def __init__(self, kinesis, base: Base, analyseur, flux: str):
        self.kinesis, self.base, self.analyseur, self.flux = kinesis, base, analyseur, flux
        # un flux supprimé puis recréé (LocalStack redémarré) porte le même nom : sa date de création le distingue
        resume = kinesis.describe_stream_summary(StreamName=flux)["StreamDescriptionSummary"]
        self.cle = f"{flux}@{int(resume['StreamCreationTimestamp'].timestamp())}"
        self.iterateurs: dict[str, str] = {}

    def _ouvrir(self, partition: str, sequence: str | None) -> str:
        depart = {"ShardIteratorType": "AFTER_SEQUENCE_NUMBER", "StartingSequenceNumber": sequence} if sequence else {"ShardIteratorType": "TRIM_HORIZON"}
        return self.kinesis.get_shard_iterator(StreamName=self.flux, ShardId=partition, **depart)["ShardIterator"]

    def actualiser(self) -> None:
        """Ouvre les partitions à lire. Après une division, les nouvelles attendent la fin de leur parente : l'ordre est conservé."""
        pages = self.kinesis.get_paginator("list_shards").paginate(StreamName=self.flux)
        partitions = {p["ShardId"]: p for page in pages for p in page["Shards"]}
        positions = self.base.positions(self.cle)
        finies = {nom for nom, (_, terminee) in positions.items() if terminee}
        for nom, p in partitions.items():
            parentes = {p.get("ParentShardId"), p.get("AdjacentParentShardId")} & partitions.keys()
            if nom not in self.iterateurs and nom not in finies and parentes <= finies:
                self.iterateurs[nom] = self._ouvrir(nom, positions.get(nom, (None, False))[0])
                log.info("lecture de la partition %s", nom)

    def traiter(self, partition: str, enregistrements: list[dict]) -> None:
        messages, rejets = [], []
        for e in enregistrements:
            try:
                messages.append(decoder(e["Data"]))
            except ValueError as exc:
                contenu = e["Data"].decode("utf-8", "replace").replace("\x00", "")
                rejets.append({"sequence": e["SequenceNumber"], "raison": str(exc), "contenu": contenu})
        for m, r in zip(messages, self.analyseur.analyser(messages)):
            m.update(sentiment=r.sentiment, ton=r.ton, mots=r.mots)
        self.base.enregistrer(self.cle, partition, enregistrements[-1]["SequenceNumber"], messages, rejets)
        log.info("%s : %d messages enregistrés, %d rejetés", partition, len(messages), len(rejets))

    def tour(self) -> bool:
        """Une lecture de chaque partition ; vrai s'il reste des messages à lire tout de suite."""
        reste = False
        for partition, iterateur in list(self.iterateurs.items()):
            try:
                rep = self.kinesis.get_records(ShardIterator=iterateur, Limit=LOT)
            except self.kinesis.exceptions.ExpiredIteratorException:  # valable 5 minutes
                self.iterateurs[partition] = self._ouvrir(partition, self.base.positions(self.cle).get(partition, (None, False))[0])
                reste = True
                continue
            except self.kinesis.exceptions.ProvisionedThroughputExceededException:
                log.warning("%s : débit de lecture dépassé, nouvel essai au prochain tour", partition)
                reste = True
                continue
            if rep["Records"]:
                self.traiter(partition, rep["Records"])
            if rep.get("NextShardIterator"):
                self.iterateurs[partition] = rep["NextShardIterator"]
                # une réponse vide n'est pas la fin du flux : le retard indique s'il reste des messages
                reste |= bool(rep["Records"]) or rep.get("MillisBehindLatest", 0) > 0
            else:
                self.base.terminer(self.cle, partition)
                del self.iterateurs[partition]
                self.actualiser()
                reste = True
        return reste

    def lancer(self, une_fois: bool = False, retention: int | None = None, dormir: Callable[[float], None] = time.sleep,
               horloge: Callable[[], float] = time.monotonic) -> None:
        actualisation = purge = float("-inf")
        while True:
            if horloge() - actualisation >= ACTUALISATION:
                self.actualiser()
                actualisation = horloge()
            if retention and horloge() - purge >= PURGE:
                log.info("purge : %d messages de plus de %d jours supprimés", self.base.purger(retention), retention)
                purge = horloge()
            if not self.tour() and une_fois:
                return
            dormir(PAUSE)


def _arreter(*_):
    raise KeyboardInterrupt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Analyse des messages du flux Kinesis vers PostgreSQL")
    parser.add_argument("--une-fois", action="store_true", help="s'arrêter quand tout le flux a été lu")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    signal.signal(signal.SIGTERM, _arreter)  # docker stop
    base = None
    try:
        cfg = charger_config()
        analyseur = Analyseur(cfg.lexique)
        base = Base(cfg.base_url)
        kinesis = client_kinesis(cfg)
        preparer_flux(kinesis, cfg.flux, cfg.partitions)
        Consommateur(kinesis, base, analyseur, cfg.flux).lancer(args.une_fois, cfg.retention_jours)
    except KeyboardInterrupt:
        return 0
    except (ConfigError, AnalyseError, BaseError, psycopg.Error, BotoCoreError, ClientError) as exc:
        log.error("%s", exc)
        return 1
    finally:
        if base:
            base.fermer()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
