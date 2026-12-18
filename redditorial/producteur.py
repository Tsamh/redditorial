"""Ingestion : messages Reddit (API ou simulation) vers un flux Kinesis.

Utilisation :
    python -m redditorial.producteur                  # subreddits de la configuration, identifiants dans .env
    python -m redditorial.producteur --demo           # discussions simulées
"""
from __future__ import annotations

import argparse
import logging
import signal
import time
from datetime import datetime, timezone
from typing import Callable, Iterable

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from .config import Config, ConfigError, charger_config
from .demo import ClientDemo
from .modele import normaliser, serialiser
from .source_reddit import ClientReddit, SourceError, surveiller

log = logging.getLogger("redditorial")
LOT_MAX, OCTETS_MAX = 500, 4_500_000   # limites de PutRecords : 500 messages et 5 Mo
ESSAIS = 6


class PublicationError(RuntimeError):
    """Des messages sont toujours refusés par Kinesis après plusieurs essais."""


def client_kinesis(cfg: Config):
    return boto3.client("kinesis", endpoint_url=cfg.kinesis_endpoint, region_name=cfg.region)


def preparer_flux(kinesis, nom: str, partitions: int) -> None:
    """Crée le flux s'il n'existe pas, puis attend qu'il soit actif."""
    try:
        kinesis.create_stream(StreamName=nom, ShardCount=partitions)
        log.info("flux %s créé", nom)
    except kinesis.exceptions.ResourceInUseException:
        pass
    kinesis.get_waiter("stream_exists").wait(StreamName=nom, WaiterConfig={"Delay": 2, "MaxAttempts": 30})


def decouper(messages: Iterable[dict]) -> Iterable[list[dict]]:
    """Lots conformes aux limites de Kinesis. La clé est le fil : une discussion reste dans une même partition."""
    lot, octets = [], 0
    for m in messages:
        donnees = {"Data": serialiser(m), "PartitionKey": m["fil"]}
        taille = len(donnees["Data"]) + len(donnees["PartitionKey"])
        if lot and (len(lot) == LOT_MAX or octets + taille > OCTETS_MAX):
            yield lot
            lot, octets = [], 0
        lot.append(donnees)
        octets += taille
    if lot:
        yield lot


def publier(kinesis, flux: str, messages: Iterable[dict], dormir: Callable[[float], None] = time.sleep) -> int:
    """PutRecords peut n'accepter qu'une partie du lot : seuls les messages refusés sont renvoyés."""
    total = 0
    for lot in decouper(messages):
        for essai in range(ESSAIS):
            rep = kinesis.put_records(StreamName=flux, Records=lot)
            refuses = [m for m, r in zip(lot, rep["Records"]) if r.get("ErrorCode")]
            total += len(lot) - len(refuses)
            if not refuses:
                break
            lot = refuses
            if essai < ESSAIS - 1:
                dormir(0.2 * 2 ** essai)
        else:
            raise PublicationError(f"{len(lot)} messages refusés par Kinesis après {ESSAIS} essais")
    return total


def _arreter(*_):
    raise KeyboardInterrupt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Discussions Reddit vers Kinesis")
    parser.add_argument("--demo", action="store_true", help="discussions simulées, sans compte développeur")
    parser.add_argument("--releves", type=int, default=0, help="s'arrêter après ce nombre de relevés (0 = sans fin)")
    parser.add_argument("--intervalle", type=float, help="secondes entre deux relevés (remplace la configuration)")
    args = parser.parse_args(argv)
    if args.intervalle is not None and args.intervalle < 0:
        parser.error("--intervalle doit être positif")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    signal.signal(signal.SIGTERM, _arreter)  # docker stop
    try:
        cfg = charger_config()
        intervalle = cfg.intervalle if args.intervalle is None else args.intervalle
        # l'horloge simulée suit l'horloge réelle : les messages ne sont jamais datés du futur
        source = ClientDemo(pas=intervalle) if args.demo else ClientReddit(cfg.client_id, cfg.client_secret, cfg.user_agent)
        kinesis = client_kinesis(cfg)
        preparer_flux(kinesis, cfg.flux, cfg.partitions)
        for numero, lot in enumerate(surveiller(source, cfg.subreddits, intervalle, cfg.releve_actives), 1):
            instant = datetime.now(timezone.utc)
            messages = [m for m in (normaliser(o, instant) for o in lot) if m]
            log.info("relevé %d : %d messages publiés, %d ignorés", numero, publier(kinesis, cfg.flux, messages), len(lot) - len(messages))
            if numero == args.releves:
                break
    except KeyboardInterrupt:
        return 0
    except (ConfigError, SourceError, PublicationError, BotoCoreError, ClientError) as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
