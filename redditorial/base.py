"""Stockage PostgreSQL : messages, mots-clés et position de lecture sont écrits dans une même transaction."""
from __future__ import annotations

from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

SCHEMA = Path(__file__).resolve().parent.parent / "sql" / "schema.sql"
VERROU = 7_263_348_231  # identifiant arbitraire, propre à ce projet

# un relevé plus ancien que celui en base (message relu) ne remplace rien
MESSAGES = """
INSERT INTO messages
SELECT * FROM jsonb_populate_recordset(NULL::messages, %s)
ON CONFLICT (id) DO UPDATE SET
    titre = EXCLUDED.titre, texte = EXCLUDED.texte, auteur = EXCLUDED.auteur, releve_le = EXCLUDED.releve_le,
    score = EXCLUDED.score, commentaires = EXCLUDED.commentaires, lien = EXCLUDED.lien,
    sentiment = EXCLUDED.sentiment, ton = EXCLUDED.ton
WHERE messages.releve_le <= EXCLUDED.releve_le
RETURNING id
"""
RELEVES = """
INSERT INTO releves
SELECT id, releve_le, score, commentaires FROM jsonb_populate_recordset(NULL::messages, %s)
WHERE genre = 'publication' AND commentaires IS NOT NULL
ON CONFLICT DO NOTHING
"""
POSITION = """
INSERT INTO positions (flux, partition, sequence, terminee) VALUES (%s, %s, %s, %s)
ON CONFLICT (flux, partition) DO UPDATE SET
    sequence = coalesce(EXCLUDED.sequence, positions.sequence), terminee = EXCLUDED.terminee, maj_le = now()
"""


class BaseError(RuntimeError):
    """La base ne peut pas être utilisée."""


class Base:
    def __init__(self, url: str):
        self.cnx = psycopg.connect(url, autocommit=True, connect_timeout=10)
        # deux consommateurs liraient les mêmes messages et feraient reculer la position
        if not self.cnx.execute("SELECT pg_try_advisory_lock(%s)", (VERROU,)).fetchone()[0]:
            self.cnx.close()
            raise BaseError("un autre consommateur utilise déjà cette base")
        with self.cnx.transaction():
            self.cnx.execute(SCHEMA.read_text(encoding="utf-8"))

    def positions(self, flux: str) -> dict[str, tuple[str | None, bool]]:
        lignes = self.cnx.execute("SELECT partition, sequence, terminee FROM positions WHERE flux = %s", (flux,))
        return {partition: (sequence, terminee) for partition, sequence, terminee in lignes}

    def enregistrer(self, flux: str, partition: str, sequence: str, messages: list[dict], rejets: list[dict]) -> None:
        """`messages` : message Kinesis complété par sentiment, ton et mots."""
        recents: dict[str, dict] = {}
        for m in messages:
            if m["id"] not in recents or m["releve_le"] >= recents[m["id"]]["releve_le"]:
                recents[m["id"]] = m
        with self.cnx.transaction(), self.cnx.cursor() as cur:
            # ordre fixe des lignes ; un identifiant ne peut apparaître qu'une fois par instruction
            ecrits = [i for i, in cur.execute(MESSAGES, (Jsonb(list(recents.values())),))]
            cur.execute(RELEVES, (Jsonb(messages),))
            cur.execute("DELETE FROM mots_cles WHERE message_id = ANY(%s)", (ecrits,))
            couples = [(i, mot) for i in ecrits for mot in recents[i]["mots"]]
            cur.execute("INSERT INTO mots_cles SELECT * FROM unnest(%s::text[], %s::text[])",
                        ([i for i, _ in couples], [mot for _, mot in couples]))
            cur.executemany("INSERT INTO rejets (flux, partition, sequence, raison, contenu) VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                            [(flux, partition, r["sequence"], r["raison"], r["contenu"]) for r in rejets])
            cur.execute(POSITION, (flux, partition, sequence, False))

    def terminer(self, flux: str, partition: str) -> None:
        self.cnx.execute(POSITION, (flux, partition, None, True))

    def purger(self, jours: int) -> int:
        with self.cnx.transaction():
            self.cnx.execute("DELETE FROM rejets WHERE recu_le < now() - make_interval(days => %s)", (jours,))
            return self.cnx.execute("DELETE FROM messages WHERE releve_le < now() - make_interval(days => %s)", (jours,)).rowcount

    def fermer(self) -> None:
        self.cnx.close()
