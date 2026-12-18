-- Appliqué à chaque démarrage du consommateur : toutes les instructions peuvent être rejouées.

CREATE TABLE IF NOT EXISTS messages (
    id           text PRIMARY KEY,
    genre        text NOT NULL CHECK (genre IN ('publication', 'commentaire')),
    fil          text NOT NULL,
    subreddit    text,
    titre        text,
    texte        text NOT NULL,
    auteur       text,                 -- empreinte, jamais le nom du compte
    cree_le      timestamptz NOT NULL,
    releve_le    timestamptz NOT NULL,
    score        integer NOT NULL,
    commentaires integer,
    lien         text,
    sentiment    real NOT NULL,        -- de -1 (négatif) à 1 (positif)
    ton          text NOT NULL CHECK (ton IN ('positif', 'neutre', 'negatif'))
);
CREATE INDEX IF NOT EXISTS messages_cree_le ON messages (cree_le);
CREATE INDEX IF NOT EXISTS messages_releve_le ON messages (releve_le);

-- Évolution du score et du nombre de commentaires des publications
CREATE TABLE IF NOT EXISTS releves (
    message_id   text NOT NULL REFERENCES messages ON DELETE CASCADE,
    releve_le    timestamptz NOT NULL,
    score        integer NOT NULL,
    commentaires integer NOT NULL,
    PRIMARY KEY (message_id, releve_le)
);

CREATE TABLE IF NOT EXISTS mots_cles (
    message_id text NOT NULL REFERENCES messages ON DELETE CASCADE,
    mot        text NOT NULL,
    PRIMARY KEY (message_id, mot)
);

-- Avancement de la lecture du flux, écrit dans la même transaction que les messages
CREATE TABLE IF NOT EXISTS positions (
    flux      text NOT NULL,
    partition text NOT NULL,
    sequence  text,
    terminee  boolean NOT NULL DEFAULT false,
    maj_le    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (flux, partition)
);

-- Messages illisibles, gardés pour diagnostic
CREATE TABLE IF NOT EXISTS rejets (
    flux      text NOT NULL,
    partition text NOT NULL,
    sequence  text NOT NULL,
    raison    text NOT NULL,
    contenu   text NOT NULL,
    recu_le   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (flux, partition, sequence)
);

CREATE OR REPLACE VIEW activite_minute AS
SELECT date_trunc('minute', cree_le) AS minute,
       subreddit,
       count(*) AS messages,
       count(DISTINCT auteur) AS auteurs,
       avg(sentiment) AS sentiment,
       avg((ton = 'negatif')::int) AS part_negative
FROM messages
GROUP BY 1, 2;

-- Commentaires des 10 dernières minutes, comparés au rythme de l'heure précédente
CREATE OR REPLACE VIEW fils_actifs AS
WITH rythme AS (
    SELECT fil,
           max(subreddit) AS subreddit,
           count(*) FILTER (WHERE recent) AS recents,
           count(*) FILTER (WHERE NOT recent) / 6.0 AS habituels,
           count(DISTINCT auteur) FILTER (WHERE recent) AS auteurs,
           avg(sentiment) FILTER (WHERE recent) AS sentiment,
           avg((ton = 'negatif')::int) FILTER (WHERE recent) AS part_negative
    FROM (SELECT *, cree_le > now() - interval '10 minutes' AS recent FROM messages
          WHERE genre = 'commentaire' AND cree_le > now() - interval '70 minutes') c
    GROUP BY fil
)
SELECT r.fil,
       coalesce(p.titre, r.fil) AS titre,       -- la publication peut être antérieure à la collecte
       r.subreddit,
       p.lien,
       r.recents,
       round(r.recents / greatest(r.habituels, 1), 1) AS acceleration,
       r.auteurs,
       r.sentiment,
       r.part_negative
FROM rythme r
LEFT JOIN messages p ON p.id = r.fil
WHERE r.recents > 0;

-- Un fil s'emballe s'il accélère nettement ET si de nombreux comptes y participent
CREATE OR REPLACE VIEW fils_en_alerte AS
SELECT *, CASE WHEN part_negative >= 0.5 THEN 'polémique' ELSE 'engouement' END AS motif
FROM fils_actifs
WHERE recents >= 20 AND acceleration >= 3 AND auteurs >= 10;

-- Mots de la dernière heure, comparés à la moyenne horaire des 24 heures précédentes
CREATE OR REPLACE VIEW tendances AS
SELECT *, round(recents / (habituels + 1), 1) AS progression
FROM (
    SELECT k.mot,
           count(*) FILTER (WHERE m.cree_le > now() - interval '1 hour') AS recents,
           count(*) FILTER (WHERE m.cree_le <= now() - interval '1 hour') / 24.0 AS habituels,
           avg(m.sentiment) FILTER (WHERE m.cree_le > now() - interval '1 hour') AS sentiment
    FROM mots_cles k
    JOIN messages m ON m.id = k.message_id
    WHERE m.cree_le > now() - interval '25 hours'
    GROUP BY k.mot
) t
WHERE recents >= 5;
