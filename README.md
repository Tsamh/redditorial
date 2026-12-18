# redditorial

> **Reddit + éditorial** : la une des discussions qui comptent. Ce pipeline relève en continu les messages de
> plusieurs communautés Reddit pour repérer les sujets qui montent et le ton des échanges.

## Contexte

Un cabinet d'études de marché veut savoir ce que les consommateurs disent spontanément d'un produit, et le
savoir tôt : une discussion qui s'emballe annonce souvent une polémique ou un succès avant les enquêtes
classiques.

## Architecture

```mermaid
flowchart LR
    R[API Reddit] --> P[Producteur Python]
    D[Simulateur<br/>hors ligne] --> P
    P --> K[(Amazon Kinesis<br/>LocalStack en local)]
    K --> C[Consommateur<br/>spaCy - NLTK]
    C --> B[(PostgreSQL)]
    B --> G[Grafana<br/>tableau de bord et alertes]
```

## Technologies

| Étape | Choix | Pourquoi |
|---|---|---|
| Collecte | **API Reddit** (OAuth) - requests | source officielle ; Pushshift n'est plus ouvert au public |
| Transport | **Amazon Kinesis** - boto3 | flux géré, relecture possible ; LocalStack le remplace en local |
| Analyse | **spaCy** et **NLTK** | mots-clés par analyse grammaticale, sentiment adapté aux messages courts |
| Stockage | **PostgreSQL** | mise à jour des scores et requêtes par période |
| Visualisation et alertes | **Grafana** | alertes sur requête SQL, sans service supplémentaire |

## Démarrage

Avec Docker, sans aucun compte : des discussions simulées alimentent la chaîne complète.

```bash
docker compose up -d --build
```

Le tableau de bord est sur http://localhost:3000 (compte `admin`, mot de passe `admin`), dossier *redditorial*.
Après quelques minutes, une discussion sur une batterie qui gonfle s'emballe et déclenche l'alerte
"Polémique en cours".

Pour de vraies discussions :

1. choisir les communautés dans `config/redditorial.yml` ;
2. créer une application de type "script" sur Reddit ;
3. copier `.env.example` en `.env`, renseigner les variables `REDDIT_*` et laisser `PRODUCTEUR_OPTIONS=` vide ;
4. relancer `docker compose up -d`.

L'usage des données doit respecter les conditions de l'API de Reddit.

<details>
<summary>Lancement sans Docker</summary>

Python 3.10 à 3.12, un service Kinesis (LocalStack sur `localhost:4566`, ou AWS) et PostgreSQL 14 ou plus récent.

```bash
pip install -r requirements-analyse.txt
python -m nltk.downloader vader_lexicon
cp .env.example .env
python -m redditorial.producteur --demo --intervalle 5
python -m redditorial.consommateur              # dans un second terminal
```

</details>

## Tableau de bord et alertes

Le tableau montre le volume par communauté, le ton des messages, les discussions les plus actives, les
mots-clés en progression et l'évolution des publications suivies. Trois alertes sont évaluées chaque minute :

| Alerte | Condition |
|---|---|
| Polémique en cours | au moins 20 commentaires en 10 minutes, de 10 comptes ou plus, 3 fois le rythme de l'heure précédente, et une majorité de commentaires négatifs |
| Discussion qui s'emballe | mêmes seuils, sans majorité négative |
| Collecte interrompue | aucune donnée fraîche depuis 15 minutes |

Les alertes sont visibles dans Grafana. Pour les recevoir par e-mail, Slack ou webhook, ajouter un point de
contact dans *Alerting*. Les seuils sont dans la vue `fils_en_alerte` de `sql/schema.sql`.

## Choix techniques

- **Rattrapage** : chaque relevé remonte les pages jusqu'au premier message déjà vu. L'API ne donne accès
  qu'aux 1000 derniers éléments : un pic plus grand est signalé dans le journal.
- **Engagement à jour** : les discussions les plus actives sont relues régulièrement, car leur score et leur
  nombre de commentaires évoluent après la première collecte.
- **Quotas** : les en-têtes de l'API sont suivis pour attendre avant d'être refusé.
- **Envoi partiel** : Kinesis peut n'accepter qu'une partie d'un lot ; seuls les messages refusés sont renvoyés.
- **Reprise exacte** : la position de lecture est enregistrée dans la même transaction que les messages. Après
  un arrêt brutal, le consommateur repart au bon endroit, sans perte ni doublon.
- **Messages illisibles** : ils sont mis de côté dans la table `rejets`, sans bloquer la lecture.
- **Division de partitions** : les nouvelles partitions sont lues après la fin de leur parente, ce qui conserve
  l'ordre des messages.
- **Ton d'un texte long** : moyenne des phrases qui expriment une opinion, car VADER sature sur un texte entier.
  Les citations sont retirées, et le lexique se complète dans la configuration.
- **Emballement** : un fil est comparé à son propre rythme, et plusieurs comptes doivent y participer ; un débat
  entre deux personnes ne déclenche rien.
- **Accès limité** : Grafana se connecte avec un compte PostgreSQL en lecture seule.
- **Vie privée** : le nom de l'auteur est remplacé par une empreinte, et les messages effacés sont ignorés.
  Les messages sont supprimés 90 jours après leur dernier relevé (`retention_jours`).

## Limites

- L'analyse du ton et des mots-clés suppose des messages en anglais ; VADER ne saisit pas l'ironie.
- Un seul consommateur peut écrire dans la base à la fois : un verrou empêche d'en lancer un second.

## Tests

```bash
pip install -r requirements-dev.txt
pytest
```

L'API Reddit est simulée avec sa pagination et ses pannes, et Kinesis est émulé par moto. Le stockage, les vues et
les requêtes de Grafana sont testés sur un vrai PostgreSQL : un serveur embarqué (Python 3.10 à 3.12), ou la base
jetable désignée par `TEST_DATABASE_URL`. Les tests d'analyse demandent le lexique
(`python -m nltk.downloader vader_lexicon`).
