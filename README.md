# redditorial

> **Reddit + éditorial** : la une des discussions qui comptent. Ce pipeline relève en continu les messages de
> plusieurs communautés Reddit pour repérer les sujets qui montent et le ton des échanges.

> Projet en cours de construction : l'ingestion dans Kinesis est en place.

## Contexte

Un cabinet d'études de marché veut savoir ce que les consommateurs disent spontanément d'un produit, et le
savoir tôt : une discussion qui s'emballe annonce souvent une polémique ou un succès avant les enquêtes
classiques.

## Architecture visée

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

## Avancement

- [x] Configuration et client de l'API : nouveautés, discussions actives, quotas, reprises
- [x] Simulateur, avec une discussion qui s'emballe à intervalle régulier
- [x] Producteur Kinesis
- [ ] Consommateur : sentiment et mots-clés
- [ ] Stockage, tableau de bord et alertes
- [ ] Docker Compose

## Essai rapide

Python 3.10 ou plus récent, et un service Kinesis (LocalStack sur `localhost:4566`, ou AWS).

```bash
pip install -r requirements.txt
cp .env.example .env
python -m redditorial.producteur --demo --intervalle 5     # discussions simulées
```

Pour de vraies discussions, choisir les communautés dans `config/redditorial.yml`, créer une application de
type "script" sur Reddit, renseigner les variables `REDDIT_*` dans `.env`, puis lancer la commande sans
`--demo`. L'usage des données doit respecter les conditions de l'API de Reddit.

## Choix techniques

- **Rattrapage** : chaque relevé remonte les pages jusqu'au premier message déjà vu. L'API ne donne accès
  qu'aux 1000 derniers éléments : un pic plus grand est signalé dans le journal.
- **Engagement à jour** : les discussions les plus actives sont relues régulièrement, car leur score et leur
  nombre de commentaires évoluent après la première collecte.
- **Quotas** : les en-têtes de l'API sont suivis pour attendre avant d'être refusé.
- **Envoi partiel** : Kinesis peut n'accepter qu'une partie d'un lot ; seuls les messages refusés sont renvoyés.
- **Vie privée** : le nom de l'auteur est remplacé par une empreinte, et les messages effacés sont ignorés.

## Tests

```bash
pip install -r requirements-dev.txt
pytest
```

L'API Reddit est simulée avec sa pagination et ses pannes, et Kinesis est émulé par moto.
