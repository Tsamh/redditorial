# Deux images : "collecte" (légère) et "traitement" (modèle de langue et lexique)
FROM python:3.11-slim-bookworm AS collecte
WORKDIR /app
RUN useradd --create-home --uid 1000 app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY config config
COPY redditorial redditorial
USER app
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "redditorial.producteur"]

FROM python:3.11-slim-bookworm AS traitement
WORKDIR /app
RUN useradd --create-home --uid 1000 app
COPY requirements.txt requirements-analyse.txt ./
# le lexique est téléchargé à la construction, pas à chaque démarrage
RUN pip install --no-cache-dir -r requirements-analyse.txt \
    && python -m nltk.downloader -e -d /usr/share/nltk_data vader_lexicon
COPY config config
COPY sql/schema.sql sql/schema.sql
COPY redditorial redditorial
USER app
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "redditorial.consommateur"]
