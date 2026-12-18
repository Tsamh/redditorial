import os

import psycopg
import pytest
from moto import mock_aws

from redditorial import base, producteur


@pytest.fixture(scope="session")
def serveur(tmp_path_factory):
    """PostgreSQL réel : TEST_DATABASE_URL (base jetable, elle est vidée), sinon serveur embarqué."""
    if url := os.environ.get("TEST_DATABASE_URL"):
        yield url
        return
    pgserver = pytest.importorskip("pgserver", reason="définir TEST_DATABASE_URL ou installer pgserver")
    srv = pgserver.get_server(tmp_path_factory.mktemp("pg"), cleanup_mode="delete")
    yield srv.get_uri()
    srv.cleanup()


@pytest.fixture
def url(serveur):
    with psycopg.connect(serveur, autocommit=True) as cnx:
        cnx.execute("DROP SCHEMA public CASCADE")
        cnx.execute("CREATE SCHEMA public")
    return serveur


@pytest.fixture
def bdd(url):
    b = base.Base(url)
    yield b
    b.fermer()


@pytest.fixture
def kinesis(monkeypatch):
    for nom, valeur in {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test", "AWS_DEFAULT_REGION": "eu-west-1", "KINESIS_ENDPOINT": ""}.items():
        monkeypatch.setenv(nom, valeur)
    with mock_aws():
        client = producteur.client_kinesis(producteur.charger_config())
        producteur.preparer_flux(client, "reddit-messages", 1)
        yield client
