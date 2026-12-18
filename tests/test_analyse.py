import pytest

from redditorial import analyse


@pytest.fixture(scope="module")
def analyseur():
    pytest.importorskip("spacy")
    try:
        return analyse.Analyseur({"swelling": -2.5})
    except analyse.AnalyseError as exc:
        pytest.skip(str(exc))


def test_nettoyage_du_markdown():
    texte = "> this is awful\n\nI **love** [this phone](https://x.y/z), see https://a.b r/apple\n```\ncode()\n```\nend"
    assert analyse.nettoyer(texte) == "I love this phone, see\nend"


@pytest.mark.parametrize("score, ton", [(0.05, "positif"), (0.049, "neutre"), (-0.049, "neutre"), (-0.05, "negatif")])
def test_seuils(score, ton):
    assert analyse.qualifier(score) == ton


def test_ton_et_mots_cles(analyseur):
    bon, mauvais, vide = analyseur.analyser([
        {"titre": None, "texte": "Camera is amazing for the price"},
        {"titre": "Baobab Phone update", "texte": "Worst phones ever, terrible batteries"},
        {"titre": None, "texte": "https://exemple.com/a"}])
    assert bon.ton == "positif" and {"camera", "price"} <= set(bon.mots)
    assert mauvais.ton == "negatif" and {"baobab phone", "battery"} <= set(mauvais.mots)
    assert vide == analyse.Resultat(0.0, "neutre", [])


def test_une_citation_negative_ne_compte_pas(analyseur):
    assert analyseur.analyser([{"texte": "> awful, terrible, worst\n\nI love it"}])[0].ton == "positif"


def test_lexique_complete(analyseur):
    assert analyseur.analyser([{"titre": "My battery is swelling", "texte": ""}])[0].ton == "negatif"


def test_un_long_texte_nuance_ne_sature_pas(analyseur):
    texte = "The camera is good. " * 30 + "The battery is bad. " * 25
    assert abs(analyseur.analyser([{"texte": texte}])[0].sentiment) < 0.3
