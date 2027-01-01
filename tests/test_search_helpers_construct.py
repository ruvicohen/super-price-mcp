from pricemap.server.app import _construct_form, _next_word


def test_construct_form_and_unit_words():
    assert _construct_form("חיתולים") == ["חיתולי"]
    assert _construct_form("מגבונים") == ["מגבוני"]
    assert _construct_form("חלב") == []
    assert _next_word("ביצים", "ביצים 12 יחידות L") == ""
    assert _next_word("ביצים", "ביצים חופש 12") == "חופש"
