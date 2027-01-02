from pricemap.server.app import _construct_form, _next_word


def test_construct_form_and_unit_words():
    assert _construct_form("חיתולים") == ["חיתולי"]
    assert _construct_form("מגבונים") == ["מגבוני"]
    assert _construct_form("חלב") == []
    assert _next_word("ביצים", "ביצים 12 יחידות L") == ""
    assert _next_word("ביצים", "ביצים חופש 12") == "חופש"


def test_hand_checked_city_wins():
    from pricemap.ingest.run import fixed_city
    assert fixed_city("7290058140886", 64, "חיפה") == "אור עקיבא"
    assert fixed_city("7290058140886", 65, "חיפה") == "חיפה"


def test_size_number_follows_its_word():
    import re
    from pricemap.server.app import _size_number
    rx = _size_number([["חיתולים"], ["מידה"], ["5"]], 2)
    assert re.search(rx, "חיתולי האגיס מידה 5")
    assert re.search(rx, "פמפרס מידה5")
    assert not re.search(rx, 'חיתולים מידה 1 , 2-5 ק"ג')
    assert not re.search(rx, "מידה 50")
    assert not re.search(rx, "מידה 5+")
    assert _size_number([["במבה"], ["80"]], 1) is None


def test_construct_singular():
    from pricemap.server.app import _construct_singular
    assert _construct_singular("תפוחי") == ["תפוח"]
    assert _construct_singular("טבעי") == []


def test_size_word_either():
    import re
    from pricemap.server.app import _size_number
    rx = _size_number([["חיתולים"], ["מידה"], ["4"]], 2)
    assert re.search(rx, "טיטולים פרימיום שלב 4")
    assert not re.search(rx, "בייביסיטר מידה +4")


def test_size_plus_after_space():
    import re
    from pricemap.server.app import _size_number
    rx = _size_number([["חיתולים"], ["מידה"], ["4"]], 2)
    assert not re.search(rx, "טיטולים פרימיום שלב 4 + 34 יח'")
    assert not re.search(rx, "34 טיטולים פרימיום שלב4+")
    assert re.search(rx, "חיתולים פרימיום שלב 4, 40 יחידות")


def test_phrase_alias_adds_alternative(monkeypatch):
    from pricemap.server import app
    saved = {"נייר אלומיניום": ["רדיד אלומיניום"]}
    monkeypatch.setattr(app, "_aliases", lambda ws: {k: v for k, v in saved.items() if k in [w.lower() for w in ws]})
    groups = app._expand("נייר אלומיניום")
    assert len(groups) == 2
    assert groups[1][0][0] == "רדיד"


def test_no_words_alias_only_before_a_word(monkeypatch):
    from pricemap.server import app
    saved = {"נטול": ["ללא", "בלי"]}
    monkeypatch.setattr(app, "_aliases", lambda ws: {k: v for k, v in saved.items() if k in [w.lower() for w in ws]})
    assert "בלי" not in app._expand("קפה נטול")[0][1]
    assert "בלי" in app._expand("קפה נטול קפאין")[0][1]
