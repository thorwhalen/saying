"""SQL dump values are split with SQL quoting rules: a quoted comma, parenthesis or
semicolon belongs to its value."""

from saying.util import extract_sql_data


def test_a_quoted_comma_stays_in_its_value():
    text = "INSERT INTO `q` (id,quote,author) VALUES (1,'Veni, vidi, vici','Caesar');"
    assert extract_sql_data(text) == [["1", "'Veni, vidi, vici'", "'Caesar'"]]


def test_quoted_row_separators_and_semicolons_stay_in_their_value():
    text = (
        "INSERT INTO `q` (id,quote) VALUES "
        "(1,'Smile),(then laugh'),(2,'Stop; think');\n"
    )
    assert extract_sql_data(text) == [
        ["1", "'Smile),(then laugh'"],
        ["2", "'Stop; think'"],
    ]


def test_escaped_quotes_do_not_end_a_value():
    text = r"INSERT INTO `q` (id,quote) VALUES (1,'It\'s, well, fine'),(2,'Don''t, ok');"
    assert extract_sql_data(text) == [
        ["1", "'It's, well, fine'"],
        ["2", "'Don''t, ok'"],
    ]


def test_one_insert_per_row_and_a_truncated_last_statement():
    text = (
        "INSERT INTO `q` VALUES (1,'a, b');\n"
        "INSERT INTO `q` VALUES (2,'INSERT INTO `z` VALUES (9,9)');\n"
        "INSERT INTO `q` VALUES (3,'c'),(4,'d"
    )
    assert extract_sql_data(text) == [
        ["1", "'a, b'"],
        ["2", "'INSERT INTO `z` VALUES (9,9)'"],
        ["3", "'c'"],
    ]
