"""download_and_extract decompresses a file by its extension: .gz with gzip, .bz2 with bz2."""

import bz2
import gzip

import requests

from saying import util


def _serve(monkeypatch, payload):
    class Resp:
        content = payload

    monkeypatch.setattr(requests, "get", lambda url, verify=True: Resp())


def test_a_gz_dump_is_gunzipped(tmp_path, monkeypatch):
    _serve(monkeypatch, gzip.compress(b"INSERT INTO `t` VALUES (1);\n"))
    target = tmp_path / "wikidata.sql"
    util.download_and_extract("http://x/wbc_entity_usage.sql.gz", str(target), verbose=False)
    assert target.read_bytes() == b"INSERT INTO `t` VALUES (1);\n"


def test_a_bz2_dump_is_still_bunzipped(tmp_path, monkeypatch):
    _serve(monkeypatch, bz2.compress(b"<xml/>\n"))
    target = tmp_path / "pages.xml"
    util.download_and_extract("http://x/pages.xml.bz2", str(target), verbose=False)
    assert target.read_bytes() == b"<xml/>\n"
