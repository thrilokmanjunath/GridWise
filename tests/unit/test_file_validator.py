import pytest

from data_engine.validation.file_validator import (ValidationError, check_extension, inspect_file,
                                                   safe_original_name)


def test_extension_allow_list():
    assert check_extension("a.CSV") == ".csv"
    for bad in ("a.exe", "a.py", "a", "a.csv.sh"):
        with pytest.raises(ValidationError):
            check_extension(bad)


@pytest.mark.parametrize("name,expected", [("../../etc/passwd.csv", "passwd.csv"), ("C:\\x\\y.txt", "y.txt"),
                                           ("my file;rm -rf.csv", "my_file_rm_-rf.csv")])
def test_safe_names_strip_paths(name, expected):
    assert safe_original_name(name) == expected


def test_hidden_or_empty_name_rejected():
    for bad in ("", ".env", "../"):
        with pytest.raises(ValidationError):
            safe_original_name(bad)


def test_detects_uci(tmp_path):
    p = tmp_path / "x.txt"
    p.write_text('"";"MT_001";"MT_002"\n"2011-01-01 00:15:00";0;1,5\n"2011-01-01 00:30:00";0;2,5\n')
    i = inspect_file(p, ".txt")
    assert i.source_format == "uci_wide" and i.meter_ids == ["MT_001", "MT_002"]


def test_detects_long(tmp_path):
    p = tmp_path / "x.csv"
    p.write_text("timestamp,meter_id,demand_kw\n2014-01-01 00:15:00,A,1.0\n")
    assert inspect_file(p, ".csv").source_format == "long_csv"


@pytest.mark.parametrize("content,msg", [
    ("", "empty"),
    ("a,b,c\n1,2,3\n", "missing required columns"),
    ('"";"MT_001";"BAD"\n"2011-01-01 00:15:00";1;2\n', "MT_nnn"),
    ('"";"MT_001";"MT_001"\n"2011-01-01 00:15:00";1;2\n', "duplicate"),
    ('"";"MT_001"\n"yesterday";1\n', "timestamp"),
])
def test_invalid_text_rejected(tmp_path, content, msg):
    p = tmp_path / "x.csv"
    p.write_text(content)
    with pytest.raises(ValidationError, match=msg):
        inspect_file(p, ".csv")


def test_binary_rejected(tmp_path):
    p = tmp_path / "x.csv"
    p.write_bytes(b"timestamp,meter_id\x00\x01")
    with pytest.raises(ValidationError, match="binary"):
        inspect_file(p, ".csv")


def test_fake_parquet_rejected(tmp_path):
    p = tmp_path / "x.parquet"
    p.write_text("not parquet")
    with pytest.raises(ValidationError, match="Parquet"):
        inspect_file(p, ".parquet")
