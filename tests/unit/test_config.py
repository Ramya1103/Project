import pytest

from sentinel.core.config import ConfigError, load_config


def write(tmp_path, text, name="datasets.yaml"):
    (tmp_path / "config").mkdir(exist_ok=True)
    p = tmp_path / "config" / name
    p.write_text(text)
    return p


def test_loads_valid_config_and_resolves_relative_paths(tmp_path):
    p = write(tmp_path, "datasets:\n  - name: a\n    path: data/a.csv\n    validations:\n      - {type: unique, column: id}\n")
    cfg = load_config(p, None, None)
    assert cfg.dataset("a").path == str(tmp_path / "data/a.csv")


def test_rejects_unknown_source_duplicate_and_missing_type(tmp_path):
    with pytest.raises(ConfigError, match="unknown source"):
        load_config(write(tmp_path, "datasets:\n  - {name: a, source: ftp}\n"), None, None)
    with pytest.raises(ConfigError, match="duplicate"):
        load_config(write(tmp_path, "datasets:\n  - {name: a}\n  - {name: a}\n"), None, None)
    with pytest.raises(ConfigError, match="missing 'type'"):
        load_config(write(tmp_path, "datasets:\n  - name: a\n    validations:\n      - {column: x}\n"), None, None)


def test_env_expansion_with_default(tmp_path, monkeypatch):
    monkeypatch.setenv("MY_TOPIC", "arn:aws:sns:x")
    rules = write(tmp_path, "alerting:\n  sns: {topic_arn: '${MY_TOPIC}', region: '${NOPE:-eu-west-1}'}\n", "rules.yaml")
    cfg = load_config(write(tmp_path, "datasets: []\n"), rules, None)
    assert cfg.alerting["sns"] == {"topic_arn": "arn:aws:sns:x", "region": "eu-west-1"}


def test_unknown_dataset_lookup_is_helpful(tmp_path):
    cfg = load_config(write(tmp_path, "datasets:\n  - {name: a}\n"), None, None)
    with pytest.raises(ConfigError, match="Known"):
        cfg.dataset("zzz")


def test_missing_file():
    with pytest.raises(ConfigError):
        load_config("/nope/datasets.yaml")
