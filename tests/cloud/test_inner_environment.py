import ssl

import pytest

from trackio.cloud import CloudConfig, configured_objects
from trackio.cloud_server import tls_options


def test_inner_environment_enforces_postgresql_and_explicit_schema():
    config = CloudConfig(
        "inner",
        "postgresql+psycopg://synthetic",
        "s" * 32,
        "k" * 32,
        database_schema="trackio_inner",
    )
    assert config.environment == "inner"

    with pytest.raises(ValueError, match="PostgreSQL"):
        CloudConfig(
            "inner",
            "sqlite:///synthetic.sqlite",
            "s" * 32,
            "k" * 32,
            database_schema="trackio_inner",
        )

    with pytest.raises(ValueError, match="EXPLICIT_POSTGRESQL_SCHEMA_REQUIRED"):
        CloudConfig(
            "inner",
            "postgresql+psycopg://synthetic",
            "s" * 32,
            "k" * 32,
        )


def test_inner_environment_requires_tls_and_private_key_files(tmp_path, monkeypatch):
    config = tmp_path / "server.toml"
    config.write_text('environment="inner"\n')
    config.chmod(0o600)
    with pytest.raises(ValueError, match="TRACKIO_TLS_REQUIRED"):
        tls_options(config)

    config.write_text(
        'environment="inner"\ntls_cert_file="cert.pem"\ntls_key_file="key.pem"\n'
    )
    cert = tmp_path / "cert.pem"
    cert.write_text("synthetic certificate")
    cert.chmod(0o600)
    key = tmp_path / "key.pem"
    key.write_text("synthetic key")
    key.chmod(0o600)

    loaded = []
    monkeypatch.setattr(
        ssl.SSLContext,
        "load_cert_chain",
        lambda self, certfile, keyfile: loaded.append((certfile, keyfile)),
    )
    assert tls_options(config) == {
        "ssl_certfile": str(cert),
        "ssl_keyfile": str(key),
    }
    assert loaded == [(str(cert), str(key))]


def test_inner_objects_reject_local_file_and_cross_environment_prefixes(tmp_path):
    path = tmp_path / "objects.toml"
    path.write_text('backend="file"\ndirectory="objects"\n')
    path.chmod(0o600)
    config = CloudConfig(
        "inner",
        "postgresql+psycopg://synthetic",
        "s" * 32,
        "k" * 32,
        database_schema="trackio_inner",
        objects_config_file=str(path),
    )
    with pytest.raises(ValueError, match="MANAGED_OBJECT_STORAGE_REQUIRED"):
        configured_objects(config)

    for wrong_prefix in ("envplatform/prod/trackio/", "envplatform/staging/trackio/"):
        path.write_text(f'backend="s3"\nprefix="{wrong_prefix}"\n')
        with pytest.raises(ValueError, match="ENVIRONMENT_OBJECT_PREFIX_REQUIRED"):
            configured_objects(config)
