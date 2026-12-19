from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from web_admin import _build_self_signed_certificate


def test_self_signed_certificate_uses_rsa_key_of_at_least_3072_bits(tmp_path):
    cert_path = tmp_path / "tls.crt"
    key_path = tmp_path / "tls.key"

    _build_self_signed_certificate(cert_path, key_path, "localhost")

    private_key = serialization.load_pem_private_key(key_path.read_bytes(), password=None)
    assert isinstance(private_key, rsa.RSAPrivateKey)
    assert private_key.key_size >= 3072
    assert cert_path.read_bytes().startswith(b"-----BEGIN CERTIFICATE-----")
