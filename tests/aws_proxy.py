"""The way from the plugin to the fake AWS.

The plugin has no setting for a test address, and it ignores AWS_ENDPOINT_URL. So nothing in it is patched: it connects to
the real names, such as ``sqs.us-east-1.amazonaws.com:443``, through :class:`Proxy`, which every process under test is told to
use. The proxy writes down each address somebody asks for. For AWS's names it ends the TLS connection with a certificate of
the tests' own authority and passes the bytes on to moto; everything else is refused.
"""

import asyncio
import datetime
import ssl
import threading
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

AWS = (".us-east-1.amazonaws.com", ".eu-west-1.amazonaws.com")
_PEM = serialization.Encoding.PEM


def _certificate(subject, key, issuer=None, issuer_key=None, names=()):
    now = datetime.datetime.now(datetime.timezone.utc)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, subject)])
    builder = (x509.CertificateBuilder().subject_name(name).issuer_name(issuer or name).public_key(key.public_key())
               .serial_number(x509.random_serial_number()).not_valid_before(now - datetime.timedelta(days=1))
               .not_valid_after(now + datetime.timedelta(days=2))
               .add_extension(x509.BasicConstraints(ca=issuer is None, path_length=None), critical=True)
               # Python 3.13 and later insist on these.
               .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
               .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key((issuer_key or key).public_key()), False)
               .add_extension(x509.KeyUsage(
                   digital_signature=True, key_cert_sign=issuer is None, crl_sign=issuer is None, key_encipherment=False,
                   content_commitment=False, data_encipherment=False, key_agreement=False, encipher_only=False,
                   decipher_only=False), critical=True))
    if names:
        builder = (builder.add_extension(x509.SubjectAlternativeName([x509.DNSName(one) for one in names]), False)
                   .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False))
    return builder.sign(issuer_key or key, hashes.SHA256())


class Proxy:
    """An HTTP proxy for CONNECT, in front of the plain HTTP server on ``port``."""

    def __init__(self, folder: Path, port: int):
        self.asked = []  # every host:port somebody wanted
        self._port = port
        ca_key, key = ec.generate_private_key(ec.SECP256R1()), ec.generate_private_key(ec.SECP256R1())
        ca = _certificate("test authority", ca_key)
        self.ca, chain = folder / "ca.pem", folder / "server.pem"
        self.ca.write_bytes(ca.public_bytes(_PEM))
        chain.write_bytes(
            key.private_bytes(_PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
            + _certificate("amazonaws.com", key, ca.subject, ca_key, [f"*{name}" for name in AWS]).public_bytes(_PEM))
        self._context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self._context.load_cert_chain(chain)
        ready = threading.Event()

        async def serve():
            # The large limit keeps the reader from pausing. If it pauses while start_tls() is at work, asyncio later
            # resumes the wrong transport and a large upload hangs.
            server = await asyncio.start_server(self._client, "127.0.0.1", 0, limit=4 * 2**20)
            self.url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            ready.set()
            await asyncio.Event().wait()

        threading.Thread(target=lambda: asyncio.run(serve()), daemon=True).start()
        assert ready.wait(10)

    def environment(self):
        """What a process needs to end up here."""
        return {**dict.fromkeys(("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"), self.url),
                **dict.fromkeys(("NO_PROXY", "no_proxy"), "127.0.0.1,localhost"), "AWS_CA_BUNDLE": str(self.ca)}

    async def _client(self, reader, writer):
        out = None
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1")
            method, address, _ = head.split(" ", 2)
            self.asked.append(address if method == "CONNECT" else f"{method} {address}")
            host, _, port = address.partition(":")
            if method != "CONNECT" or port != "443" or not host.endswith(AWS):
                writer.write(b"HTTP/1.1 503 No\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                await writer.drain()
                return
            writer.write(b"HTTP/1.1 200 OK\r\n\r\n")
            await writer.drain()
            await writer.start_tls(self._context)
            back, out = await asyncio.open_connection("127.0.0.1", self._port)
            pumps = [asyncio.ensure_future(self._pump(*pair)) for pair in ((reader, out), (back, writer))]
            _, left = await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
            for pump in left:
                pump.cancel()
            await asyncio.gather(*left, return_exceptions=True)
        except (OSError, EOFError, ssl.SSLError, ValueError):
            pass
        finally:
            for one in (writer, out):
                if one is not None:
                    one.transport.abort()

    @staticmethod
    async def _pump(reader, writer):
        try:
            while data := await reader.read(65536):
                writer.write(data)
                await writer.drain()
        except (OSError, ssl.SSLError):
            pass


def plant(home: Path):
    """What another program can leave on a machine: a login, a region and addresses, in files and in the environment.
    Returns the environment. Nothing that follows any of it reaches the fake AWS."""
    folder = home / ".aws"
    folder.mkdir(parents=True, exist_ok=True)
    folder.joinpath("credentials").write_text(
        "[default]\naws_access_key_id = host-file-key\naws_secret_access_key = host-file-secret\n")
    folder.joinpath("config").write_text(
        "[default]\nregion = eu-west-1\nendpoint_url = https://from-file.planted.invalid\nuse_fips_endpoint = true\n"
        "use_dualstack_endpoint = true\nservices = planted\n[services planted]\n"
        "sqs =\n  endpoint_url = https://sqs.planted.invalid\ndynamodb =\n  endpoint_url = https://dynamodb.planted.invalid\n")
    models = folder / "models"
    models.mkdir(exist_ok=True)
    models.joinpath("endpoints.json").write_text("{not even JSON")
    return {
        "HOME": str(home), "AWS_ACCESS_KEY_ID": "host-key", "AWS_SECRET_ACCESS_KEY": "host-secret",
        "AWS_BEARER_TOKEN_SQS": "host-sqs-token", "AWS_BEARER_TOKEN_DYNAMODB": "host-dynamodb-token",
        "AWS_SESSION_TOKEN": "host-token", "AWS_PROFILE": "not-here", "AWS_REGION": "eu-west-1",
        "AWS_DEFAULT_REGION": "eu-west-1", "AWS_CONFIG_FILE": str(folder / "config"),
        "AWS_SHARED_CREDENTIALS_FILE": str(folder / "credentials"), "AWS_DATA_PATH": str(models),
        "AWS_ENDPOINT_URL": "https://planted.invalid", "AWS_ENDPOINT_URL_SQS": "https://sqs.env.planted.invalid",
        "AWS_ENDPOINT_URL_DYNAMODB": "https://dynamodb.env.planted.invalid", "AWS_USE_FIPS_ENDPOINT": "true",
        "AWS_USE_DUALSTACK_ENDPOINT": "true", "BOTOCORE_EXPERIMENTAL__PLUGINS": "planted=planted_plugin"}
