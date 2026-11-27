import os
import ssl
import sys
import tempfile

import certifi
from databricks.connect import DatabricksSession


def _configure_grpc_ca_bundle() -> None:
    """Make gRPC (Spark Connect) trust the OS certificate store.

    gRPC ships its own root CAs and ignores the Windows store and truststore,
    so TLS fails behind a corporate TLS-inspecting proxy. Build a PEM bundle
    from certifi + the Windows ROOT/CA stores and point gRPC at it.
    """
    if os.environ.get("GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"):
        return

    pems = [open(certifi.where(), encoding="ascii").read()]
    if sys.platform == "win32":
        for store in ("ROOT", "CA"):
            for cert, encoding, _trust in ssl.enum_certificates(store):
                if encoding == "x509_asn":
                    pems.append(ssl.DER_cert_to_PEM_cert(cert))

    bundle_path = os.path.join(tempfile.gettempdir(), "grpc_ca_bundle.pem")
    with open(bundle_path, "w", encoding="ascii") as f:
        f.write("\n".join(pems))
    os.environ["GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"] = bundle_path


def get_spark():
    _configure_grpc_ca_bundle()
    return (
        DatabricksSession.builder
        .serverless()
        .profile("animeshch.dev@gmail.com")
        .getOrCreate()
    )
