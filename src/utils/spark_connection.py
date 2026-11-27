import os
import ssl
import sys
import tempfile

import certifi
from databricks.connect import DatabricksSession

from src.utils.logger import setup_logger

logger = setup_logger("spark_connection")


def _configure_grpc_ca_bundle() -> None:
    """Make gRPC (Spark Connect) trust the OS certificate store.

    gRPC ships its own root CAs and ignores the Windows store and truststore,
    so TLS fails behind a corporate TLS-inspecting proxy. Build a PEM bundle
    from certifi + the Windows ROOT/CA stores and point gRPC at it.
    """
    if os.environ.get("GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"):
        logger.debug("GRPC_DEFAULT_SSL_ROOTS_FILE_PATH already set; skipping CA bundle configuration.")
        return

    logger.info("Configuring gRPC SSL CA bundle...")
    with open(certifi.where(), encoding="ascii") as cert_file:
        pems = [cert_file.read()]

    if sys.platform == "win32":
        logger.info("Detected Windows OS: loading certificates from ROOT and CA stores...")
        for store in ("ROOT", "CA"):
            for cert, encoding, _trust in ssl.enum_certificates(store):
                if encoding == "x509_asn":
                    pems.append(ssl.DER_cert_to_PEM_cert(cert))

    bundle_path = os.path.join(tempfile.gettempdir(), "grpc_ca_bundle.pem")
    with open(bundle_path, "w", encoding="ascii") as f:
        f.write("\n".join(pems))
    os.environ["GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"] = bundle_path
    logger.info("gRPC CA bundle configured at: %s", bundle_path)


def get_spark():
    _configure_grpc_ca_bundle()
    logger.info("Initializing DatabricksSession with serverless compute (profile: animeshch.dev@gmail.com)...")
    spark = (
        DatabricksSession.builder
        .serverless()
        .profile("animeshch.dev@gmail.com")
        .getOrCreate()
    )
    logger.info("Databricks SparkSession initialized successfully.")
    return spark
