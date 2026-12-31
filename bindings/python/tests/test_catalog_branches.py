# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Branch operations use core REST APIs and release the GIL during requests."""

import inspect
import json
import pickle
import shutil
import socket
import ssl
import struct
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import unquote_plus

import pytest

from pypaimon_rust import CatalogError, PaimonCatalog


@pytest.fixture
def rest_server(monkeypatch, request):
    requests = []
    monkeypatch.setenv("NO_PROXY", "localhost,127.0.0.1")
    monkeypatch.setenv("no_proxy", "localhost,127.0.0.1")

    class Handler(BaseHTTPRequestHandler):
        def handle_operation(self):
            assert self.headers["Authorization"] == "Bearer test-token"
            size = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(size)) if size else None
            requests.append((self.command, self.path, body))
            parts = [unquote_plus(part) for part in self.path.split("/")]
            truncated = False
            retry_after = "1"
            if self.path.startswith("/v1/config?"):
                payload, status = getattr(request, "param", {"defaults": {"prefix": "test"}}), 200
            elif "missing" in parts:
                payload, status = {"resourceType": "TABLE", "message": "missing", "code": 404}, 404
            elif "forbidden" in parts:
                payload, status = {"message": "denied", "code": 403}, 403
            elif "conflict" in parts:
                payload, status = {"message": "exists", "code": 409}, 409
            elif "nocode" in parts:
                payload, status = {"message": "denied"}, 403
            elif any(part.startswith(("status_", "truncated_")) for part in parts):
                target = next(part for part in parts if part.startswith(("status_", "truncated_")))
                status = int(target.rsplit("_", 1)[1])
                truncated = target.startswith("truncated_")
                retry_after = "3600" if target.startswith("truncated_budget_") else "1"
                payload = {"message": "unmapped status"}
            elif "invalidjson" in parts:
                payload, status = "not a branches response", 200
            elif body and body.get("fromTag") == "missing":
                payload, status = {"resourceType": "TAG", "message": "tag missing", "code": 404}, 404
            elif self.command == "GET":
                payload, status = {"branches": ["dev", "release"]}, 200
            else:
                payload, status = None, 204
            output = json.dumps(payload).encode() if status != 204 else b""
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(output) + (100 if truncated else 0)))
            if status in (429, 502, 503, 504):
                self.send_header("Retry-After", retry_after)
            self.end_headers()
            self.wfile.write(output)

        do_GET = handle_operation
        do_POST = handle_operation
        do_DELETE = handle_operation

        def log_message(self, *args):
            pass

    server = HTTPServer(("localhost", 0), Handler)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        yield {
            "metastore": "rest", "uri": "http://localhost:%d" % server.server_port,
            "warehouse": "warehouse", "token.provider": "bear", "token": "test-token",
        }, requests
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.fixture
def catalog(rest_server):
    options, requests = rest_server
    native = PaimonCatalog(options)
    requests.clear()
    return native, requests


def test_catalog_constructor_only_takes_options():
    assert list(inspect.signature(PaimonCatalog).parameters) == ["catalog_options"]


def test_resolved_rest_configuration_is_not_fetched_again(rest_server):
    options, requests = rest_server
    native = PaimonCatalog._from_options(dict(options, prefix="resolved-prefix"))
    assert native.list_branches("db.t") == ["dev", "release"]
    assert requests == [("GET", "/v1/resolved-prefix/databases/db/tables/t/branches", None)]


@pytest.mark.parametrize("rest_server", [{
    "defaults": {"fs.s3.endpoint": "https://default.example"},
    "overrides": {key: "https://override.example"},
} for key in ("s3.endpoint", "s3a.endpoint", "fs.s3a.endpoint")], indirect=True)
def test_worker_preserves_rest_storage_overrides(catalog):
    native, requests = catalog
    options = native.options()
    assert any(options.get(key) == "https://override.example"
               for key in ("s3.endpoint", "s3a.endpoint", "fs.s3a.endpoint"))
    for restored in (pickle.loads(pickle.dumps(native)), PaimonCatalog._from_options(options)):
        assert restored.rest_options() == options
    assert not requests


@pytest.mark.parametrize("value", ["yes", "on", "1", " true "])
def test_rest_path_style_normalization(rest_server, value):
    options, requests = rest_server
    options["s3.path-style-access"] = value
    restored = PaimonCatalog._from_options(options)
    assert restored.rest_options()["s3.path-style-access"] == "true"
    assert not requests


def test_rest_storage_aliases_take_precedence(rest_server):
    options, requests = rest_server
    options.update({
        "fs.s3.accessKeyId": "default", "fs.s3a.access.key": "override",
        "fs.s3.securityToken": "default", "s3a.security.token": "override",
        "fs.s3.path.style.access": "yes", "s3a.path.style.access": "false",
    })
    effective = PaimonCatalog._from_options(options).rest_options()
    assert "s3.access-key" not in effective
    assert effective["fs.s3a.access.key"] == "override"
    assert effective["s3.session-token"] == "override"
    assert effective["s3.path-style-access"] == "false"
    assert not requests


@pytest.mark.parametrize("backend, package, library, key", [
    ("jindo", "pyjindo", "libjindosdk_c", "fs.jindo.library.path"),
    ("cpp", "pypaimon_oss_cpp", "liboss_cpp_bridge", "fs.oss.cpp.library.path"),
])
@pytest.mark.skipif(sys.platform not in ("linux", "darwin"), reason="Requires native OSS library discovery")
def test_rest_worker_discovers_local_storage_library(rest_server, tmp_path, monkeypatch, backend, package, library, key):
    options, requests = rest_server
    monkeypatch.delenv("JINDOSDK_LIBRARY_PATH", raising=False)
    monkeypatch.delenv("JINDOSDK_HOME", raising=False)
    monkeypatch.syspath_prepend(str(tmp_path))
    (tmp_path / f"{package}.py").touch()
    path = tmp_path / (library + (".dylib" if sys.platform == "darwin" else ".so"))
    path.touch()
    restored = PaimonCatalog._from_options({**options, "fs.oss.impl": backend})
    assert restored.rest_options()[key] == str(path)
    assert not requests


def test_fast_forward_fallback_branch_is_filesystem_only(rest_server, tmp_path):
    options, requests = rest_server
    fallback = {"scan.fallback-branch": "backup"}
    rest = PaimonCatalog({**options, **fallback})
    requests.clear()
    rest.fast_forward("db.t", "dev")
    assert requests == [("POST", "/v1/test/databases/db/tables/t/branches/dev/forward", {})]

    fs = PaimonCatalog({"warehouse": str(tmp_path), **fallback})
    with pytest.raises(ValueError, match="scan.fallback-branch"):
        fs.fast_forward("db.t", "dev")
    empty = PaimonCatalog({"warehouse": str(tmp_path), "scan.fallback-branch": ""})
    for operation in (lambda: empty.get_table("db.t"), lambda: empty.fast_forward("db.t", "dev")):
        with pytest.raises(CatalogError) as missing:
            operation()
        assert (missing.value.code, missing.value.resource_type) == (404, "TABLE")


def test_worker_reuses_effective_catalog_options(catalog):
    native, requests = catalog
    assert native.supports_version_management()
    assert native.options() == native.rest_options()
    assert native.options()["prefix"] == "test"
    restored = pickle.loads(pickle.dumps(native))
    assert restored.list_branches("db.t") == ["dev", "release"]
    assert requests == [("GET", "/v1/test/databases/db/tables/t/branches", None)]


@pytest.mark.parametrize("method, args", [
    ("rename_branch", ("dev", "v2")), ("rename_tag", ("old", "new")), ("replace_tag", ("tag", 1)),
])
def test_unsupported_operations_fail_before_table_lookup(catalog, method, args):
    native, requests = catalog
    with pytest.raises(NotImplementedError, match=method):
        getattr(native, method)("db.t", *args)
    assert not requests


def test_rest_branch_operations_use_core_protocol(catalog):
    native, requests = catalog
    identifier = ("db.name", "table.name$branch_dev")
    native.create_branch(identifier, "empty")
    native.create_branch(identifier, "tagged", from_tag="tag 一")
    assert native.list_branches(identifier) == ["dev", "release"]
    native.fast_forward(identifier, "tagged")
    native.drop_branch(identifier, "empty")
    base = "/v1/test/databases/db.name/tables/table.name%24branch_dev/branches"
    assert requests == [
        ("POST", base, {"branch": "empty", "fromTag": None}),
        ("POST", base, {"branch": "tagged", "fromTag": "tag 一"}),
        ("GET", base, None),
        ("POST", base + "/tagged/forward", {}),
        ("DELETE", base + "/empty", None),
    ]


def test_string_identifier_and_branch_path_encoding(catalog):
    native, requests = catalog
    native.drop_branch("db.table", "name /?#一")
    assert requests == [(
        "DELETE", "/v1/test/databases/db/tables/table/branches/name+%2F%3F%23%E4%B8%80", None,
    )]


@pytest.mark.parametrize("operation", ["drop_branch", "fast_forward"])
@pytest.mark.parametrize("name", ["", " ", ".", ".."])
def test_branch_paths_do_not_mutate_parent_resources(catalog, operation, name):
    native, requests = catalog
    with pytest.raises(ValueError):
        getattr(native, operation)("db.table", name)
    assert requests == []


@pytest.mark.skipif(shutil.which("openssl") is None, reason="requires openssl")
@pytest.mark.skipif(sys.platform != "linux", reason="SSL_CERT_FILE requires the OpenSSL backend")
@pytest.mark.parametrize("fault", ["none", "reset", "eof", "protocol"])
def test_tls_handshake_transport_failures_are_retried(tmp_path, monkeypatch, fault):
    monkeypatch.setenv("NO_PROXY", "localhost,127.0.0.1")
    monkeypatch.setenv("no_proxy", "localhost,127.0.0.1")
    cert, key = tmp_path / "cert.pem", tmp_path / "key.pem"
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
        "-keyout", str(key), "-out", str(cert), "-days", "1", "-subj", "/CN=localhost",
        "-addext", "subjectAltName=IP:127.0.0.1",
    ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    monkeypatch.setenv("SSL_CERT_FILE", str(cert))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    handshakes = []
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            body = b'{"branches":["dev"]}'
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    class TLSServer(HTTPServer):
        def get_request(self):
            connection, address = super().get_request()
            handshakes.append(address)
            connection.settimeout(5)
            try:
                if len(handshakes) == 1 and fault != "none":
                    # Read one complete ClientHello record before injecting the failure.
                    record = connection.makefile('rb')
                    header = record.read(5)
                    assert len(header) == 5
                    remaining = int.from_bytes(header[3:5], 'big')
                    while remaining:
                        chunk = record.read(remaining)
                        assert chunk
                        remaining -= len(chunk)
                    record.close()
                    if fault == "reset":
                        connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
                    elif fault == "protocol":
                        connection.sendall(b'HTTP/1.1 400 Bad Request\r\n\r\n')
                    else:
                        connection.shutdown(socket.SHUT_WR)
                    raise ConnectionAbortedError("injected TLS handshake failure")
                return context.wrap_socket(connection, server_side=True), address
            except OSError:
                connection.close()
                raise

    server = TLSServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        native = PaimonCatalog._from_options({
            "metastore": "rest", "uri": "https://127.0.0.1:%d" % server.server_port,
            "warehouse": "warehouse", "token.provider": "bear", "token": "test-token",
        })
        if fault == "protocol":
            with pytest.raises(CatalogError):
                native.list_branches("db.t")
            assert len(handshakes) == 1
            assert not requests
        else:
            assert native.list_branches("db.t") == ["dev"]
            assert len(handshakes) == (1 if fault == "none" else 2)
            assert len(requests) == 1
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.parametrize("operation", ["create_branch", "drop_branch", "fast_forward", "list_branches"])
@pytest.mark.parametrize("identifier", ["db", ".table", "db.", ("", "t"), ("db", ""), "db.table$snapshots"])
def test_invalid_identifiers_fail_before_sending_requests(catalog, operation, identifier):
    native, requests = catalog
    args = () if operation == "list_branches" else ("dev",)
    with pytest.raises(ValueError):
        getattr(native, operation)(identifier, *args)
    assert requests == []


@pytest.mark.parametrize("operation", ["create_branch", "drop_branch", "fast_forward", "list_branches"])
def test_rest_branch_errors_are_not_retried(catalog, operation):
    native, requests = catalog
    args = () if operation == "list_branches" else ("dev",)
    with pytest.raises(ValueError, match="does not exist"):
        getattr(native, operation)("db.missing", *args)
    assert len(requests) == 1
    with pytest.raises(ValueError, match="Forbidden"):
        getattr(native, operation)("db.forbidden", *args)
    assert len(requests) == 2


def test_duplicate_branch_is_reported(catalog):
    native, requests = catalog
    with pytest.raises(ValueError, match="Branch dev of table db.conflict already exists"):
        native.create_branch("db.conflict", "dev")
    assert len(requests) == 1


@pytest.mark.parametrize("operation,identifier,args,code,resource_type,resource_name,message", [
    ("create_branch", "db.conflict", ("dev",), 409, "BRANCH", "dev", "already exists"),
    ("create_branch", "db.missing", ("dev",), 404, "TABLE", "db.missing", "does not exist"),
    ("create_branch", "db.table", ("dev", "missing"), 404, "TAG", "missing", "does not exist"),
    ("drop_branch", "db.missing", ("dev",), 404, "BRANCH", "dev", "does not exist"),
    ("fast_forward", "db.missing", ("dev",), 404, "BRANCH", "dev", "does not exist"),
    ("list_branches", "db.missing", (), 404, "TABLE", "db.missing", "does not exist"),
    ("list_branches", "db.forbidden", (), 403, None, None, "denied"),
    ("list_branches", "db.nocode", (), 403, None, None, "denied"),
    ("create_branch", "db.status_429", ("dev",), 429, None, None, "unmapped status"),
    ("list_branches", "db.status_429", (), 429, None, None, "unmapped status"),
    ("list_branches", "db.status_502", (), 502, None, None, "unmapped status"),
    ("list_branches", "db.status_503", (), 503, None, None, "unmapped status"),
    ("list_branches", "db.status_504", (), 504, None, None, "unmapped status"),
    ("list_branches", "db.invalidjson", (), 0, None, None, "failed to parse json"),
])
def test_catalog_errors_preserve_structured_details(
        catalog, operation, identifier, args, code, resource_type, resource_name, message):
    native, requests = catalog
    with pytest.raises(CatalogError) as raised:
        getattr(native, operation)(identifier, *args)
    error = raised.value
    assert error.code == code
    assert error.resource_type == resource_type
    assert error.resource_name == resource_name
    assert message in error.message
    assert isinstance(error, ValueError)
    assert len(requests) == (6 if operation == "list_branches" and code in (429, 502, 503, 504) else 1)


def test_transport_failure_has_structured_catalog_error():
    import socket

    with socket.socket() as listener:
        listener.bind(("localhost", 0))
        native = PaimonCatalog._from_options({
            "metastore": "rest", "uri": "http://localhost:%d" % listener.getsockname()[1],
            "warehouse": "warehouse", "token.provider": "bear", "token": "test-token",
        })
        with pytest.raises(CatalogError) as raised:
            native.drop_branch("db.t", "dev")
    assert raised.value.code == 0
    assert raised.value.resource_type is None
    assert raised.value.resource_name is None
    assert "http delete failed" in raised.value.message


@pytest.mark.parametrize("code", [429, 502, 503, 504])
@pytest.mark.parametrize("budget_exceeded", [False, True])
def test_truncated_http_errors_keep_status(catalog, code, budget_exceeded):
    native, requests = catalog
    table = "db.truncated_%s%d" % ("budget_" if budget_exceeded else "", code)
    with pytest.raises(CatalogError) as raised:
        native.list_branches(table)
    assert raised.value.code == code
    assert "message length" in raised.value.message
    assert len(requests) == (1 if budget_exceeded else 6)


@pytest.mark.parametrize("operation,code,args", [
    ("list_branches", 403, ()),
    ("create_branch", 503, ("dev",)),
    ("drop_branch", 503, ("dev",)),
])
def test_truncated_error_does_not_retry_permanent_status_or_mutations(catalog, operation, code, args):
    native, requests = catalog
    with pytest.raises(CatalogError) as raised:
        getattr(native, operation)("db.truncated_%d" % code, *args)
    assert raised.value.code == code
    assert "message length" in raised.value.message
    assert len(requests) == 1


@pytest.mark.skipif(shutil.which("openssl") is None, reason="requires openssl")
def test_certificate_verification_failure_is_not_retried(tmp_path, monkeypatch):
    monkeypatch.setenv("NO_PROXY", "localhost,127.0.0.1")
    monkeypatch.setenv("no_proxy", "localhost,127.0.0.1")
    cert, key = tmp_path / "cert.pem", tmp_path / "key.pem"
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
        "-keyout", str(key), "-out", str(cert), "-days", "1", "-subj", "/CN=localhost",
    ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    handshakes = []

    class TLSServer(HTTPServer):
        def get_request(self):
            connection, address = super().get_request()
            handshakes.append(address)
            connection.settimeout(5)
            try:
                return context.wrap_socket(connection, server_side=True), address
            except OSError:
                connection.close()
                raise

    server = TLSServer(("127.0.0.1", 0), BaseHTTPRequestHandler)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        native = PaimonCatalog._from_options({
            "metastore": "rest", "uri": "https://127.0.0.1:%d" % server.server_port,
            "warehouse": "warehouse", "token.provider": "bear", "token": "test-token",
        })
        with pytest.raises(CatalogError):
            native.list_branches("db.t")
        assert len(handshakes) == 1
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.parametrize("key", ["scan.primary-branch", "scan.fallback-branch"])
def test_hive_rejects_unsupported_scans_before_contacting_metastore(tmp_path, key):
    catalog = PaimonCatalog({"metastore": "hive", "uri": "thrift://127.0.0.1:1",
                             "warehouse": str(tmp_path), key: "other"})
    with pytest.raises(ValueError, match=key):
        catalog.get_table("db.t")


def test_hive_catalog_is_read_only(tmp_path):
    catalog = PaimonCatalog({
        "metastore": "hive",
        "uri": "thrift://127.0.0.1:9083",
        "warehouse": str(tmp_path),
    })
    with pytest.raises(NotImplementedError, match="Hive catalog is read-only"):
        catalog.drop_table("db.t")


def test_filesystem_branch_ddl(tmp_path):
    native = PaimonCatalog({"warehouse": str(tmp_path)})
    schema = tmp_path / "db.db" / "t" / "schema"
    schema.mkdir(parents=True)
    (schema / "schema-0").write_text(json.dumps({
        "version": 3, "id": 0, "highestFieldId": 0,
        "fields": [{"id": 0, "name": "v", "type": "INT"}],
        "primaryKeys": [], "partitionKeys": [], "options": {}, "timeMillis": 1,
    }))
    native.create_branch("db.t", "dev")
    native.create_branch("db.t$branch_dev", "child")
    native.rename_branch("db.t", "child", "renamed")
    assert set(native.list_branches("db.t")) == {"dev", "renamed"}
    native.drop_branch("db.t", "renamed")
    assert native.list_branches("db.t") == ["dev"]
    assert native.get_table("db.t$branch_dev").branch() == "dev"
    with pytest.raises(CatalogError, match="no snapshot"):
        native.fast_forward("db.t", "dev")
    with pytest.raises(CatalogError, match="current branch"):
        native.fast_forward("db.t$branch_dev", "dev")
    with pytest.raises(CatalogError) as missing:
        native.fast_forward("db.t", "missing")
    assert (missing.value.code, missing.value.resource_type) == (404, "BRANCH")
    native.drop_branch("db.t", "dev")
    assert native.list_branches("db.t") == []
