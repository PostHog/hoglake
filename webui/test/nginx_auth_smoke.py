"""Test managed console auth against an issuer and a permissive API fixture."""

import http.client
import subprocess
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from uuid import uuid4

IDENTITY = "X-Test-Signed-Identity"
PROFILE = "X-Hoglake-Auth-Profile"
BEARER = "Bearer signed.read-only.token"
LOOKUP = "/v1/catalogs/lake/namespaces/team_1/tables/Table-2/partitions/lookup?spec_id=0"
LIMITS = ("--memory=128m", "--cpus=0.5")


class Fixture(BaseHTTPRequestHandler):
    api_hits = 0

    def respond(self, status, headers=(), message=b""):
        self.send_response(status)
        for key, value in headers:
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(message)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(message)

    def serve(self):
        if self.path == "/_hits":
            self.respond(200, message=str(Fixture.api_hits).encode())
            return
        if self.path == "/internal/check":
            allowed = {"host", "connection", IDENTITY.lower()}
            if self.command != "GET" or {key.lower() for key in self.headers} - allowed:
                self.respond(400)
                return
            if self.headers.get_all(IDENTITY) != [self.headers[IDENTITY]]:
                self.respond(400)
                return
            status, headers = {
                "ok": (204, [("Authorization", BEARER)]),
                "denied": (403, [("Authorization", BEARER)]),
                "missing": (204, []),
                "malformed": (204, [("Authorization", "Basic untrusted")]),
                "duplicate": (204, [("Authorization", BEARER)] * 2),
                "wrong-status": (200, [("Authorization", BEARER)]),
                "login": (401, [("WWW-Authenticate", BEARER)]),
                "redirect": (302, [("Location", "/v1/redirect-target"), ("Authorization", BEARER)]),
                "outage": (503, []),
            }.get(self.headers[IDENTITY], (403, []))
            self.respond(status, headers)
            return

        Fixture.api_hits += 1
        assert self.headers.get_all("Authorization") == [BEARER], self.headers
        assert self.headers.get_all(PROFILE) == ["operator_read_only"], self.headers
        assert set(key.lower() for key in self.headers) <= {
            "host", "connection", "authorization", "accept", "content-type", "content-length", PROFILE.lower()
        }, self.headers
        if self.path == "/v1/redirect":
            self.respond(307, [("Location", "/v1/redirect-target"), ("Authorization", BEARER)])
        elif self.path == "/v1/accel":
            self.respond(200, [("X-Accel-Redirect", "/v1/redirect-target")], b"api")
        elif self.command == "POST":
            assert self.path == LOOKUP, self.path
            assert self.rfile.read(int(self.headers["Content-Length"])) == b'["value"]'
            self.respond(200, message=b"lookup")
        else:
            self.respond(200, [("Authorization", BEARER)], b"api")

    do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = do_PATCH = serve


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def request(port, path, expected, identity=None, *, method="GET", headers=(), body=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        connection.putrequest(method, path, skip_accept_encoding=True)
        if identity is not None:
            connection.putheader(IDENTITY, identity)
        for key, value in headers:
            connection.putheader(key, value)
        if body is not None:
            connection.putheader("Content-Length", str(len(body)))
        connection.endheaders(body)
        response = connection.getresponse()
        content = response.read()
        assert response.status == expected, (method, path, identity, response.status, expected, content[:140])
        for header in ("Authorization", "Location", "Refresh", "WWW-Authenticate", "X-Accel-Redirect"):
            assert response.getheader(header) is None, (path, header)
        assert BEARER.encode() not in content, path
        return content
    finally:
        connection.close()


def wait_ready(port, path):
    for _ in range(30):
        try:
            return request(port, path, 200)
        except (OSError, http.client.HTTPException):
            time.sleep(0.25)
    raise RuntimeError(f"The service did not start on port {port}")


def test(image):
    network = f"console-smoke-{uuid4().hex[:12]}"
    fixture, console = f"{network}-fixture", f"{network}-ui"
    docker("network", "create", network)
    try:
        docker(
            "run", "-d", "--name", fixture, *LIMITS, "--network", network, "--network-alias", "fixture",
            "-p", "127.0.0.1::8080", "-v", f"{Path(__file__).resolve()}:/smoke.py:ro",
            "python:3.12-alpine", "python", "/smoke.py", "--fixture",
        )
        docker(
            "run", "-d", "--name", console, *LIMITS, "--network", network,
            "-p", "127.0.0.1::8080", "-p", "127.0.0.1::8081",
            "-e", "HOGLAKE_UI_AUTH_URL=http://fixture:8080/internal/check",
            "-e", f"HOGLAKE_UI_AUTH_HEADER={IDENTITY}", "-e", "HOGLAKE_API=http://fixture:8080", image,
        )
        port = int(docker("port", console, "8080/tcp").rsplit(":", 1)[1])
        probe = int(docker("port", console, "8081/tcp").rsplit(":", 1)[1])
        fixture_port = int(docker("port", fixture, "8080/tcp").rsplit(":", 1)[1])
        assert wait_ready(probe, "/health") == b"ok\n"
        assert wait_ready(fixture_port, "/_hits") == b"0"

        index = request(port, "/", 200, "ok")
        assert b'name="hoglake-ui-auth" content="proxy"' in index
        asset = index.split(b'src="', 1)[1].split(b'"', 1)[0].decode()
        for path in ("/", "/index.html", "/catalogs/lake", asset, "/v1/catalogs", "/healthz", "/metrics", "/openapi.yaml"):
            request(port, path, 403)
            request(port, path, 403, "denied")
            request(port, path, 502, "missing")
        for path in ("/index.html", "/catalogs/lake"):
            assert request(port, path, 200, "ok") == index
        request(port, asset, 200, "ok")
        request(port, "/health", 403)
        request(port, "/health", 404, "ok")
        request(port, "/__hoglake_ui_auth", 404, "ok")
        request(probe, "/v1/catalogs", 404)
        request(probe, "/health", 405, method="POST")

        for mode in ("malformed", "duplicate", "wrong-status", "redirect", "outage"):
            expected = 500 if mode in ("redirect", "outage") else 502
            request(port, "/v1/catalogs", expected, mode)
        request(port, "/v1/catalogs", 403, "login")
        request(port, "/v1/catalogs", 403, "ok", headers=((IDENTITY, "ok"),))
        assert request(fixture_port, "/_hits", 200) == b"0"

        headers = (("Authorization", "Bearer pasted"), ("Cookie", "session=pasted"),
                   (PROFILE, "browser"), ("X-HTTP-Method-Override", "DELETE"))
        assert request(port, "/v1/catalogs", 200, "ok", headers=headers) == b"api"
        for path in ("/healthz", "/metrics", "/openapi.yaml"):
            assert request(port, path, 200, "ok") == b"api"
        request(port, "/v1/catalogs", 200, "ok", method="HEAD")
        assert request(port, LOOKUP, 200, "ok", method="POST",
                       headers=(("Content-Type", "application/json"),), body=b'["value"]') == b"lookup"
        for method in ("POST", "PUT", "PATCH", "DELETE", "OPTIONS"):
            request(port, "/v1/catalogs", 405, "ok", method=method)
        request(port, LOOKUP.replace("team_1", "%2e%2e"), 405, "ok", method="POST")
        request(port, "/v1/redirect", 502, "ok")
        assert request(port, "/v1/accel", 200, "ok") == b"api"
        assert request(fixture_port, "/_hits", 200) == b"8"
        print("Managed console auth smoke passed.")
    except BaseException:
        for container in (console, fixture):
            subprocess.run(["docker", "logs", "--tail", "40", container], check=False)
        raise
    finally:
        subprocess.run(["docker", "rm", "-f", console, fixture], check=False)
        subprocess.run(["docker", "network", "rm", network], check=False)


if __name__ == "__main__":
    if sys.argv[1] == "--fixture":
        ThreadingHTTPServer(("0.0.0.0", 8080), Fixture).serve_forever()
    else:
        test(sys.argv[1])
