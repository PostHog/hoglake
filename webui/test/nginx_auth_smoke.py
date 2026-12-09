"""Test managed console auth against an issuer and a permissive API fixture."""

import http.client
import json
import subprocess
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from uuid import uuid4

IDENTITY = "X-Test-Signed-Identity"
PROFILE = "X-Hoglake-Auth-Profile"
UI_USER = "X-Hoglake-UI-User"
BEARER = "Bearer signed.read-only.token"
RW_BEARER = "Bearer signed.read-write.token"
LOOKUP = "/v1/catalogs/lake/namespaces/team_1/tables/Table-2/partitions/lookup?spec_id=0"
LOGOUT_TARGET = "https://idp.example.com/logout?client_id=abc123&logout_uri=https%3A%2F%2Fconsole.example.com%2F"
SESSION_COOKIE = "session_cookie"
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
        if self.path == "/_reset":
            Fixture.api_hits = 0
            self.respond(200, message=b"0")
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
                "ok-ro-user": (
                    204,
                    [
                        ("Authorization", BEARER),
                        (PROFILE, "operator_read_only"),
                        (UI_USER, "alice@example.com"),
                    ],
                ),
                "ok-rw-user": (
                    204,
                    [
                        ("Authorization", RW_BEARER),
                        (PROFILE, "operator_read_write"),
                        (UI_USER, "bob+ops:1@example.com"),
                    ],
                ),
                "ok-bad-user-quote": (
                    204,
                    [("Authorization", BEARER), (UI_USER, 'bad"quote@example.com')],
                ),
                "ok-bad-user-space": (
                    204,
                    [("Authorization", BEARER), (UI_USER, "bad space")],
                ),
                "ok-bad-user-dup": (
                    204,
                    [("Authorization", BEARER), (UI_USER, "a@example.com"), (UI_USER, "b@example.com")],
                ),
                "bad-profile": (
                    204,
                    [("Authorization", BEARER), (PROFILE, "operator_admin")],
                ),
                "bad-profile-case": (
                    204,
                    [("Authorization", BEARER), (PROFILE, "OPERATOR_READ_WRITE")],
                ),
                "dup-profile": (
                    204,
                    [
                        ("Authorization", BEARER),
                        (PROFILE, "operator_read_only"),
                        (PROFILE, "operator_read_only"),
                    ],
                ),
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
        profiles = self.headers.get_all(PROFILE)
        assert profiles in (["operator_read_only"], ["operator_read_write"]), self.headers
        expected_bearer = RW_BEARER if profiles == ["operator_read_write"] else BEARER
        assert self.headers.get_all("Authorization") == [expected_bearer], self.headers
        assert set(key.lower() for key in self.headers) <= {
            "host", "connection", "authorization", "accept", "content-type", "content-length", PROFILE.lower()
        }, self.headers
        if self.path == "/v1/redirect":
            self.respond(307, [("Location", "/v1/redirect-target"), ("Authorization", expected_bearer)])
        elif self.path == "/v1/accel":
            self.respond(200, [("X-Accel-Redirect", "/v1/redirect-target")], b"api")
        elif self.command == "POST" and profiles == ["operator_read_only"]:
            assert self.path == LOOKUP, self.path
            assert self.rfile.read(int(self.headers["Content-Length"])) == b'["value"]'
            self.respond(200, message=b"lookup")
        elif self.command in ("POST", "PUT", "PATCH", "DELETE"):
            assert profiles == ["operator_read_write"], self.headers
            length = int(self.headers.get("Content-Length", "0"))
            if length:
                self.rfile.read(length)
            self.respond(200, message=f"rw:{self.command}:{self.path}".encode())
        else:
            self.respond(200, [("Authorization", expected_bearer)], b"api")

    do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = do_PATCH = serve


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def request_raw(port, path, expected, identity=None, *, method="GET", headers=(), body=None, allow_location=False):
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
        forbidden = ("Authorization", "Refresh", "WWW-Authenticate", "X-Accel-Redirect")
        if not allow_location:
            forbidden = (*forbidden, "Location")
        for header in forbidden:
            assert response.getheader(header) is None, (path, header)
        assert BEARER.encode() not in content, path
        assert RW_BEARER.encode() not in content, path
        return response, content
    finally:
        connection.close()


def request(port, path, expected, identity=None, *, method="GET", headers=(), body=None):
    _, content = request_raw(port, path, expected, identity, method=method, headers=headers, body=body)
    return content


def wait_ready(port, path):
    for _ in range(30):
        try:
            return request(port, path, 200)
        except (OSError, http.client.HTTPException):
            time.sleep(0.25)
    raise RuntimeError(f"The service did not start on port {port}")


def assert_bad_env(image, env_args):
    proc = subprocess.run(
        ["docker", "run", "--rm", *LIMITS, *env_args, image],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert proc.returncode != 0, (env_args, proc.stdout, proc.stderr)


def test(image):
    # Verify invalid startup configurations fail closed.
    base_env = [
        "-e", "HOGLAKE_UI_AUTH_URL=http://fixture:8080/internal/check",
        "-e", f"HOGLAKE_UI_AUTH_HEADER={IDENTITY}",
        "-e", "HOGLAKE_API=http://fixture:8080",
    ]
    assert_bad_env(image, ["-e", f"HOGLAKE_UI_LOGOUT_URL={LOGOUT_TARGET}"])
    assert_bad_env(image, ["-e", f"HOGLAKE_UI_SESSION_COOKIE={SESSION_COOKIE}"])
    assert_bad_env(image, [*base_env, "-e", f"HOGLAKE_UI_SESSION_COOKIE={SESSION_COOKIE}"])
    assert_bad_env(image, [*base_env, "-e", "HOGLAKE_UI_LOGOUT_URL=http://idp.example.com/logout"])
    assert_bad_env(image, [*base_env, "-e", "HOGLAKE_UI_LOGOUT_URL=https://idp.example.com/logout;return 200"])
    assert_bad_env(
        image,
        [*base_env, "-e", f"HOGLAKE_UI_LOGOUT_URL={LOGOUT_TARGET}", "-e", "HOGLAKE_UI_SESSION_COOKIE=bad;cookie"],
    )

    network = f"console-smoke-{uuid4().hex[:12]}"
    fixture, console, console_logout = f"{network}-fixture", f"{network}-ui", f"{network}-ui-logout"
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
            *base_env, image,
        )
        port = int(docker("port", console, "8080/tcp").rsplit(":", 1)[1])
        probe = int(docker("port", console, "8081/tcp").rsplit(":", 1)[1])
        fixture_port = int(docker("port", fixture, "8080/tcp").rsplit(":", 1)[1])
        assert wait_ready(probe, "/health") == b"ok\n"
        assert wait_ready(fixture_port, "/_hits") == b"0"

        index = request(port, "/", 200, "ok")
        assert b'name="hoglake-ui-auth" content="proxy"' in index
        asset = index.split(b'src="', 1)[1].split(b'"', 1)[0].decode()
        for path in (
            "/", "/index.html", "/catalogs/lake", asset, "/v1/catalogs",
            "/healthz", "/metrics", "/openapi.yaml", "/__hoglake_ui_session",
        ):
            request(port, path, 403)
            request(port, path, 403, "denied")
            request(port, path, 502, "missing")
        for path in ("/index.html", "/catalogs/lake"):
            assert request(port, path, 200, "ok") == index
        request(port, asset, 200, "ok")
        request(port, "/health", 403)
        request(port, "/health", 404, "ok")
        request(port, "/__hoglake_ui_auth", 404, "ok")
        request(port, "/__hoglake_ui_logout", 404)
        request(port, "/__hoglake_ui_logout", 404, "ok")
        request(probe, "/v1/catalogs", 404)
        request(probe, "/health", 405, method="POST")

        for mode in (
            "malformed", "duplicate", "wrong-status", "redirect", "outage",
            "bad-profile", "bad-profile-case", "dup-profile",
        ):
            expected = 500 if mode in ("redirect", "outage") else 502
            request(port, "/v1/catalogs", expected, mode)
        request(port, "/v1/catalogs", 403, "login")
        request(port, "/v1/catalogs", 403, "ok", headers=((IDENTITY, "ok"),))
        assert request(fixture_port, "/_hits", 200) == b"0"

        # Session endpoint JSON, access levels, and user sanitization.
        resp, body = request_raw(port, "/__hoglake_ui_session", 200, "ok")
        assert resp.getheader("Cache-Control") == "no-store"
        assert json.loads(body) == {"user": None, "access": "read_only", "logout_url": None}

        _, body = request_raw(port, "/__hoglake_ui_session", 200, "ok-ro-user")
        assert json.loads(body) == {"user": "alice@example.com", "access": "read_only", "logout_url": None}

        _, body = request_raw(port, "/__hoglake_ui_session", 200, "ok-rw-user")
        assert json.loads(body) == {"user": "bob+ops:1@example.com", "access": "read_write", "logout_url": None}

        for bad_user in ("ok-bad-user-quote", "ok-bad-user-space", "ok-bad-user-dup"):
            _, body = request_raw(port, "/__hoglake_ui_session", 200, bad_user)
            assert json.loads(body) == {"user": None, "access": "read_only", "logout_url": None}, (bad_user, body)
        request(port, "/__hoglake_ui_session", 405, "ok-rw-user", method="POST")
        assert request(fixture_port, "/_hits", 200) == b"0"

        # Read-only API routing.
        headers = (("Authorization", "Bearer pasted"), ("Cookie", "session=pasted"),
                   (PROFILE, "operator_read_write"), ("X-HTTP-Method-Override", "DELETE"))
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

        # Read-write API routing.
        request(fixture_port, "/_reset", 200)
        for method in ("POST", "PUT", "PATCH", "DELETE"):
            assert request(
                port, "/v1/catalogs", 200, "ok-rw-user", method=method,
                headers=(("Content-Type", "application/json"), (PROFILE, "operator_read_only")),
                body=b"{}",
            ) == f"rw:{method}:/v1/catalogs".encode()
        request(port, "/v1/catalogs", 405, "ok-rw-user", method="OPTIONS")
        for path in ("/healthz", "/metrics", "/openapi.yaml", "/", "/index.html"):
            request(port, path, 405, "ok-rw-user", method="POST")
        assert request(fixture_port, "/_hits", 200) == b"4"

        # Logout-enabled container: session includes logout_url, logout clears cookies & redirects.
        docker(
            "run", "-d", "--name", console_logout, *LIMITS, "--network", network,
            "-p", "127.0.0.1::8080", "-p", "127.0.0.1::8081",
            *base_env,
            "-e", f"HOGLAKE_UI_LOGOUT_URL={LOGOUT_TARGET}",
            "-e", f"HOGLAKE_UI_SESSION_COOKIE={SESSION_COOKIE}",
            image,
        )
        logout_port = int(docker("port", console_logout, "8080/tcp").rsplit(":", 1)[1])
        logout_probe = int(docker("port", console_logout, "8081/tcp").rsplit(":", 1)[1])
        assert wait_ready(logout_probe, "/health") == b"ok\n"

        _, body = request_raw(logout_port, "/__hoglake_ui_session", 200, "ok-ro-user")
        assert json.loads(body) == {
            "user": "alice@example.com",
            "access": "read_only",
            "logout_url": "/__hoglake_ui_logout",
        }

        # Works without auth (or even when denied) so locked-out users can sign out.
        for method, identity, extra_headers in (
            ("GET", None, ()),
            ("GET", "denied", (("Sec-Fetch-Site", "same-origin"),)),
            ("POST", None, (("Sec-Fetch-Site", "same-origin"),)),
        ):
            resp, _ = request_raw(
                logout_port, "/__hoglake_ui_logout", 302, identity,
                method=method, headers=extra_headers, allow_location=True,
            )
            assert resp.getheader("Location") == LOGOUT_TARGET
            assert resp.getheader("Cache-Control") == "no-store"
            assert resp.getheader("Clear-Site-Data") == '"cookies", "storage"'
            cookies = resp.headers.get_all("Set-Cookie") or []
            expected_cookies = [
                f"{name}=; Path=/; Max-Age=0; HttpOnly; Secure; SameSite=Lax"
                for name in (
                    SESSION_COOKIE,
                    f"{SESSION_COOKIE}-0",
                    f"{SESSION_COOKIE}-1",
                    f"{SESSION_COOKIE}-2",
                    f"{SESSION_COOKIE}-3",
                )
            ]
            assert cookies == expected_cookies, cookies

        # Cross-site CSRF attempt and disallowed methods must not clear cookies or redirect.
        resp, _ = request_raw(
            logout_port, "/__hoglake_ui_logout", 403,
            headers=(("Sec-Fetch-Site", "cross-site"),),
        )
        assert resp.getheader("Clear-Site-Data") is None
        assert resp.headers.get_all("Set-Cookie") is None
        assert resp.getheader("Cache-Control") == "no-store"

        for bad_method in ("PUT", "DELETE", "PATCH"):
            resp, _ = request_raw(logout_port, "/__hoglake_ui_logout", 405, method=bad_method)
            assert resp.getheader("Clear-Site-Data") is None
            assert resp.headers.get_all("Set-Cookie") is None

        print("Managed console auth smoke passed.")
    except BaseException:
        for container in (console, console_logout, fixture):
            subprocess.run(["docker", "logs", "--tail", "40", container], check=False)
        raise
    finally:
        subprocess.run(["docker", "rm", "-f", console, console_logout, fixture], check=False)
        subprocess.run(["docker", "network", "rm", network], check=False)


if __name__ == "__main__":
    if sys.argv[1] == "--fixture":
        ThreadingHTTPServer(("0.0.0.0", 8080), Fixture).serve_forever()
    else:
        test(sys.argv[1])
