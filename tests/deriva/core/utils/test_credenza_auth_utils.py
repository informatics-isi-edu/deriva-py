import base64
import http.server
import io
import json
import os
import stat
import sys
import tempfile
import threading
import unittest
from argparse import Namespace
from unittest import mock
from urllib.parse import parse_qs

from requests.exceptions import ConnectionError, HTTPError

from deriva.core import write_credential
from deriva.core.utils import credenza_auth_utils as cau

HOST = "example.org"
OLD_TOKEN = "old-token"
NEW_TOKEN = "new-token"


class _Stdin(io.StringIO):
    """Answers the device login prompt."""

    def isatty(self):
        return True


def _response(body):
    resp = mock.Mock()
    resp.json.return_value = body
    resp.raise_for_status.return_value = None
    return resp


class DeviceLoginTests(unittest.TestCase):
    """CredenzaAuthUtilCLI.login: reuse of an existing session, and revocation of the one it replaces."""

    def setUp(self):
        self.cli = cau.CredenzaAuthUtilCLI("test", "test")
        self.api = mock.Mock(spec=cau.CredenzaAuthUtil)
        self.cli._api = self.api
        self.stored = {"token": OLD_TOKEN}
        self.api.show_token.side_effect = lambda host: self.stored["token"]
        self.api.get_session.return_value = {"client": {"id": "user"}}

        # The device flow's two requests: the authorization request, then the token request.
        http = mock.Mock()
        http.post.side_effect = [
            _response({"verification_uri": "https://example.org/device", "device_code": "dc"}),
            _response({"access_token": NEW_TOKEN, "token_type": "bearer", "expires_in": 1800}),
        ]
        patcher = mock.patch.object(cau, "get_new_requests_session", return_value=http)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.http = http

    def _login(self, answer="y\n", **flags):
        args = Namespace(host=HOST, force=False, refresh=False, show_token=False, scope=None,
                         no_bdbag_keychain=True, bdbag_keychain_file=None)
        for name, value in flags.items():
            setattr(args, name, value)
        with mock.patch("sys.stdin", _Stdin(answer)), mock.patch("sys.stdout", io.StringIO()):
            return self.cli.login(args)

    def test_valid_session_is_reused_without_force(self):
        result = self._login()
        self.assertIn("already logged in", result)
        self.http.post.assert_not_called()
        self.api.revoke_token.assert_not_called()

    def test_force_revokes_the_replaced_session(self):
        result = self._login(force=True)
        self.assertIn("successfully logged in", result)
        self.api.save_credential.assert_called_once_with(HOST, NEW_TOKEN)
        self.api.revoke_token.assert_called_once_with(HOST, OLD_TOKEN)

    def test_revocation_follows_the_new_credential(self):
        calls = []
        self.api.save_credential.side_effect = lambda *a, **k: calls.append("save")
        self.api.revoke_token.side_effect = lambda *a, **k: calls.append("revoke")
        self._login(force=True)
        self.assertEqual(calls, ["save", "revoke"])

    def test_cancelled_login_keeps_the_existing_session(self):
        result = self._login(answer="n\n", force=True)
        self.assertIn("cancelled", result)
        self.api.save_credential.assert_not_called()
        self.api.revoke_token.assert_not_called()

    def test_refresh_starts_a_new_login_despite_a_valid_session(self):
        result = self._login(refresh=True)
        self.assertIn("successfully logged in", result)
        self.api.get_session.assert_not_called()
        authz_form = self.http.post.call_args_list[0].kwargs["data"]
        self.assertIn(("refresh", "true"), authz_form)
        self.api.revoke_token.assert_called_once_with(HOST, OLD_TOKEN)

    def test_expired_session_token_is_revoked_when_replaced(self):
        self.api.get_session.return_value = None
        self._login()
        self.api.revoke_token.assert_called_once_with(HOST, OLD_TOKEN)

    def test_no_previous_token_revokes_nothing(self):
        self.stored["token"] = None
        self.api.get_session.return_value = None
        self._login()
        self.api.revoke_token.assert_not_called()

    def test_revocation_failure_does_not_fail_the_login(self):
        self.api.revoke_token.side_effect = HTTPError("503")
        with self.assertLogs(cau.logger, level="WARNING"):
            result = self._login(force=True)
        self.assertIn("successfully logged in", result)
        self.api.save_credential.assert_called_once_with(HOST, NEW_TOKEN)


    def test_replaced_service_token_is_not_revoked(self):
        """A service-login token was issued to another client; /revoke would refuse deriva-py."""
        self.api.load_credential.return_value = {"bearer-token": OLD_TOKEN, "auth_type": "service"}
        result = self._login(force=True)
        self.assertIn("successfully logged in", result)
        self.api.revoke_token.assert_not_called()


class RevokeTokenTests(unittest.TestCase):

    def test_posts_token_and_client_id_to_revoke_endpoint(self):
        http = mock.Mock()
        http.post.return_value = _response({})
        with mock.patch.object(cau, "get_new_requests_session", return_value=http):
            cau.CredenzaAuthUtil(credential_file="unused").revoke_token(HOST, OLD_TOKEN)
        url = http.post.call_args.args[0]
        self.assertEqual(url, "https://example.org/authn/revoke")
        self.assertEqual(http.post.call_args.kwargs["data"],
                         [("token", OLD_TOKEN), ("client_id", cau.CLIENT_ID)])


ROBOT = "robot1"
ROBOT_SECRET = "robot-secret-1"


def _robot_entry(**overrides):
    entry = {"client_id": ROBOT, "auth_method": "client_secret_basic", "client_secret": ROBOT_SECRET,
             "resource": ["urn:deriva:rest:service:all"]}
    entry.update(overrides)
    return entry


def _write_client_credentials(path, hosts, **top_level):
    doc = {"version": 1, "hosts": hosts}
    doc.update(top_level)
    with open(path, "w") as fh:
        json.dump(doc, fh)


def _read_json(path):
    with open(path) as fh:
        return json.load(fh)


class _Clock:
    def __init__(self):
        self.now = 1000.0

    def monotonic(self):
        return self.now


class RenewingCredentialTests(unittest.TestCase):
    """CredenzaClientCredentialsAuth's schedule, secret handling and failure handling."""

    def setUp(self):
        self.clock = _Clock()
        self.minted = []
        self.revoked = []
        self.expires_in = 1000

        def mint(token_url, *, auth_method, resources, **kwargs):
            self.minted.append(kwargs)
            return {"access_token": f"tok{len(self.minted)}", "token_type": "bearer",
                    "expires_in": self.expires_in}

        patches = [
            mock.patch.object(cau, "time", self.clock),
            mock.patch.object(cau, "request_client_token", side_effect=mint),
            mock.patch.object(cau, "revoke_client_token",
                              side_effect=lambda url, token, **k: self.revoked.append((url, token, k))),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        self.mint = cau.request_client_token

    def _auth(self, **overrides):
        return cau.CredenzaClientCredentialsAuth(HOST, _robot_entry(**overrides))

    def test_mints_on_first_use(self):
        auth = self._auth()
        self.assertEqual(auth.token(), "tok1")
        self.assertEqual(self.minted, [{"client_id": ROBOT, "client_secret": ROBOT_SECRET}])
        self.assertEqual(auth.token_url, "https://example.org/authn/token")
        self.assertEqual(auth.revoke_url, "https://example.org/authn/revoke")

    def test_renews_at_80_percent_and_revokes_the_replaced_token(self):
        auth = self._auth()
        auth.token()
        self.clock.now += 799
        self.assertEqual(auth.token(), "tok1")
        self.clock.now += 1
        self.assertEqual(auth.token(), "tok2")
        self.assertEqual(len(self.revoked), 1)
        url, token, kwargs = self.revoked[0]
        self.assertEqual((url, token), ("https://example.org/authn/revoke", "tok1"))
        self.assertEqual(kwargs["auth_method"], "client_secret_basic")
        self.assertEqual(kwargs["client_secret"], ROBOT_SECRET)

    def test_secret_file_read_at_every_mint(self):
        with tempfile.TemporaryDirectory() as d:
            secret_file = os.path.join(d, "s")
            with open(secret_file, "w") as fh:
                fh.write("first\n")
            entry = _robot_entry(client_secret_file=secret_file)
            del entry["client_secret"]
            auth = cau.CredenzaClientCredentialsAuth(HOST, entry)
            auth.token()
            with open(secret_file, "w") as fh:
                fh.write("rotated\n")
            self.clock.now += 800
            auth.token()
        self.assertEqual([m["client_secret"] for m in self.minted], ["first", "rotated"])

    def test_inline_secret_reread_from_the_client_credentials_file(self):
        with tempfile.TemporaryDirectory() as d:
            cc = os.path.join(d, "client-credentials.json")
            _write_client_credentials(cc, {HOST: _robot_entry()})
            auth = self._auth(client_credentials_file=cc)
            auth.token()
            _write_client_credentials(cc, {HOST: _robot_entry(client_secret="rotated")})
            self.clock.now += 800
            auth.token()
        self.assertEqual([m["client_secret"] for m in self.minted], [ROBOT_SECRET, "rotated"])

    def test_failed_renewal_keeps_the_current_token_and_retries_later(self):
        auth = self._auth()
        auth.token()
        self.clock.now += 800  # renewal due; 200 s left
        self.mint.side_effect = ConnectionError("Credenza unreachable")
        with self.assertLogs(cau.logger, level="ERROR"):
            self.assertEqual(auth.token(), "tok1")
        calls = self.mint.call_count
        self.clock.now += 30  # before the retry (min(60, 200/2) = 60 s)
        self.assertEqual(auth.token(), "tok1")
        self.assertEqual(self.mint.call_count, calls)
        self.mint.side_effect = lambda url, **k: {"access_token": "tok-new", "expires_in": 1000}
        self.clock.now += 31
        self.assertEqual(auth.token(), "tok-new")

    def test_expired_token_is_not_kept(self):
        auth = self._auth()
        auth.token()
        self.mint.side_effect = ConnectionError("Credenza unreachable")
        self.clock.now += 1001
        with self.assertRaises(ConnectionError):
            auth.token()

    def test_first_mint_failure_raises(self):
        self.mint.side_effect = HTTPError("401")
        with self.assertRaises(HTTPError):
            self._auth().token()

    def test_without_a_usable_token_failures_back_off(self):
        """A disabled client's token expires: requests then fail at once, and the token
        endpoint is tried again only every RETRY_SECONDS, not on every request."""
        auth = self._auth()
        auth.token()
        self.mint.side_effect = HTTPError("401 unauthorized_client")
        self.clock.now += 1001  # expired; renewals failed meanwhile
        with self.assertLogs(cau.logger, level="ERROR"):
            with self.assertRaises(HTTPError):
                auth.token()
        calls = self.mint.call_count
        for _ in range(5):
            self.clock.now += 10  # 50 s in all: no new attempt yet
            with self.assertRaises(HTTPError):
                auth.token()
        self.assertEqual(self.mint.call_count, calls)
        self.clock.now += 10  # 60 s: the next attempt is due
        with self.assertRaises(HTTPError):
            auth.token()
        self.assertEqual(self.mint.call_count, calls + 1)
        self.mint.side_effect = lambda url, **k: {"access_token": "tok-back", "expires_in": 1000}
        self.clock.now += 60
        self.assertEqual(auth.token(), "tok-back")
        self.assertEqual(auth.token(), "tok-back")  # back to the normal schedule

    def test_first_mint_failure_backs_off_too(self):
        self.mint.side_effect = ConnectionError("Credenza unreachable")
        auth = self._auth()
        with self.assertLogs(cau.logger, level="ERROR"):
            with self.assertRaises(ConnectionError):
                auth.token()
        with self.assertRaises(ConnectionError):
            auth.token()
        self.assertEqual(self.mint.call_count, 1)

    def test_forced_mint_skipped_when_already_replaced(self):
        auth = self._auth()
        auth.token()
        self.assertEqual(auth.token(force=True, stale="tok1"), "tok2")
        self.assertEqual(auth.token(force=True, stale="tok1"), "tok2")  # another 401 for the old token
        self.assertEqual(len(self.minted), 2)

    def test_concurrent_first_use_mints_once(self):
        auth = self._auth()
        start = threading.Barrier(8)
        results = []

        def use():
            start.wait()
            results.append(auth.token())
        threads = [threading.Thread(target=use) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(set(results), {"tok1"})
        self.assertEqual(len(self.minted), 1)

    def test_revoke_revokes_and_forgets_the_current_token(self):
        auth = self._auth()
        auth.token()
        self.assertTrue(auth.revoke())
        self.assertEqual(len(self.revoked), 1)
        url, token, kwargs = self.revoked[0]
        self.assertEqual((url, token), ("https://example.org/authn/revoke", "tok1"))
        self.assertEqual(kwargs["client_secret"], ROBOT_SECRET)  # authenticated as the robot
        self.assertEqual(auth.token(), "tok2")  # still usable: the next request mints
        self.assertEqual(len(self.revoked), 1)  # the revoked token is not revoked again

    def test_revoke_without_a_token_does_nothing(self):
        auth = self._auth()
        self.assertFalse(auth.revoke())
        auth.token()
        auth.revoke()
        self.assertFalse(auth.revoke())  # a second call
        self.assertEqual(len(self.revoked), 1)

    def test_revoke_failure_is_logged_and_the_token_still_forgotten(self):
        auth = self._auth()
        auth.token()
        cau.revoke_client_token.side_effect = ConnectionError("Credenza unreachable")
        with self.assertLogs(cau.logger, level="WARNING"):
            self.assertFalse(auth.revoke())
        self.assertEqual(auth.token(), "tok2")

    def test_entry_validation(self):
        for entry in ({"auth_method": "client_secret_basic", "client_secret": "s"},
                      _robot_entry(client_secret_file="/x"),
                      {"client_id": ROBOT, "auth_method": "client_secret_basic"},
                      _robot_entry(auth_method="nonesuch")):
            with self.assertRaises(cau.UsageException, msg=entry):
                cau.CredenzaClientCredentialsAuth(HOST, entry)

    def test_token_url_from_entry_and_scheme(self):
        auth = cau.CredenzaClientCredentialsAuth("localhost:8080", _robot_entry(), scheme="http")
        self.assertEqual(auth.token_url, "http://localhost:8080/authn/token")
        auth = self._auth(token_url="https://auth.example.org/authn/token")
        self.assertEqual(auth.revoke_url, "https://auth.example.org/authn/revoke")


class _CredenzaLike(http.server.BaseHTTPRequestHandler):
    """A token endpoint, a revoke endpoint, and a resource that needs a live token."""

    state = None  # set per test: {"issued": [], "revoked": [], "dead": set(), "requests": []}

    def _form(self):
        length = int(self.headers.get("Content-Length") or 0)
        return parse_qs(self.rfile.read(length).decode()) if length else {}

    def _send(self, status, body=None):
        data = json.dumps(body or {}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        state = self.state
        if self.path == "/authn/token":
            self._form()
            token = f"tok{len(state['issued']) + 1}"
            state["issued"].append((token, self.headers.get("Authorization")))
            return self._send(200, {"access_token": token, "token_type": "bearer", "expires_in": 1000})
        if self.path == "/authn/revoke":
            form = self._form()
            state["revoked"].append((form.get("token", [None])[0], self.headers.get("Authorization")))
            return self._send(200)
        self._form()
        self._resource()

    def do_GET(self):
        self._resource()

    def _resource(self):
        token = (self.headers.get("Authorization") or "")[len("Bearer "):]
        self.state["requests"].append(token)
        live = token and token not in self.state["dead"] and token not in [t for t, _ in self.state["revoked"]]
        self._send(200 if live else 401, {"token": token})

    def log_message(self, format, *args):
        pass


class RenewingCredentialEndToEndTests(unittest.TestCase):
    """A DerivaBinding built from a client-credentials file entry, against a local server: the
    token is minted, renewed, revoked, and recovered after a 401."""

    def setUp(self):
        self.state = {"issued": [], "revoked": [], "dead": set(), "requests": []}
        _CredenzaLike.state = self.state
        self.server = http.server.HTTPServer(("127.0.0.1", 0), _CredenzaLike)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.host = f"127.0.0.1:{self.server.server_port}"
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.cred = os.path.join(self.dir.name, "credential.json")
        self.cc = os.path.join(self.dir.name, "client-credentials.json")
        write_credential(self.cred, {self.host: {"bearer-token": "ignored-static-token"}})
        _write_client_credentials(self.cc, {self.host: _robot_entry(token_url=f"http://{self.host}/authn/token")})

    def _binding(self):
        from deriva.core import get_credential, DerivaBinding
        creds = get_credential(self.host, credential_file=self.cred, globus_credential_file=None,
                               client_credentials_file=self.cc)
        return DerivaBinding("http", self.host, credentials=creds)

    def test_binding_uses_the_renewing_credential(self):
        binding = self._binding()
        self.assertIsInstance(binding._session.auth, cau.CredenzaClientCredentialsAuth)
        self.assertNotIn("Authorization", binding._session.headers)  # client-credentials wins
        self.assertEqual(binding.get("/resource").json()["token"], "tok1")
        expected = "Basic " + base64.b64encode(f"{ROBOT}:{ROBOT_SECRET}".encode()).decode()
        self.assertEqual(self.state["issued"][0][1], expected)

    def test_renewal_revokes_the_replaced_token(self):
        binding = self._binding()
        binding.get("/resource")
        binding._auth._renew_at = 0  # renewal due
        self.assertEqual(binding.get("/resource").json()["token"], "tok2")
        self.assertEqual([t for t, _ in self.state["revoked"]], ["tok1"])
        self.assertTrue(self.state["revoked"][0][1].startswith("Basic "))  # authenticated as the robot

    def test_401_remints_and_resends_once(self):
        binding = self._binding()
        binding.get("/resource")
        self.state["dead"].add("tok1")  # e.g. the session store was flushed
        resp = binding.post("/resource", data=b"payload")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json()["token"], "tok2")
        self.assertEqual(self.state["requests"], ["tok1", "tok1", "tok2"])

    def test_401_resent_only_once(self):
        binding = self._binding()
        binding.get("/resource")
        self.state["dead"].update({"tok1", "tok2"})
        with self.assertRaises(HTTPError):
            binding.get("/resource")
        self.assertEqual(self.state["requests"], ["tok1", "tok1", "tok2"])

    def test_streamed_body_not_resent(self):
        binding = self._binding()
        binding.get("/resource")
        self.state["dead"].add("tok1")
        with self.assertRaises(HTTPError):
            binding.post("/resource", data=io.BytesIO(b"stream"))
        self.assertEqual(binding.get("/resource").json()["token"], "tok2")  # the next request recovers

    def test_close_revokes_the_robot_token(self):
        binding = self._binding()
        binding.get("/resource")
        binding.close()
        self.assertEqual([t for t, _ in self.state["revoked"]], ["tok1"])
        self.assertTrue(self.state["revoked"][0][1].startswith("Basic "))  # authenticated as the robot
        binding.close()  # a second call revokes nothing
        self.assertEqual(len(self.state["revoked"]), 1)
        self.assertEqual(binding.get("/resource").json()["token"], "tok2")  # still usable

    def test_close_leaves_a_person_login_alone(self):
        """close() on a binding with an ordinary bearer token sends nothing to the server and
        leaves the token in place."""
        from deriva.core import get_credential, DerivaBinding
        creds = get_credential(self.host, credential_file=self.cred, globus_credential_file=None,
                               client_credentials_file=None)
        binding = DerivaBinding("http", self.host, credentials=creds)
        self.assertEqual(binding.get("/resource").json()["token"], "ignored-static-token")
        binding.close()
        binding.close()
        self.assertEqual(self.state["revoked"], [])
        self.assertEqual(self.state["issued"], [])
        self.assertEqual(binding._session.headers["Authorization"], "Bearer ignored-static-token")
        self.assertEqual(binding.get("/resource").json()["token"], "ignored-static-token")

    def test_close_without_credentials(self):
        from deriva.core import DerivaBinding
        binding = DerivaBinding("http", self.host, credentials=None)
        binding.close()
        self.assertEqual(self.state["revoked"], [])


class CredentialFileTests(unittest.TestCase):
    """get_credential, and the credential file of tokens: read-modify-write under its own lock."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.cred = os.path.join(self.dir.name, "credential.json")
        self.cc = os.path.join(self.dir.name, "client-credentials.json")

    def _get_credential(self, host=HOST, **kwargs):
        from deriva.core import get_credential
        kwargs.setdefault("client_credentials_file", self.cc)
        return get_credential(host, credential_file=self.cred, globus_credential_file=None, **kwargs)

    def test_get_credential_adds_the_robot_entry(self):
        write_credential(self.cred, {HOST: {"bearer-token": OLD_TOKEN, "auth_type": "service"}})
        _write_client_credentials(self.cc, {HOST: _robot_entry()})
        creds = self._get_credential()
        self.assertEqual(creds["bearer-token"], OLD_TOKEN)
        self.assertEqual(creds["client-credentials"],
                         dict(_robot_entry(), client_credentials_file=os.path.abspath(self.cc)))
        self.assertEqual(_read_json(self.cc)["hosts"][HOST], _robot_entry())  # nothing written back

    def test_get_credential_robot_only(self):
        _write_client_credentials(self.cc, {HOST.upper(): _robot_entry()})
        self.assertEqual(self._get_credential(HOST.upper())["client-credentials"]["client_id"], ROBOT)

    def test_get_credential_without_a_robot_entry(self):
        write_credential(self.cred, {HOST: {"bearer-token": OLD_TOKEN}})
        self.assertEqual(self._get_credential(), {"bearer-token": OLD_TOKEN})  # no file
        _write_client_credentials(self.cc, {"other.example.org": _robot_entry()})
        self.assertEqual(self._get_credential(), {"bearer-token": OLD_TOKEN})
        self.assertIsNone(self._get_credential("nowhere.example.org"))

    def test_get_credential_can_skip_the_client_credentials_file(self):
        _write_client_credentials(self.cc, {HOST: _robot_entry()})
        self.assertIsNone(self._get_credential(client_credentials_file=None))

    def test_unknown_client_credentials_file_refused(self):
        for doc in ({"version": 2, "hosts": {}}, {"hosts": {}}, {"version": 1, "hosts": []}, []):
            with open(self.cc, "w") as fh:
                json.dump(doc, fh)
            with self.assertRaises(ValueError, msg=doc):
                self._get_credential()

    def test_save_credential_keeps_other_hosts_and_keys(self):
        write_credential(self.cred, {HOST: {"other-key": 1}, "other": {"cookie": "a=b"}})
        api = cau.CredenzaAuthUtil(credential_file=self.cred)
        api.save_credential(HOST, NEW_TOKEN, auth_type="service")
        self.assertEqual(_read_json(self.cred)[HOST], {"other-key": 1, "bearer-token": NEW_TOKEN,
                                                       "auth_type": "service"})
        api.save_credential(HOST, None)
        self.assertEqual(_read_json(self.cred), {HOST: {"other-key": 1}, "other": {"cookie": "a=b"}})

    def test_save_credential_none_removes_an_empty_entry(self):
        write_credential(self.cred, {HOST: {"bearer-token": OLD_TOKEN, "auth_type": "user"}})
        api = cau.CredenzaAuthUtil(credential_file=self.cred)
        api.save_credential(HOST, None)
        self.assertNotIn(HOST, _read_json(self.cred))

    def test_save_credential_does_not_lose_a_concurrent_change(self):
        """Two writers that each read the file before the other wrote: both changes survive."""
        write_credential(self.cred, {})
        first = cau.CredenzaAuthUtil(credential_file=self.cred)
        second = cau.CredenzaAuthUtil(credential_file=self.cred)
        first.load_credential(HOST)
        second.load_credential(HOST)  # both have read (and cached) the empty file
        first.save_credential(HOST, NEW_TOKEN)
        second.save_credential("other.example.org", OLD_TOKEN, auth_type="service")
        data = _read_json(self.cred)
        self.assertEqual(data[HOST]["bearer-token"], NEW_TOKEN)
        self.assertEqual(data["other.example.org"]["bearer-token"], OLD_TOKEN)

    def test_update_credential_rewrites_in_place_under_the_file_lock(self):
        """The lock is on the credential file itself, as every deriva-py takes it."""
        from deriva.core.utils import core_utils
        write_credential(self.cred, {"a": {"bearer-token": "x"}})
        inode = os.stat(self.cred).st_ino
        blocked = []

        def update(credential):
            try:
                with core_utils.lock_file(self.cred, mode="r", exclusive=False, timeout=0):
                    pass
            except core_utils.portalocker.LockException:
                blocked.append(True)
            credential["b"] = {"bearer-token": "y"}
        core_utils.update_credential(update, self.cred)
        self.assertEqual(blocked, [True])
        self.assertEqual(_read_json(self.cred), {"a": {"bearer-token": "x"}, "b": {"bearer-token": "y"}})
        if sys.platform != "win32":
            self.assertEqual(os.stat(self.cred).st_ino, inode)  # rewritten, not replaced
            self.assertEqual(stat.S_IMODE(os.stat(self.cred).st_mode), 0o600)

    def test_update_credential_creates_the_file(self):
        from deriva.core.utils import core_utils
        cred = os.path.join(self.dir.name, "new", "credential.json")
        core_utils.update_credential(lambda c: c.update({HOST: {"bearer-token": "t"}}), cred)
        self.assertEqual(_read_json(cred), {HOST: {"bearer-token": "t"}})
        if sys.platform != "win32":
            self.assertEqual(stat.S_IMODE(os.stat(cred).st_mode), 0o600)

    def test_service_login_saves_only_the_token(self):
        write_credential(self.cred, {"other": {"cookie": "a=b"}})
        http = mock.Mock()
        http.post.return_value = _response({"access_token": NEW_TOKEN, "token_type": "bearer",
                                            "expires_in": 600})
        http.headers = {}
        with mock.patch.object(cau, "get_new_requests_session", return_value=http):
            cau.CredenzaAuthUtil(credential_file=self.cred, client_credentials_file=self.cc).service_login(
                HOST, auth_method="client_secret_basic", client_id="svc", client_secret="s",
                no_bdbag_keychain=True)
        form = http.post.call_args.kwargs["data"]
        self.assertIn(("grant_type", "client_credentials"), form)
        self.assertIn(("resource", "urn:deriva:rest:service:all"), form)
        self.assertTrue(http.headers["Authorization"].startswith("Basic "))
        self.assertEqual(_read_json(self.cred), {"other": {"cookie": "a=b"},
                                                 HOST: {"bearer-token": NEW_TOKEN, "auth_type": "service"}})
        self.assertFalse(os.path.exists(self.cc))


class ClientCredentialsFileTests(unittest.TestCase):
    """update_client_credentials: sidecar lock, atomic replace, unknown keys kept."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.cc = os.path.join(self.dir.name, "client-credentials.json")

    def test_created_with_the_version(self):
        from deriva.core.utils import core_utils
        core_utils.update_client_credentials(lambda hosts: hosts.update({HOST: _robot_entry()}), self.cc)
        self.assertEqual(_read_json(self.cc), {"version": 1, "hosts": {HOST: _robot_entry()}})
        if sys.platform != "win32":
            self.assertEqual(stat.S_IMODE(os.stat(self.cc).st_mode), 0o600)
        # no temporary file left behind
        self.assertEqual(sorted(os.listdir(self.dir.name)),
                         ["client-credentials.json", "client-credentials.json.lock"])

    def test_unknown_keys_kept(self):
        from deriva.core.utils import core_utils
        other = {"client_id": "other", "future_key": 1}
        _write_client_credentials(self.cc, {"other.example.org": other}, future_top_level="kept")
        core_utils.update_client_credentials(lambda hosts: hosts.update({HOST: _robot_entry()}), self.cc)
        doc = _read_json(self.cc)
        self.assertEqual(doc["future_top_level"], "kept")
        self.assertEqual(doc["hosts"], {"other.example.org": other, HOST: _robot_entry()})

    def test_other_version_refused_and_left_alone(self):
        from deriva.core.utils import core_utils
        _write_client_credentials(self.cc, {}, version=2)
        with self.assertRaises(ValueError):
            core_utils.update_client_credentials(lambda hosts: hosts.update({HOST: _robot_entry()}), self.cc)
        self.assertEqual(_read_json(self.cc), {"version": 2, "hosts": {}})

    def test_written_under_the_sidecar_lock(self):
        from deriva.core.utils import core_utils
        blocked = []

        def update(hosts):
            try:
                with core_utils.lock_file(self.cc + ".lock", mode="a", exclusive=True, timeout=0):
                    pass
            except core_utils.portalocker.LockException:
                blocked.append(True)
            hosts[HOST] = _robot_entry()
        core_utils.update_client_credentials(update, self.cc)
        self.assertEqual(blocked, [True])


class InstallRobotTests(unittest.TestCase):

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.cred = os.path.join(self.dir.name, "credential.json")
        self.cc = os.path.join(self.dir.name, "client-credentials.json")
        self.bundle = os.path.join(self.dir.name, "robot.bundle")
        self.api = cau.CredenzaAuthUtil(credential_file=self.cred, client_credentials_file=self.cc)
        keychain = mock.patch.object(cau.bdbkc, "update_keychain")
        self.keychain = keychain.start()
        self.addCleanup(keychain.stop)

    def _write_bundle(self, **overrides):
        bundle = {"version": 1, "hostname": HOST, "token_url": f"https://{HOST}/authn/token",
                  "client-credentials": _robot_entry()}
        bundle.update(overrides)
        with open(self.bundle, "w") as fh:
            json.dump(bundle, fh)

    def test_inline(self):
        write_credential(self.cred, {HOST: {"bearer-token": OLD_TOKEN}})
        _write_client_credentials(self.cc, {"other": {"client_id": "other"}})
        self._write_bundle()
        self.assertEqual(self.api.install_robot(self.bundle, host=HOST), HOST)
        self.assertEqual(_read_json(self.cc), {"version": 1, "hosts": {"other": {"client_id": "other"},
                                                                       HOST: _robot_entry()}})
        self.assertEqual(_read_json(self.cred), {HOST: {"bearer-token": OLD_TOKEN}})  # tokens untouched
        self.assertFalse(os.path.exists(self.bundle))
        self.keychain.assert_not_called()

    def test_secret_out(self):
        self._write_bundle()
        secret_file = os.path.join(self.dir.name, "secrets", "robot1")
        self.api.install_robot(self.bundle, secret_out=secret_file)
        entry = _read_json(self.cc)["hosts"][HOST]
        self.assertNotIn("client_secret", entry)
        self.assertEqual(entry["client_secret_file"], os.path.realpath(secret_file))
        with open(secret_file) as fh:
            self.assertEqual(fh.read().strip(), ROBOT_SECRET)
        if sys.platform != "win32":
            self.assertEqual(stat.S_IMODE(os.stat(secret_file).st_mode), 0o600)

    def test_refusals_leave_the_bundle(self):
        for overrides, host in (({}, "other.example.org"),
                                ({"version": 2}, None),
                                ({"client-credentials": {"client_id": ROBOT}}, None),
                                ({"hostname": ""}, None)):
            self._write_bundle(**overrides)
            with self.assertRaises(cau.UsageException, msg=overrides):
                self.api.install_robot(self.bundle, host=host)
            self.assertTrue(os.path.exists(self.bundle))
        self.assertFalse(os.path.exists(self.cc))

    def test_client_credentials_file_of_another_version_refused(self):
        _write_client_credentials(self.cc, {}, version=2)
        self._write_bundle()
        secret_file = os.path.join(self.dir.name, "robot1.secret")
        with self.assertRaises(ValueError):
            self.api.install_robot(self.bundle, secret_out=secret_file)
        self.assertTrue(os.path.exists(self.bundle))
        self.assertFalse(os.path.exists(secret_file))  # refused before writing anything

    def test_cli(self):
        self._write_bundle()
        cli = cau.CredenzaAuthUtilCLI("test", "test")
        cli._api = self.api
        result = cli.install_robot(Namespace(host=HOST, bundle=self.bundle, secret_out=None))
        self.assertIn("Installed the robot's entry", result)
        self.assertIn(self.cc, result)
        self.assertIn(HOST, _read_json(self.cc)["hosts"])


if __name__ == "__main__":
    unittest.main()
