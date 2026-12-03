import os
import sys
import json
import time
import base64
import logging
import threading
import traceback
from argparse import SUPPRESS
from pprint import pprint
from requests.auth import AuthBase
from requests.exceptions import HTTPError, ConnectionError, RequestException
from bdbag.fetch.auth import keychain as bdbkc
from deriva.core import DEFAULT_CREDENTIAL_FILE, DEFAULT_CLIENT_CREDENTIALS_FILE, read_credential, \
    update_credential, read_client_credentials, update_client_credentials, replace_private_file, \
    format_exception, BaseCLI, \
    get_new_requests_session, urlparse, urljoin
from deriva.core.utils import eprint


logger = logging.getLogger(__name__)

CLIENT_ID = "deriva-py"

# Default resource hint for token introspection calls when the caller
# doesn't provide any explicit --resource values. This is an umbrella resource
# and will only succeed if the token was minted to include it.
DEFAULT_SERVICE_RESOURCE = "urn:deriva:rest:service:all"

# Possible grant_type values for use with Credenza auth requests
AUTHORIZATION_CODE_GRANT    = "authorization_code"
CLIENT_CREDENTIALS_GRANT    = "client_credentials"
TOKEN_EXCHANGE_GRANT        = "urn:ietf:params:oauth:grant-type:token-exchange"
DEVICE_CODE_GRANT           = "urn:ietf:params:oauth:grant-type:device_code"

# Where we request tokens when authenticating as confidential client
TOKEN_ENDPOINT_PATH = "/authn/token"


def host_to_url(host, path="/", protocol="https"):
    if not host:
        return None
    upr = urlparse(host)
    if upr.scheme and upr.netloc:
        url = urljoin(host, path)
    else:
        url = "%s://%s%s" % (protocol, host, path if not host.endswith("/") else "")
    return url.lower()


def _add_resources(url, resources):
    """
    Append one or more ?resource=... params to URL.
    Accepts str or list[str]; returns new URL string.
    """
    if not resources:
        return url
    if isinstance(resources, str):
        resources = [resources]
    from urllib.parse import urlparse as _urlparse, parse_qsl, urlencode, urlunparse
    p = _urlparse(url)
    q = parse_qsl(p.query, keep_blank_values=True)
    q.extend([("resource", r) for r in resources if r])
    return urlunparse(p._replace(query=urlencode(q, doseq=True)))


class UsageException(ValueError):
    """Usage exception."""

    def __init__(self, message):
        super(UsageException, self).__init__(message)


class ConfidentialClient:
    """Interface for Confidential Client auth methods."""

    def name(self):
        raise NotImplementedError

    def add_cli_args(self, parser):
        """Register method-specific CLI flags on the service-token parser."""
        pass

    def prepare(self, session, form, **kwargs):
        """
        Mutate 'form' and/or 'session' headers for /authn/service/token.

        kwargs carry method-specific parameters, e.g.:
          aws_region, aws_expires
          client_id, client_secret
        """
        raise NotImplementedError


_CONFIDENTIAL_CLIENTS = {}  # name -> instance


def register_confidential_client(adapter: ConfidentialClient):
    _CONFIDENTIAL_CLIENTS[adapter.name()] = adapter


def get_confidential_client(name):
    try:
        return _CONFIDENTIAL_CLIENTS[name]
    except KeyError:
        raise UsageException(f"Unknown auth method: {name}. Available: {', '.join(sorted(_CONFIDENTIAL_CLIENTS))}")

def add_argument_once(parser, *option_strings, **kwargs):
    """
    Add an argparse option only if none of its option strings are already registered.

    This avoids conflicts when multiple plugins attempt to add the same flags.
    """
    existing = getattr(parser, "_option_string_actions", {})
    if any(opt in existing for opt in option_strings):
        return
    parser.add_argument(*option_strings, **kwargs)


class AwsPresignedClient(ConfidentialClient):
    def name(self):
        return "aws_presigned"

    def add_cli_args(self, parser):
        parser.add_argument("--aws-region", default="us-west-2",
                       help="STS signing region (default: us-west-2).")
        parser.add_argument("--aws-expires", type=int, default=60,
                       help="Presigned URL validity seconds (default: 60).")
        parser.add_argument("--client-id", help="The client ID. Defaults to %s" % CLIENT_ID, default=CLIENT_ID)

    def prepare(self, session, form, **kwargs):
        aws_region = kwargs.get("aws_region", "us-west-2")
        aws_expires = int(kwargs.get("aws_expires", 60))
        client_id = kwargs.get("client_id")
        form.append(("client_id", client_id))
        try:
            from botocore.session import get_session
            from botocore.awsrequest import AWSRequest
            from botocore.auth import SigV4QueryAuth
        except Exception as e:
            raise UsageException("AWS presign requires botocore; please install it.") from e

        sess = get_session()
        client = sess.create_client("sts", region_name=aws_region)

        url = client.generate_presigned_url(
            "get_caller_identity",
            Params={},
            ExpiresIn=aws_expires,
            HttpMethod="GET",
        )
        form.append(("subject_token", url))
        logger.debug(
            "Successfully generated AWS presigned GetCallerIdentity for client_id %s. URL: %s" % (client_id, url))

class ClientSecretBasicClient(ConfidentialClient):
    def name(self):
        return "client_secret_basic"

    def add_cli_args(self, parser):
        add_argument_once(parser, "--client-id", help="Client ID for client_secret_* methods.")
        add_argument_once(parser, "--client-secret", help="Client secret for client_secret_* methods.")

    def prepare(self, session, form, **kwargs):
        client_id = kwargs.get("client_id")
        client_secret = kwargs.get("client_secret")
        if not client_id or client_secret is None:
            raise UsageException("client_secret_basic requires client_id and client_secret.")

        b64 = base64.b64encode(f"{client_id}:{client_secret}".encode("utf-8")).decode("ascii")
        session.headers.update({"Authorization": f"Basic {b64}"})
        # Optional hint; server detects Basic regardless:
        form.append(("auth_method", "client_secret_basic"))


class ClientSecretPostClient(ConfidentialClient):
    def name(self):
        return "client_secret_post"

    def add_cli_args(self, parser):
        add_argument_once(parser, "--client-id", help="Client ID for client_secret_* methods.")
        add_argument_once(parser, "--client-secret", help="Client secret for client_secret_* methods.")

    def prepare(self, session, form, **kwargs):
        client_id = kwargs.get("client_id")
        client_secret = kwargs.get("client_secret")
        if not client_id or client_secret is None:
            raise UsageException("client_secret_post requires client_id and client_secret.")
        form.extend([
            ("auth_method", "client_secret_post"),
            ("client_id", client_id),
            ("client_secret", client_secret),
        ])


# Register built-ins at import time so CLI choices are populated
register_confidential_client(AwsPresignedClient())
register_confidential_client(ClientSecretBasicClient())
register_confidential_client(ClientSecretPostClient())


def request_client_token(token_url, *, auth_method, resources=None, scope=None, requested_ttl_seconds=None,
                         **method_kwargs):
    """
    Run the client_credentials grant against a Credenza token endpoint and return the token
    response (access_token, token_type, expires_in) without storing it anywhere.

    The client authenticates through the named ConfidentialClient (client_secret_basic,
    client_secret_post, aws_presigned); method_kwargs carry its parameters (client_id,
    client_secret, aws_region, ...). Raises HTTPError on an error response.
    """
    session = get_new_requests_session(token_url)
    form = [("grant_type", CLIENT_CREDENTIALS_GRANT)]
    for r in (resources or [DEFAULT_SERVICE_RESOURCE]):
        form.append(("resource", r))
    if scope:
        form.append(("scope", scope))
    if requested_ttl_seconds is not None:
        form.append(("requested_ttl_seconds", str(int(requested_ttl_seconds))))
    get_confidential_client(auth_method).prepare(session, form, **method_kwargs)
    resp = session.post(token_url, data=form)
    resp.raise_for_status()
    return resp.json()


def revoke_client_token(revoke_url, token, *, auth_method, **method_kwargs):
    """
    POST /authn/revoke (RFC 7009) for a token issued to a confidential client, authenticating
    as that client, as Credenza requires of confidential clients. Raises HTTPError on an error
    response.
    """
    session = get_new_requests_session(revoke_url)
    form = [("token", token)]
    get_confidential_client(auth_method).prepare(session, form, **method_kwargs)
    resp = session.post(revoke_url, data=form)
    resp.raise_for_status()


# A robot's entry in the client-credentials file (DEFAULT_CLIENT_CREDENTIALS_FILE,
# {"version": 1, "hosts": {host: entry}}) selects CredenzaClientCredentialsAuth:
# {"client_id", "auth_method", "client_secret" | "client_secret_file", "resource": [...],
# optional "token_url"}. get_credential() returns it under this key, adding
# "client_credentials_file", the file it came from, so an inline secret can be re-read after a
# rotation. The same key names the entry in a robot setup bundle.
CLIENT_CREDENTIALS_KEY = "client-credentials"
# Keys of a host's credential file entry that hold a session token; writers of a token touch
# only these, leaving any other keys in place.
TOKEN_KEYS = ("bearer-token", "cookie", "auth_type")


class CredenzaClientCredentialsAuth(AuthBase):
    """
    A requests authentication that keeps a long-running client (a robot daemon) authenticated
    indefinitely, by minting its own short-lived tokens with the client_credentials grant.

    - A token is minted on first use, and a replacement once RENEW_FRACTION of the token's
      expires_in has passed, whether or not the token was used; the replaced token is then
      revoked, so the client leaves at most one live session behind.
    - The secret is re-read from the client-credentials file or the secret file, for every
      mint and never kept, so a rotated secret takes effect at the next renewal without a restart.
    - If a scheduled renewal fails (Credenza unreachable, or a just-rotated secret the server
      has not loaded), the current token stays in use, the failure is logged as an error, and
      the renewal is retried after RETRY_SECONDS (at most half the token's remaining life).
    - With no usable token (none yet, or expired), a failed attempt is retried no sooner than
      RETRY_SECONDS later; requests in between fail at once with the same error, without
      contacting Credenza, so a busy client whose access is gone (a disabled client) does not
      send one failing token request per request.
    - On a 401 response, a new token is minted and the request resent once, when its body can
      be replayed (not a streamed upload).
    - A lock serializes renewal; tokens are kept in memory only.

    A dead token is not always a 401: an ERMrest or Hatrac session proxy treats it as
    anonymous, so renewing on schedule, not on error, is what keeps the client authenticated.
    """

    RENEW_FRACTION = 0.8
    RETRY_SECONDS = 60.0

    def __init__(self, host, entry, *, scheme="https"):
        if not isinstance(entry, dict) or not entry.get("client_id"):
            raise UsageException(f"The {CLIENT_CREDENTIALS_KEY} entry for '{host}' has no client_id.")
        self.host = host
        self.client_id = entry["client_id"]
        self.auth_method = entry.get("auth_method", "client_secret_basic")
        get_confidential_client(self.auth_method)  # unknown methods fail here, not at the first request
        if self.auth_method.startswith("client_secret") \
                and ("client_secret" in entry) == ("client_secret_file" in entry):
            raise UsageException(f"The {CLIENT_CREDENTIALS_KEY} entry for '{host}' needs exactly one of "
                                 f"client_secret and client_secret_file.")
        self.client_secret = entry.get("client_secret")
        self.client_secret_file = entry.get("client_secret_file")
        self.client_credentials_file = entry.get("client_credentials_file")
        self.resources = entry.get("resource") or [DEFAULT_SERVICE_RESOURCE]
        self.method_kwargs = {k: entry[k] for k in ("aws_region", "aws_expires") if k in entry}
        token_url = entry.get("token_url") or host_to_url(host, TOKEN_ENDPOINT_PATH, protocol=scheme)
        if not token_url:
            raise UsageException(f"No token endpoint for host '{host}'.")
        self.token_url = token_url
        base = token_url.rstrip("/")
        base = base[:-len("/token")] if base.endswith("/token") else base
        self.revoke_url = base + "/revoke"
        self._lock = threading.Lock()
        self._token = None
        self._renew_at = 0.0
        self._expires_at = 0.0
        self._retry_at = 0.0
        self._last_error = None

    def _read_secret(self):
        """The current secret: from the secret file, else re-read from the client-credentials
        file (so a rotation is picked up), else the inline value given at construction."""
        if self.client_secret_file:
            with open(self.client_secret_file, "r", encoding="utf-8") as fh:
                secret = fh.read().strip()
            if not secret:
                raise UsageException(f"The secret file {self.client_secret_file} is empty.")
            return secret
        if self.client_credentials_file:
            try:
                hosts = read_client_credentials(self.client_credentials_file)
                entry = hosts.get(self.host, hosts.get(self.host.lower()))
                if isinstance(entry, dict) and entry.get("client_id") == self.client_id \
                        and entry.get("client_secret"):
                    return entry["client_secret"]
            except Exception as e:
                logger.warning(f"Could not re-read {self.client_credentials_file}; using the secret read at "
                               f"start: {format_exception(e)}")
        return self.client_secret

    def _auth_kwargs(self):
        kwargs = dict(self.method_kwargs, client_id=self.client_id)
        if self.auth_method.startswith("client_secret"):
            kwargs["client_secret"] = self._read_secret()
        return kwargs

    def _mint(self):
        body = request_client_token(self.token_url, auth_method=self.auth_method, resources=self.resources,
                                    **self._auth_kwargs())
        token = body.get("access_token")
        if not token:
            raise UsageException(f"The token response from {self.token_url} has no access_token.")
        expires_in = float(body.get("expires_in") or 0)
        now = time.monotonic()
        replaced, self._token = self._token, token
        self._expires_at = now + expires_in
        self._renew_at = now + self.RENEW_FRACTION * expires_in
        self._retry_at = 0.0
        self._last_error = None
        logger.debug(f"Minted a token for client '{self.client_id}' at {self.token_url}; renewing in "
                     f"{self.RENEW_FRACTION * expires_in:.0f} s")
        if replaced and replaced != token:
            try:
                revoke_client_token(self.revoke_url, replaced, auth_method=self.auth_method, **self._auth_kwargs())
            except Exception as e:
                logger.warning(f"Could not revoke the replaced token of client '{self.client_id}': "
                               f"{format_exception(e)}")
        return token

    def token(self, *, force=False, stale=None):
        """
        The token to send, minting or renewing as due. force mints a new one now (a 401 for the
        token given as stale, unless another thread has already replaced it).
        """
        with self._lock:
            now = time.monotonic()
            if force and stale is not None and self._token != stale:
                return self._token  # already replaced
            usable = self._token is not None and now < self._expires_at
            if not usable and self._last_error is not None and now < self._retry_at:
                # the last attempt failed and its retry is not due: fail without contacting Credenza
                raise self._last_error.with_traceback(None)
            # due at the renewal point unless a failed renewal is waiting to retry; always due
            # without a usable token
            due = not usable or force or (now >= self._renew_at and now >= self._retry_at)
            if not due:
                return self._token
            try:
                return self._mint()
            except Exception as e:
                if not usable:
                    self._last_error = e
                    self._retry_at = now + self.RETRY_SECONDS
                    logger.error(f"Getting a token for client '{self.client_id}' failed; requests fail until "
                                 f"the next attempt in {self.RETRY_SECONDS:.0f} s: {format_exception(e)}")
                    raise
                remaining = self._expires_at - now
                self._retry_at = now + min(self.RETRY_SECONDS, remaining / 2)
                logger.error(f"Renewing the token of client '{self.client_id}' failed; keeping the current one "
                             f"({remaining:.0f} s left) and retrying in {self._retry_at - now:.0f} s: "
                             f"{format_exception(e)}")
                return self._token

    def revoke(self):
        """
        Revoke the current token, if any, and forget it, so the client leaves no live session
        behind (a clean shutdown, or the end of a short script). A later request mints a new
        token. A failure is logged, not raised: the token expires on its own, and this usually
        runs while shutting down. Returns True if a token was revoked.
        """
        with self._lock:
            token, self._token = self._token, None
            self._expires_at = self._renew_at = 0.0
            if token is None:
                return False
            try:
                revoke_client_token(self.revoke_url, token, auth_method=self.auth_method, **self._auth_kwargs())
            except Exception as e:
                logger.warning(f"Could not revoke the token of client '{self.client_id}': {format_exception(e)}")
                return False
            logger.debug(f"Revoked the token of client '{self.client_id}' at {self.revoke_url}")
            return True

    def __call__(self, request):
        token = self.token()
        request.headers["Authorization"] = f"Bearer {token}"
        request.register_hook("response", self._retry_on_401)
        return request

    def _retry_on_401(self, response, **kwargs):
        request = response.request
        if response.status_code != 401 or getattr(request, "_credenza_retried", False):
            return response
        sent = request.headers.get("Authorization", "")
        stale = sent[len("Bearer "):] if sent.startswith("Bearer ") else None
        token = self.token(force=True, stale=stale)
        if request.body is not None and not isinstance(request.body, (bytes, str)):
            # a streamed body cannot be sent again; the next request gets the new token
            return response
        retry = request.copy()
        retry.headers["Authorization"] = f"Bearer {token}"
        retry._credenza_retried = True
        response.content  # read and release the connection
        response.close()
        new_response = response.connection.send(retry, **kwargs)
        new_response.history.append(response)
        new_response.request = retry
        return new_response


def write_private_file(path, text):
    """Atomically write a file holding a secret, with mode 0600 from the start."""
    path = os.path.realpath(path)
    os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
    replace_private_file(path, text)


ROBOT_BUNDLE_VERSION = 1


def read_robot_bundle(path):
    """Read and validate a setup bundle written by credenza-manage robot add --export (or
    client rotate-secret --export): {"version": 1, "hostname", "token_url", "client-credentials"}."""
    try:
        with open(path, "r", encoding="utf-8") as fh:
            bundle = json.load(fh)
    except (OSError, ValueError) as e:
        raise UsageException(f"Cannot read the robot bundle {path}: {format_exception(e)}")
    if not isinstance(bundle, dict) or bundle.get("version") != ROBOT_BUNDLE_VERSION:
        raise UsageException(f"{path} is not a version {ROBOT_BUNDLE_VERSION} robot bundle.")
    entry = bundle.get(CLIENT_CREDENTIALS_KEY)
    if not bundle.get("hostname") or not isinstance(entry, dict) or not entry.get("client_id") \
            or not entry.get("client_secret"):
        raise UsageException(f"The robot bundle {path} lacks a hostname or a {CLIENT_CREDENTIALS_KEY} entry "
                             f"with client_id and client_secret.")
    return bundle


class CredenzaAuthUtil:
    """
    Reusable programmatic API for Credenza auth utilities (no argparse coupling).
    """

    def __init__(self, credential_file = None, client_credentials_file = None):
        self.credential_file = credential_file or DEFAULT_CREDENTIAL_FILE
        self.client_credentials_file = client_credentials_file or DEFAULT_CLIENT_CREDENTIALS_FILE
        self.credentials = None  # loaded lazily


    @staticmethod
    def update_bdbag_keychain(token=None, host=None, keychain_file=None, allow_redirects=False, delete=False):
        if (token is None) or (host is None):
            return
        keychain_file = keychain_file or bdbkc.DEFAULT_KEYCHAIN_FILE
        entry = {
            "uri": host_to_url(host),
            "auth_type": "bearer-token",
            "auth_params": {
                "token": token,
                "allow_redirects_with_token": True if allow_redirects else False
            }
        }
        bdbkc.update_keychain(entry, keychain_file=keychain_file, delete=delete)


    def ensure_credentials(self):
        if self.credentials is None:
            self.credentials = read_credential(self.credential_file, create_default=True)


    def load_credential(self, host):
        self.ensure_credentials()
        credential = self.credentials.get(host, self.credentials.get(host.lower()))
        if not credential:
            return None
        return credential


    def save_credential(self, host, credential=None, auth_type="user"):
        """
        Store a session token for host, or with credential None remove it. The credential file is
        re-read and rewritten under one lock (update_credential), so a concurrent writer's change
        to another host is not lost. Only the token keys (TOKEN_KEYS) of the host's entry change;
        the host's entry is removed only when nothing else is left in it.
        """
        def update(credentials):
            entry = credentials.get(host)
            entry = dict(entry) if isinstance(entry, dict) else {}
            for key in TOKEN_KEYS:
                entry.pop(key, None)
            if credential is not None:
                entry["bearer-token"] = credential
                entry["auth_type"] = auth_type
            if entry:
                credentials[host] = entry
            else:
                credentials.pop(host, None)
        self.credentials = update_credential(update, self.credential_file)


    def install_robot(self, bundle_path, *, host=None, secret_out=None):
        """
        Install a robot setup bundle (credenza-manage robot add --export): put its entry in the
        client-credentials file under the bundle's host, with the secret inline or, with
        secret_out, in that file (mode 0600) named by the entry; then delete the bundle. Other
        hosts are kept, and the credential file of tokens and the bdbag keychain are not
        touched. Returns the host.
        """
        bundle = read_robot_bundle(bundle_path)
        bundle_host = bundle["hostname"]
        if host and host.lower() != bundle_host.lower():
            raise UsageException(f"The bundle is for host '{bundle_host}', not '{host}'.")
        read_client_credentials(self.client_credentials_file)  # refuse a file of another version first
        entry = dict(bundle[CLIENT_CREDENTIALS_KEY])
        if secret_out:
            write_private_file(secret_out, entry.pop("client_secret") + "\n")
            entry["client_secret_file"] = os.path.realpath(secret_out)

        def update(hosts):
            hosts[bundle_host] = entry
        update_client_credentials(update, self.client_credentials_file)
        os.unlink(bundle_path)
        return bundle_host


    def show_token(self, host: str):
        credential = self.load_credential(host) or {}
        return credential.get("bearer-token")


    def revoke_token(self, host: str, token: str):
        """
        POST /authn/revoke (RFC 7009) to end the session the token belongs to.
        The token and client_id go in the form body, with no Authorization header; a public
        client like deriva-py only supplies client_id. Raises HTTPError on a failed request.
        """
        url = host_to_url(host, "/authn/revoke")
        session = get_new_requests_session(url)
        response = session.post(url, data=[("token", token), ("client_id", CLIENT_ID)])
        response.raise_for_status()


    def get_session(self, host: str, *, resources=None):
        """
        GET /authn/session with Authorization: Bearer <token>.
        Applies default resource (service umbrella) if resources is falsy.
        """
        credential = self.load_credential(host)
        if not credential:
            return None
        token = credential.get("bearer-token")

        url = host_to_url(host, "/authn/session")
        resources = resources or [DEFAULT_SERVICE_RESOURCE]
        url = _add_resources(url, resources)

        session = get_new_requests_session(url)
        session.headers.update({"Authorization": f"Bearer {token}"})
        resp = session.get(url)
        if resp.status_code == 200:
            return resp.json()
        elif resp.status_code == 404:
            return None
        else:
            resp.raise_for_status()
            return None


    def put_session(self, host: str, *, refresh_upstream: bool = False, resources=None):
        """
        PUT /authn/session to extend the session (or refresh upstream if user session & enabled).
        Applies default resource (service umbrella) if resources is falsy.
        """
        credential = self.load_credential(host)
        if not credential:
            raise UsageException("Credential not found. Login required.")
        token = credential.get("bearer-token")

        path = "/authn/session"
        qs = "refresh_upstream=true" if refresh_upstream else ""
        url = host_to_url(host, path + (("?" + qs) if qs else ""))
        resources = resources or [DEFAULT_SERVICE_RESOURCE]
        url = _add_resources(url, resources)

        session = get_new_requests_session(url)
        session.headers.update({"Authorization": f"Bearer {token}"})
        resp = session.put(url)
        if resp.status_code == 200:
            return resp.json()
        elif resp.status_code == 404:
            return None
        else:
            resp.raise_for_status()
            return None


    def service_login(self,
                     host: str,
                     *,
                     auth_method,
                     resources=None,
                     scope = None,
                     requested_ttl_seconds = None,
                     no_bdbag_keychain= False,
                     bdbag_keychain_file = None,
                     **method_kwargs):
        """
        Issue a service/M2M token via /authn/token, and store it for host (and, unless told
        not to, in the bdbag keychain).
        """
        body = request_client_token(host_to_url(host, TOKEN_ENDPOINT_PATH),
                                    auth_method=auth_method,
                                    resources=resources,
                                    scope=scope,
                                    requested_ttl_seconds=requested_ttl_seconds,
                                    **method_kwargs)

        token = body.get("access_token")
        if token:
            self.save_credential(host, token, auth_type="service")
            if not no_bdbag_keychain:
                self.update_bdbag_keychain(host=host,
                                           token=token,
                                           keychain_file=bdbag_keychain_file or bdbkc.DEFAULT_KEYCHAIN_FILE)
        return body


class CredenzaAuthUtilCLI(BaseCLI):
    """Command-line Interface that wraps CredenzaAuthUtil (API)."""

    def __init__(self, *args, **kwargs):
        super(CredenzaAuthUtilCLI, self).__init__(*args, **kwargs)
        self.remove_options(['--host', '--token', '--oauth2-token'])
        self.parser.add_argument('--host', required=True, metavar='<host>', help="Fully qualified host name.")
        self.parser.add_argument("--pretty", "-p", action="store_true", help="Pretty-print all result output.")
        self.args = None
        self._api = None

        # init subparsers and corresponding functions
        self.subparsers = self.parser.add_subparsers(title='sub-commands', dest='subcmd')
        self.login_init()
        self.logout_init()
        self.get_session_init()
        self.put_session_init()
        self.show_token_init()
        self.service_login_init()
        self.install_robot_init()


    def login_init(self):
        parser = self.subparsers.add_parser('login',
                                            help="Login with device flow and get tokens for resource access.")
        parser.add_argument("--no-bdbag-keychain", action="store_true",
                            help="Do not update the bdbag keychain file with result access tokens. Default false.")
        parser.add_argument('--bdbag-keychain-file', metavar='<file>',
                            help="Non-default path to a bdbag keychain file.")
        parser.add_argument("--refresh", action="store_true",
                            help="Allow the session manager to automatically refresh access tokens on the user's behalf "
                                 "until either the refresh token expires or the user logs out. Always starts a new "
                                 "login flow, since an existing session may not refresh automatically.")
        parser.add_argument("--force", action="store_true",
                            help="Force a login flow even if the current access token is valid.")
        parser.add_argument("--show-token", action="store_true",
                            help="Display the token from the authorization response.")
        parser.add_argument("--scope", metavar='<scope>',
                            help="Space-delimited scope string to request at device authorization time.")
        parser.add_argument("--resource", dest="resource", action="append", default=SUPPRESS,
                            metavar='<resource>',
                            help="Resource URI to request (repeatable). Server policy applies if omitted.")
        parser.set_defaults(func=self.login)


    def logout_init(self):
        parser = self.subparsers.add_parser("logout", help="Logout and revoke all access and refresh tokens.")
        parser.add_argument("--no-bdbag-keychain", action="store_true",
                            help="Do not update the bdbag keychain file by removing access tokens on logout. Default false.")
        parser.add_argument('--bdbag-keychain-file', metavar='<file>',
                            help="Non-default path to a bdbag keychain file.")
        parser.set_defaults(func=self.logout)


    def get_session_init(self):
        parser = self.subparsers.add_parser("get-session",
                                            help="Retrieve information about the current session (user or service).")
        parser.add_argument(
            "--resource",
            action="append",
            default=SUPPRESS,  # avoid auto-mixing a default with user-specified values
            help=f"Resource hint (repeatable). Defaults to {DEFAULT_SERVICE_RESOURCE} when omitted."
        )
        parser.set_defaults(func=self.get_session)


    def put_session_init(self):
        parser = self.subparsers.add_parser("put-session",
                                            help="Extend the current session (user or service).")
        parser.add_argument(
            "--resource",
            action="append",
            default=SUPPRESS,
            help=f"Resource hint (repeatable). Defaults to {DEFAULT_SERVICE_RESOURCE} when omitted."
        )
        parser.add_argument("--refresh-upstream", action="store_true",
                            help="Attempt to refresh access tokens, other dependent tokens, and claims from the "
                                 "upstream identity provider (user sessions only).")
        parser.set_defaults(func=self.put_session)


    def show_token_init(self):
        parser = self.subparsers.add_parser("show-token",
                                            help="Print access token for a given host. Use with caution.")
        parser.set_defaults(func=self.show_token)


    def service_login_init(self):
        parser = self.subparsers.add_parser(
            "service-login",
            help=f"Authenticate as a service/M2M client via {TOKEN_ENDPOINT_PATH} and store the resulting token."
        )
        parser.add_argument(
            "--resource", dest="resource", action="append", default=SUPPRESS,
            help=f"Resource hint (repeatable). Defaults to {DEFAULT_SERVICE_RESOURCE} when omitted."
        )
        parser.add_argument("--scope", help="Optional scope string (space-delimited).")
        parser.add_argument("--requested-ttl-seconds", type=int, help="Requested TTL; server may cap/deny.")
        parser.add_argument("--no-bdbag-keychain", action="store_true", help="Do not update bdbag keychain.")
        parser.add_argument("--show-token", action="store_true",
                            help="Display the token from the authorization response.")
        # Method selection
        parser.add_argument("--auth-method",
                            choices=sorted(_CONFIDENTIAL_CLIENTS),
                            required=True,
                            help="Service auth method to use.")

        # Each adapter contributes its own flags
        for adapter in _CONFIDENTIAL_CLIENTS.values():
            adapter.add_cli_args(parser)

        parser.set_defaults(func=self.service_login)


    def install_robot_init(self):
        parser = self.subparsers.add_parser(
            "install-robot",
            help="Install a robot setup bundle (from credenza-manage robot add --export) into the "
                 "client-credentials file, then delete the bundle. --host must match the bundle's host.")
        parser.add_argument("bundle", metavar="<bundle>", help="Path to the bundle file.")
        parser.add_argument("--secret-out", metavar="<file>",
                            help="Keep the robot's secret in this file (mode 0600), named by the robot's "
                                 "entry, instead of inline.")
        parser.add_argument("--client-credentials-file", metavar="<file>",
                            help=f"Non-default path to the client-credentials file "
                                 f"(default: {DEFAULT_CLIENT_CREDENTIALS_FILE}).")
        parser.set_defaults(func=self.install_robot)


    def install_robot(self, args):
        host = self.api.install_robot(args.bundle, host=args.host, secret_out=args.secret_out)
        where = f"the secret in {args.secret_out}" if args.secret_out else "the secret inline"
        return (f"Installed the robot's entry for host '{host}' in "
                f"{self.api.client_credentials_file}, with {where}; deleted {args.bundle}.")


    @property
    def api(self):
        if self._api is None:
            credential_file = (
                self.args.credential_file) if hasattr(self.args, "credential_file") else DEFAULT_CREDENTIAL_FILE
            self._api = CredenzaAuthUtil(credential_file=credential_file,
                                         client_credentials_file=getattr(self.args, "client_credentials_file", None))
        return self._api


    def show_token(self, args):
        return self.api.show_token(args.host)


    def get_session(self, args, check_only=False):
        # Default resource if omitted
        resources = args.resource if hasattr(args, "resource") else [DEFAULT_SERVICE_RESOURCE]
        result = self.api.get_session(args.host, resources=resources)
        if not result and check_only:
            return None
        if result is None and not check_only:
            return f"No valid session found for host '{args.host}'."
        return result


    def put_session(self, args):
        resources = args.resource if hasattr(args, "resource") else [DEFAULT_SERVICE_RESOURCE]
        result = self.api.put_session(args.host, refresh_upstream=args.refresh_upstream, resources=resources)
        if result is None:
            return f"No valid session found for host '{args.host}'."
        return result


    # Device login/logout are interactive; kept in CLI wrapper for now
    def login(self, args):
        if not sys.stdin.isatty():
            raise RuntimeError("Interactive TTY required for device login.")

        # An existing valid session is reused unless a new one is asked for. --refresh always asks
        # for one: the existing session may not refresh automatically, and reusing it would
        # silently ignore the request.
        if not args.force and not args.refresh:
            resp = self.get_session(args, check_only=True)
            if resp:
                token = self.show_token(args)
                token_display = f"Bearer token: {token}" if args.show_token else ""
                return f"You are already logged in to host '{args.host}'. {token_display}"

        # The token this login replaces. Its session is revoked once the new login succeeds, so it is
        # not left running (and, with automatic refresh, refreshing) after its credential is gone.
        # A service token (service-login) was issued to another client, which alone may revoke it
        # (RFC 7009); revoking it as deriva-py would be refused, so it is left to expire instead.
        previous_token = self.show_token(args)
        previous_entry = self.api.load_credential(args.host)
        if isinstance(previous_entry, dict) and previous_entry.get("auth_type") == "service":
            previous_token = None

        url = host_to_url(args.host, "/authn/device_authorization")
        session = get_new_requests_session(url)
        form = [("client_id", CLIENT_ID)]
        if args.refresh:
            form.append(("refresh", "true"))
        if getattr(args, "scope", None):
            form.append(("scope", args.scope))
        for r in getattr(args, "resource", []):
            form.append(("resource", r))
        response = session.post(url, data=form)
        response.raise_for_status()
        body = response.json()
        verification_url = body["verification_uri"]

        login_prompt = f"""

    Device login initiated to {args.host}.

    1. Please visit {verification_url} in a browser to complete authentication.
    2. After that, return here and enter "y" or "yes" at the prompt below to proceed.

        """
        sys.stdout.write(login_prompt)
        sys.stdout.flush()
        try:
            while True:
                sys.stdout.write("\nProceed? (y/N): ")
                sys.stdout.flush()
                response = sys.stdin.readline()

                ans = response.strip().lower()
                if ans in {"y", "yes"}:
                    break
                elif ans in {"n", "no", ""}:  # default is No on empty/enter
                    return f"Login cancelled for '{args.host}'."
        except KeyboardInterrupt:
            sys.stdout.write("\nCancelled by user (Ctrl-C).\n")
            return f"Login cancelled for '{args.host}'."

        token_response = session.post(
            host_to_url(args.host, TOKEN_ENDPOINT_PATH),
            data=[
                ("grant_type",  DEVICE_CODE_GRANT),
                ("client_id",   CLIENT_ID),
                ("device_code", body["device_code"]),
            ]
        )
        token_response.raise_for_status()
        body = token_response.json()
        token = body["access_token"]

        self.api.save_credential(args.host, token)
        if not args.no_bdbag_keychain:
            self.api.update_bdbag_keychain(host=args.host,
                                              token=token,
                                              keychain_file=args.bdbag_keychain_file or bdbkc.DEFAULT_KEYCHAIN_FILE)

        # Revoking an unknown or expired token is harmless (RFC 7009 answers 200), so this runs
        # whenever a different token was stored. A failure does not undo the new login.
        if previous_token and previous_token != token:
            try:
                self.api.revoke_token(args.host, previous_token)
            except (HTTPError, ConnectionError) as e:
                logger.warning(f"Could not revoke the previous session for host '{args.host}': {e}")

        token_display = f"Bearer token: {token}" if args.show_token else ""
        return f"You have been successfully logged in to host '{args.host}'. {token_display}"


    def logout(self, args):
        credential = self.api.load_credential(args.host)
        token = credential.get("bearer-token") if credential else None
        if not token:
            return "Credential not found. Not logged in."
        self.api.revoke_token(args.host, token)

        self.api.save_credential(args.host, None)
        if not args.no_bdbag_keychain:
            self.api.update_bdbag_keychain(host=args.host,
                                              token=token,
                                              delete=True,
                                              keychain_file=args.bdbag_keychain_file or bdbkc.DEFAULT_KEYCHAIN_FILE)

        return f"Successfully logged out of host '{args.host}'."


    def service_login(self, args):
        kw = vars(args).copy()
        host = kw.pop("host")
        resources = None
        if "resource" in kw:
            resources = kw.pop("resource")
        scope = kw.pop("scope", None)
        requested_ttl_seconds = kw.pop("requested_ttl_seconds", None)
        auth_method = kw.pop("auth_method")
        no_bdbag_keychain = kw.pop("no_bdbag_keychain", False)
        credential_file = kw.pop("credential_file", None)  # honored by API init, not per-call
        bdbag_keychain_file = kw.pop("bdbag_keychain_file", None)


        if credential_file and (self._api is None or self._api.credential_file != credential_file):
            self._api = CredenzaAuthUtil(credential_file)

        response = self.api.service_login(
            host,
            auth_method=auth_method,
            scope=scope,
            resources=resources,
            requested_ttl_seconds=requested_ttl_seconds,
            no_bdbag_keychain=no_bdbag_keychain,
            bdbag_keychain_file=bdbag_keychain_file,
            **kw  # remaining CLI params become method_kwargs for adapters
        )
        token = response["access_token"]
        token_type = response["token_type"]
        token_display = f"Token: {token}" if args.show_token else ""

        return f"Access token ({token_type}) granted by host '{args.host}'. {token_display}"


    def main(self):
        args = self.args = self.parse_cli()

        def _cmd_error_message(emsg):
            return "{prog} {subcmd}: {msg}".format(
                prog=self.parser.prog, subcmd=args.subcmd, msg=emsg)

        try:
            if not hasattr(args, 'func'):
                self.parser.print_usage()
                return 2

            response = args.func(args)
            if isinstance(response, dict) or isinstance(response, list):
                print(json.dumps(response, indent=2 if args.pretty else None))
            elif not isinstance(response, str):
                pprint(response)
            else:
                print(response)
            return 0

        except UsageException as e:
            eprint("{prog} {subcmd}: {msg}".format(prog=self.parser.prog, subcmd=args.subcmd, msg=e))
        except ConnectionError as e:
            eprint("{prog}: Connection error occurred: {err}".format(prog=self.parser.prog, err=format_exception(e)))
        except HTTPError as e:
            if 401 == e.response.status_code:
                msg = 'Authentication required: %s' % format_exception(e)
            elif 403 == e.response.status_code:
                msg = 'Permission denied: %s' % format_exception(e)
            else:
                msg = format_exception(e)
            eprint(_cmd_error_message(msg))
        except RuntimeError as e:
            logging.debug(format_exception(e))
            eprint('An unexpected runtime error occurred')
        except:
            eprint('An unexpected error occurred')
            traceback.print_exc()
        return 1


def main():
    desc = "Credenza Auth Utilities"
    info = "For more information see: https://github.com/informatics-isi-edu/deriva-py"
    return CredenzaAuthUtilCLI(desc, info).main()


if __name__ == '__main__':
    sys.exit(main())
