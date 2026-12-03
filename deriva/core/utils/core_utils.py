import io
import os
import sys
import shutil
import errno
import json
import math
import time
import tempfile
import datetime
import platform
import logging
import requests
import urllib3
import portalocker
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from collections import OrderedDict
from urllib.parse import quote as _urlquote, unquote as urlunquote
from urllib.parse import urlparse, urlsplit, urlunsplit, urljoin
from http.cookiejar import MozillaCookieJar
from typing import Any, Union
from collections.abc import Iterable

Kilobyte = 1024
Megabyte = Kilobyte ** 2

# Set the default chunk size above the minimum 5MB chunk size for AWS S3 multipart uploads, but also try to find a sweet
# spot between a minimal number of chunks and payloads big enough to be efficient but not incur retries for slow clients
# or situations where network connectivity is unreliable for whatever reason.
DEFAULT_CHUNK_SIZE = Megabyte * 25
# 5GB is the max chunk limit imposed by AWS S3, also a (generous) hard limit.
HARD_MAX_CHUNK_SIZE = Megabyte * 1000 * 5

# Block size used when sending file-like request bodies (e.g. upload chunks). urllib3 applies the connect timeout to the
# sending of the request body, so with a file-like body each block must be sent within the connect timeout, rather than
# the entire body. Large blocks avoid the throughput cost of many small socket writes, while small enough blocks keep the
# minimum sustained upload rate (blocksize / connect timeout) low: 256KB with a 6 second timeout is ~350 Kbit/s.
DEFAULT_SEND_BLOCKSIZE = Kilobyte * 256
# The send block size can only be configured with urllib3 2.x. With urllib3 1.26, the body is sent by http.client in its
# default (8KB) blocks.
URLLIB3_SUPPORTS_BLOCKSIZE = int(urllib3.__version__.split(".")[0]) >= 2
# Max number of "parts" for AWS S3.
DEFAULT_MAX_CHUNK_LIMIT = 10000
# A practical default limit for single request body payload size, similar to AWS S3 recommendation for payload sizes.
DEFAULT_MAX_REQUEST_SIZE = Megabyte * 100

DEFAULT_HEADERS = {}
DEFAULT_CONFIG_PATH = os.path.join(os.path.expanduser('~'), '.deriva')
DEFAULT_CREDENTIAL_FILE = os.path.join(DEFAULT_CONFIG_PATH, 'credential.json')
DEFAULT_CLIENT_CREDENTIALS_FILE = os.path.join(DEFAULT_CONFIG_PATH, 'client-credentials.json')
CLIENT_CREDENTIALS_FILE_VERSION = 1
DEFAULT_GLOBUS_CREDENTIAL_FILE = os.path.join(DEFAULT_CONFIG_PATH, 'globus-credential.json')
DEFAULT_CONFIG_FILE = os.path.join(DEFAULT_CONFIG_PATH, 'config.json')
DEFAULT_COOKIE_JAR_FILE = os.path.join(DEFAULT_CONFIG_PATH, 'cookies.txt')
DEFAULT_REQUESTS_TIMEOUT = (20, 63)  # (connect, read), integer in seconds
DEFAULT_SESSION_CONFIG = {
    "timeout": DEFAULT_REQUESTS_TIMEOUT,
    "retry_connect": 2,
    "retry_read": 4,
    "retry_backoff_factor": 1.0,
    "retry_status_forcelist": [500, 502, 503, 504],
    "allow_retry_on_all_methods": False,
    "cookie_jar": DEFAULT_COOKIE_JAR_FILE,
    "max_request_size": DEFAULT_MAX_REQUEST_SIZE,
    "max_chunk_limit": DEFAULT_MAX_CHUNK_LIMIT,
    # Send chunked upload bodies as streams, so the connect timeout bounds each block sent rather than the whole chunk.
    # Set to False to send each chunk as a single bytes object (the previous behavior), e.g. for maximum throughput
    # on fast, reliable links with urllib3 1.26, where streamed bodies are sent in small (8KB) blocks.
    "stream_chunked_uploads": True,
    "bypass_cert_verify_host_list": ["localhost"]
}
OAUTH2_SCOPES_KEY = "oauth2_scopes"
DEFAULT_CONFIG = {
    "server":
    {
        "protocol": "https",
        "host": 'localhost',
        "catalog_id": 1
    },
    "session": DEFAULT_SESSION_CONFIG,
    "download_processor_whitelist": [],
    OAUTH2_SCOPES_KEY: {}
}
DEFAULT_CREDENTIAL = {}
DEFAULT_LOGGER_OVERRIDES = {
    "globus_sdk": logging.WARNING,
    # "boto3": logging.WARNING,
    # "botocore": logging.WARNING,
}


class NotModified (ValueError):
    pass


class ConcurrentUpdate (ValueError):
    pass


def urlquote(s, safe=''):
    """Quote all reserved characters according to RFC3986 unless told otherwise.

       The urllib.urlquote has a weird default which excludes '/' from
       quoting even though it is a reserved character.  We would never
       want this when encoding elements in Deriva REST API URLs, so
       this wrapper changes the default to have no declared safe
       characters.

    """
    return _urlquote(s.encode('utf-8'), safe=safe)


def urlquote_dcctx(s, safe='~{}",:'):
    """Quote for use with Deriva-Client-Context or other HTTP headers.

       Defaults to allow additional safe characters for less
       aggressive encoding of JSON content for use in an HTTP header
       value.

    """
    return urlquote(s, safe=safe)


def stob(val):
    """Convert a string representation of truth to True or False. Lifted and slightly modified from distutils.

    True values are 'y', 'yes', 't', 'true', 'on', and '1'; false values
    are 'n', 'no', 'f', 'false', 'off', and '0'.  Raises ValueError if
    'val' is anything else.
    """
    val = str(val).lower()
    if val in ('y', 'yes', 't', 'true', 'on', '1'):
        return True
    elif val in ('n', 'no', 'f', 'false', 'off', '0'):
        return False
    else:
        raise ValueError("invalid truth value %r" % (val,))

def format_exception(e):
    if not isinstance(e, Exception):
        return str(e)
    exc = "".join(("[", type(e).__name__, "] "))
    if isinstance(e, requests.HTTPError):
        # an HTTPError need not carry a response (e.g. one raised without it)
        text = e.response.text if e.response is not None else ""
        resp = " - Server responded: %s" % text.strip().replace('\n', ': ') if text else ""
        return "".join((exc, str(e), resp))
    return "".join((exc, str(e)))


def add_logging_level(level_name, level_num, method_name=None):
    if not method_name:
        method_name = level_name.lower()

    if hasattr(logging, level_name):
        logging.warning('{} already defined in logging module'.format(level_name))
        return
    if hasattr(logging, method_name):
        logging.warning('{} already defined in logging module'.format(method_name))
        return
    if hasattr(logging.getLoggerClass(), method_name):
        logging.warning('{} already defined in logger class'.format(method_name))
        return

    def log_for_level(self, message, *args, **kwargs):
        if self.isEnabledFor(level_num):
            self._log(level_num, message, args, **kwargs)

    def log_to_root(message, *args, **kwargs):
        logging.log(level_num, message, *args, **kwargs)

    logging.addLevelName(level_num, level_name)
    setattr(logging, level_name, level_num)
    setattr(logging.getLoggerClass(), method_name, log_for_level)
    setattr(logging, method_name, log_to_root)


def init_logging(level=logging.INFO,
                 log_format=None,
                 file_path=None,
                 file_mode='w',
                 capture_warnings=True,
                 logger_config=DEFAULT_LOGGER_OVERRIDES):
    add_logging_level("TRACE", logging.DEBUG-5)
    logging.captureWarnings(capture_warnings)
    if log_format is None:
        log_format = "[%(asctime)s - %(levelname)s - %(name)s:%(filename)s:%(lineno)s:%(funcName)s()] %(message)s" \
            if level <= logging.DEBUG else "%(asctime)s - %(levelname)s - %(message)s"
    # allow for reconfiguration of module-specific logging levels
    [logging.getLogger(name).setLevel(level) for name, level in logger_config.items()]
    if file_path:
        logging.basicConfig(filename=file_path, filemode=file_mode, level=level, format=log_format)
    else:
        logging.basicConfig(level=level, format=log_format)


class TimeoutHTTPAdapter(HTTPAdapter):
    def __init__(self, *args, **kwargs):
        self.timeout = DEFAULT_REQUESTS_TIMEOUT
        if "timeout" in kwargs:
            timeout = kwargs["timeout"]
            self.timeout = tuple(timeout) if isinstance(timeout, list) else timeout
            del kwargs["timeout"]
        # must be set before HTTPAdapter.__init__, which calls init_poolmanager
        self.blocksize = kwargs.pop("blocksize", DEFAULT_SEND_BLOCKSIZE)
        super().__init__(*args, **kwargs)

    def _add_blocksize(self, pool_kwargs):
        blocksize = getattr(self, "blocksize", DEFAULT_SEND_BLOCKSIZE)
        if blocksize and URLLIB3_SUPPORTS_BLOCKSIZE:
            pool_kwargs.setdefault("blocksize", blocksize)
        return pool_kwargs

    def init_poolmanager(self, *args, **pool_kwargs):
        super().init_poolmanager(*args, **self._add_blocksize(pool_kwargs))

    def proxy_manager_for(self, proxy, **proxy_kwargs):
        return super().proxy_manager_for(proxy, **self._add_blocksize(proxy_kwargs))

    def send(self, request, **kwargs):
        timeout = kwargs.get("timeout")
        if timeout is None:
            kwargs["timeout"] = self.timeout
        return super().send(request, **kwargs)


def get_new_requests_session(url=None, session_config=DEFAULT_SESSION_CONFIG):
    session = requests.session()
    retries = Retry(connect=session_config['retry_connect'],
                    read=session_config['retry_read'],
                    backoff_factor=session_config['retry_backoff_factor'],
                    status_forcelist=session_config['retry_status_forcelist'],
                    allowed_methods=Retry.DEFAULT_ALLOWED_METHODS if
                    # Passing False to method_whitelist means allow all methods
                    not session_config.get("allow_retry_on_all_methods", False) else False,
                    raise_on_status=True)
    adapter = TimeoutHTTPAdapter(timeout=session_config.get("timeout", DEFAULT_REQUESTS_TIMEOUT), max_retries=retries)
    session.mount('http://', adapter)
    session.mount('https://', adapter)

    if url:
        # allow whitelisted hosts to bypass SSL cert verification
        upr = urlparse(url)
        bypass_cert_verify_host_list = session_config.get("bypass_cert_verify_host_list", [])
        if upr.scheme == "https" and upr.hostname in bypass_cert_verify_host_list:
            session.verify = False

    return session


def make_dirs(path, mode=0o777):
    if not os.path.isdir(path):
        try:
            os.makedirs(path, mode=mode)
        except OSError as error:
            if error.errno != errno.EEXIST:
                raise


def copy_config(src, dst):
    config_dir = os.path.dirname(dst)
    make_dirs(config_dir, mode=0o750)
    shutil.copy2(src, dst)


def write_config(config_file=DEFAULT_CONFIG_FILE, config=DEFAULT_CONFIG):
    config_dir = os.path.dirname(config_file)
    make_dirs(config_dir, mode=0o750)
    with io.open(config_file, 'w', newline='\n', encoding='utf-8') as cf:
        config_data = json.dumps(config, ensure_ascii=False, indent=2)
        cf.write(config_data)
        cf.close()


def read_config(config_file=DEFAULT_CONFIG_FILE, create_default=False, default=DEFAULT_CONFIG):
    if not config_file:
        config_file = DEFAULT_CONFIG_FILE

    if not os.path.isfile(config_file) and create_default:
        logging.info("No default configuration file found, attempting to create one at: %s" % config_file)
        try:
            write_config(config_file, default)
        except Exception as e:
            logging.warning("Unable to create configuration file %s. Using internal defaults. %s" %
                            (config_file, format_exception(e)))

    if os.path.isfile(config_file):
        with open(config_file, encoding='utf-8') as cf:
            config = cf.read()
            return json.loads(config, object_pairs_hook=OrderedDict)
    else:
        logging.debug("Unable to locate configuration file %s. Using internal defaults." % config_file)
        return default


def lock_file(file_path, mode, exclusive=True, timeout=60):
    return portalocker.Lock(file_path, mode=mode, timeout=timeout, fail_when_locked=True,
                            flags=(portalocker.LOCK_EX | portalocker.LOCK_NB) if exclusive else
                            (portalocker.LOCK_SH | portalocker.LOCK_NB))


def write_credential(credential_file=DEFAULT_CREDENTIAL_FILE, credential=DEFAULT_CREDENTIAL):
    credential_dir = os.path.dirname(credential_file)
    make_dirs(credential_dir, mode=0o750)
    with lock_file(credential_file, mode='w', exclusive=True) as cf:
        os.chmod(credential_file, 0o600)
        credential_data = json.dumps(credential, ensure_ascii=False, indent=2)
        cf.write(credential_data)
        cf.flush()
        os.fsync(cf.fileno())


def _lock_waiting(file_path, mode, timeout):
    """An exclusive portalocker lock that waits up to timeout seconds for another holder."""
    return portalocker.Lock(file_path, mode=mode, timeout=timeout, check_interval=0.1, fail_when_locked=False,
                            flags=portalocker.LOCK_EX | portalocker.LOCK_NB)


def update_credential(update, credential_file=DEFAULT_CREDENTIAL_FILE, timeout=60):
    """
    Read-modify-write the credential file under one exclusive lock, so that two writers (a
    login and a service-login for different hosts, say) cannot lose each other's change.

    update(credential) changes the parsed credential dict in place, or raises to leave the file
    as it was. The lock is on the credential file itself and the file is rewritten in place, as
    write_credential() and every earlier deriva-py do, so they all exclude each other. Returns
    the credential as written.
    """
    credential_file = credential_file or DEFAULT_CREDENTIAL_FILE
    make_dirs(os.path.dirname(credential_file), mode=0o750)
    if not os.path.exists(credential_file):
        try:
            os.close(os.open(credential_file, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600))
        except FileExistsError:
            pass
    with _lock_waiting(credential_file, 'r+', timeout) as cf:
        text = cf.read()
        credential = json.loads(text, object_pairs_hook=OrderedDict) if text.strip() else OrderedDict()
        update(credential)
        cf.seek(0)
        cf.truncate()
        cf.write(json.dumps(credential, ensure_ascii=False, indent=2))
        cf.flush()
        os.fsync(cf.fileno())
    os.chmod(credential_file, 0o600)
    return credential


def read_client_credentials(client_credentials_file=DEFAULT_CLIENT_CREDENTIALS_FILE):
    """
    The hosts of a client-credentials file, {"version": 1, "hosts": {host: entry}}: the
    configuration of robots that mint and renew their own tokens (see
    credenza_auth_utils.CredenzaClientCredentialsAuth). It is kept apart from the tokens in the
    credential file, which older tools rewrite whole. A missing file has no hosts; a file of
    another version raises ValueError rather than being misread.
    """
    client_credentials_file = client_credentials_file or DEFAULT_CLIENT_CREDENTIALS_FILE
    try:
        with open(client_credentials_file, encoding='utf-8') as cf:
            text = cf.read()
    except FileNotFoundError:
        return OrderedDict()
    doc = json.loads(text, object_pairs_hook=OrderedDict) if text.strip() else {}
    return _client_credentials_hosts(doc, client_credentials_file)


def _client_credentials_hosts(doc, client_credentials_file):
    if isinstance(doc, dict) and not doc:
        return OrderedDict()
    if not isinstance(doc, dict) or doc.get("version") != CLIENT_CREDENTIALS_FILE_VERSION:
        version = doc.get("version") if isinstance(doc, dict) else None
        raise ValueError("The client-credentials file %s has version %r; this deriva-py reads version %d." %
                         (client_credentials_file, version, CLIENT_CREDENTIALS_FILE_VERSION))
    if not isinstance(doc.get("hosts"), dict):
        raise ValueError("The client-credentials file %s has no hosts object." % client_credentials_file)
    return doc["hosts"]


def update_client_credentials(update, client_credentials_file=DEFAULT_CLIENT_CREDENTIALS_FILE, timeout=60):
    """
    Read-modify-write a client-credentials file: update(hosts) changes the hosts dict in place.

    Writers hold an exclusive lock on the sidecar <file>.lock for the whole read-modify-write
    (credenza-manage takes the same lock: portalocker's POSIX lock is fcntl.flock), and replace
    the file atomically with a mode 0600 copy, so a reader never sees it half written and a
    crash cannot truncate a robot's secret. Keys this code does not know are kept.
    """
    path = os.path.realpath(client_credentials_file or DEFAULT_CLIENT_CREDENTIALS_FILE)
    directory = os.path.dirname(path)
    make_dirs(directory, mode=0o700)
    with _lock_waiting(path + '.lock', 'a', timeout):
        try:
            with open(path, encoding='utf-8') as cf:
                text = cf.read()
        except FileNotFoundError:
            text = ""
        doc = json.loads(text, object_pairs_hook=OrderedDict) if text.strip() else OrderedDict()
        hosts = _client_credentials_hosts(doc, path)
        if not doc:
            doc = OrderedDict([("version", CLIENT_CREDENTIALS_FILE_VERSION), ("hosts", hosts)])
        update(hosts)
        replace_private_file(path, json.dumps(doc, ensure_ascii=False, indent=2) + "\n")


def replace_private_file(path, text, attempts=20):
    """
    Atomically replace a file holding secrets with text, mode 0600 from the start. On Windows a
    replace fails while another process has the file open (a reader), so it is retried briefly.
    """
    directory = os.path.dirname(path)
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=os.path.basename(path) + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, 0o600)
        for attempt in range(attempts):
            try:
                os.replace(tmp, path)
                break
            except PermissionError:
                if platform.system() != "Windows" or attempt == attempts - 1:
                    raise
                time.sleep(0.05)
        tmp = None
    finally:
        if tmp is not None and os.path.exists(tmp):
            os.unlink(tmp)


def read_credential(credential_file=DEFAULT_CREDENTIAL_FILE, create_default=False, default=DEFAULT_CREDENTIAL):
    if not credential_file:
        credential_file = DEFAULT_CREDENTIAL_FILE

    if not os.path.isfile(credential_file) and create_default:
        logging.info("No default credential file found, attempting to create one at: %s" % credential_file)
        try:
            write_credential(credential_file, default)
        except Exception as e:
            logging.warning("Unable to create credential file %s. Using internal (empty) defaults. %s" %
                            (credential_file, format_exception(e)))

    if os.path.isfile(credential_file):
        with lock_file(credential_file, mode='r', exclusive=False) as cf:
            credential = cf.read()
            return json.loads(credential, object_pairs_hook=OrderedDict)
    else:
        logging.debug("Unable to locate credential file %s. Using internal (empty) defaults." % credential_file)
        return default


def get_oauth_scopes_for_host(host,
                              config_file=DEFAULT_CONFIG_FILE,
                              force_refresh=False,
                              warn_on_discovery_failure=False):
    config = read_config(config_file or DEFAULT_CONFIG_FILE, create_default=True)
    required_scopes = config.get(OAUTH2_SCOPES_KEY)
    result = dict()
    upr = urlparse(host)
    if upr.scheme and upr.netloc:
        if upr.scheme not in ("http", "https"):
            return result
        url = urljoin(host, "/authn/discovery")
        host = upr.hostname
    else:
        url = "https://%s/authn/discovery" % host
    # determine the scope to use based on host-to-scope(s) mappings in the config file
    if required_scopes:
        for hostname, scopes in required_scopes.items():
            if host.lower() == hostname.lower():
                result = scopes
                break
    if not result or force_refresh:
        session = get_new_requests_session(url, session_config=config.get("session", DEFAULT_SESSION_CONFIG))
        try:
            r = session.get(url, headers=DEFAULT_HEADERS)
            r.raise_for_status()
            result = r.json().get(OAUTH2_SCOPES_KEY)
            if result:
                if not config.get(OAUTH2_SCOPES_KEY):
                    config[OAUTH2_SCOPES_KEY] = {}
                config[OAUTH2_SCOPES_KEY].update({host: result})
                write_config(config_file or DEFAULT_CONFIG_FILE, config=config)
        except Exception as e:
            msg = "Unable to discover and/or update the \"%s\" mappings from [%s]. Requests to this host that " \
                  "use OAuth2 scope-specific bearer tokens may fail or provide only limited access. %s" % \
                  (OAUTH2_SCOPES_KEY, url, format_exception(e))
            if warn_on_discovery_failure:
                logging.warning(msg)
            else:
                logging.debug(msg)
        finally:
            session.close()
    return result


def format_credential(token=None, oauth2_token=None, username=None, password=None):
    if username and password:
        return {"username": username, "password": password}
    credential = dict()
    if token:
        credential.update({"cookie": "webauthn=%s" % token})
    if oauth2_token:
        credential.update({"bearer-token": "%s" % oauth2_token})
    if not credential:
        raise ValueError(
            "Missing required argument(s): a supported authentication token or a username/password must be provided.")

    return credential


def bootstrap(logging_level=logging.INFO):
    init_logging(level=logging_level)
    read_config(create_default=True)
    read_credential(create_default=True)


def load_cookies_from_file(cookie_file=None):
    if not cookie_file:
        cookie_file = DEFAULT_SESSION_CONFIG["cookie_jar"]
    cookies = MozillaCookieJar()
    # Load and return saved cookies if existing
    if os.path.isfile(cookie_file):
        try:
            cookies.load(cookie_file, ignore_discard=True, ignore_expires=True)
            return cookies
        except Exception as e:
            logging.warning(format_exception(e))

    # Create new empty cookie file otherwise
    cookies.save(cookie_file, ignore_discard=True, ignore_expires=True)
    os.chmod(cookie_file, 0o600)

    return cookies


def resource_path(relative_path, default=os.path.abspath(".")):
    if default is None:
        return relative_path
    return os.path.join(default, relative_path)


def get_transfer_summary(total_bytes, elapsed_time):
    total_secs = elapsed_time.total_seconds()
    transferred = \
        float(total_bytes) / float(Kilobyte) if total_bytes < Megabyte else float(total_bytes) / float(Megabyte)
    throughput = str(" at %.2f MB/second" % (transferred / total_secs)) if (total_secs >= 1) else ""
    elapsed = str("Elapsed time: %s." % elapsed_time) if (total_secs > 0) else ""
    summary = "%.2f %s transferred%s. %s" % \
              (transferred, "KB" if total_bytes < Megabyte else "MB", throughput, elapsed)
    return summary


def calculate_optimal_transfer_shape(size,
                                     chunk_limit=DEFAULT_MAX_CHUNK_LIMIT,
                                     requested_chunk_size=DEFAULT_CHUNK_SIZE,
                                     byte_align=Kilobyte * 64):
    if size == 0:
        return DEFAULT_CHUNK_SIZE, 1, 0
    if size < 0:
        raise ValueError('Parameter "size" cannot be negative')
    if chunk_limit <= 0:
        raise ValueError('Parameter "chunk_limit" must be greater than zero')
    if byte_align <= 0:
        raise ValueError('Parameter "byte_align" must be greater than zero')

    if size > (HARD_MAX_CHUNK_SIZE * chunk_limit):
        raise ValueError("Size %d exceeds limit for max chunk size %d and chunk count %d" %
                         (size, HARD_MAX_CHUNK_SIZE, chunk_limit))
    calculated_chunk_size = math.ceil(math.ceil(size / chunk_limit) / byte_align) * byte_align
    chosen_chunk_size = min(HARD_MAX_CHUNK_SIZE, max(requested_chunk_size, calculated_chunk_size))
    remainder = size % chosen_chunk_size
    chunk_count = size // chosen_chunk_size
    if remainder:
        chunk_count += 1
    return chosen_chunk_size, chunk_count, remainder


def json_item_handler(input_file, callback):
    with io.open(input_file, "r", encoding='utf-8') as infile:
        line = infile.readline().lstrip()
        infile.seek(0)
        is_json_stream = False
        if line.startswith('{') and line.endswith('}\n'):
            input_json = infile
            is_json_stream = True
        else:
            input_json = json.load(infile, object_pairs_hook=OrderedDict)
        try:
            for item in input_json:
                if is_json_stream:
                    item = json.loads(item, object_pairs_hook=OrderedDict)
                if callback:
                    callback(item)
        finally:
            infile.close()

def topo_ranked(depmap: dict[Any,Union[set,Iterable]]) -> list[set]:
    """Return list-of-sets representing values in ranked tiers as a topological partial order.

    :param depmap: Dictionary mapping of values to required values.

    The entire set of values to rank must be represented as keys in
    depmap, and therefore must be hashable. For each depmap key, the
    corresponding value should be a set of required values, or an
    iterable of required values suitable to pass to set(). An empty
    set or iterable represents a lack of requirements to satisfy for
    a given key value.

    The result list provides a partial order satisfying the
    requirements from the dependency map. Each entry in the list is a
    set representing a tier of values with equal rank. Values in a
    given tier do not require any value from a tier at a higher index.

    Raises ValueError if a requirement cannot be satisfied in any order.

    """
    def opportunistic_set(s):
        if isinstance(s, set):
            return s
        elif isinstance(s, Iterable):
            return set(s)
        else:
            raise TypeError(f"bad depmap operand to topo_ranked(), got {type(s)} instead of expected set or iterable")

    if not isinstance(depmap, dict):
        raise TypeError(f"bad depmap operand to topo_ranked(), got {type(depmap)} instead of expected dict")

    # make a mutable copy that supports our incremental algorithm
    depmap = {
        k: opportunistic_set(v)
        for k, v in depmap.items()
    }

    ranked = []
    satisfied = set()

    while depmap:
        tier = set()
        ranked.append(tier)

        for item, requires in list(depmap.items()):
            if requires.issubset(satisfied):
                tier.add(item)
                del depmap[item]

        # sanity-check for cyclic or unreachable requirements
        if not tier:
            raise ValueError(f"bad operand depmap to topo_ranked(), unsatisfiable={depmap}")

        satisfied.update(tier)

    return ranked

def topo_sorted(depmap: dict[Any,Union[set,Iterable]]) -> list:
    """Return list of items topologically sorted.

    :param depmap: Dictionary mapping of values to required values.

    This is a simple wrapper to flatten the partially ordered output
    of topo_ranked(depmap) into an arbitrary total order.

    The entire set of values to sort must be represented as keys in
    depmap, and therefore must be hashable. For each depmap key, the
    corresponding value should be a set of required values, or an
    iterable of required values suitable to pass to set(). An empty
    set or iterable represents a lack of requirements to satisfy for
    a given key value.

    The result list provides a total order satisfying the requirements
    from the dependency map. Values at lower indices do not require
    values at higher indices.

    Raises ValueError if a requirement cannot be satisfied in any order.

    """
    return [ v for tier in topo_ranked(depmap) for v in tier ]

_crockford_base32_codex = '0123456789ABCDEFGHJKMNPQRSTVWXYZ'

def crockford_b32encode(v: int, grplen: int=4) -> str:
    """Encode a non-negative integer using the Crockford Base-32 representation.

    :param v: Non-negative integer value to encode.
    :param grplen: Non-negative number of output symbols in each group.

    The input integer value is interpreted as an arbitrary-length bit
    stream of length v.bit_length(). The input integer is
    zero-extended to make the length a multiple of 5, i.e. effectively
    prefix-padded with zero bits.

    The result is a string uses the Crockford Base-32 representation
    without any checksum suffix.

    Output symbols are separated by a hyphen in groups of grplen
    symbols. Specify grplen=0 to suppress hyphenation.

    This function is the inverse of crockford_b32decode().

    Those wishing to encode negative integers must use their own
    convention to somehow multiplex sign information into the bit
    stream represented by the non-negative integer.

    """
    sep = '-'

    if not isinstance(v, int):
        raise TypeError(f"bad operand for crockford_b32encode(): {v=}")

    if not isinstance(grplen, int):
        raise TypeError(f"bad operand for crockford_b32encode(): {grplen=}")

    if v < 0:
        raise ValueError(f"bad operand for crockford_b32encode(): {v=}")

    if grplen < 0:
        raise ValueError(f"bad operand for crockford_b32encode(): {grplen=}")

    encoded_rev = []
    d = 0
    while v > 0:
        # encode 5-bit chunk
        code = _crockford_base32_codex[v % 32]
        v = v // 32
        # add (optional) group separator
        if grplen > 0 and d > 0 and d % grplen == 0:
            encoded_rev.append(sep)
        d += 1
        encoded_rev.append(code)

    # trim "leading" zeroes and separators
    while encoded_rev and encoded_rev[-1] in {'0', sep}:
        del encoded_rev[-1]

    # but restore zero for base case
    if not encoded_rev:
        encoded_rev.append('0')

    return ''.join(reversed(encoded_rev))

def crockford_b32decode(s: str) -> int:
    """Decode Crockford base-32 string representation to non-negative integer.

    :param s: String to decode.

    The input string is decoded as a sequence of Crockford Base-32
    symbols, each encoding 5 bits, such that the first symbol
    represents the most-signficant bits.

    The result is the non-negative integer corresponding to the
    decoded bit stream.

    The Crockford decode process is case-insensitive and recognizes
    several synonyms for likely typographical errors. Namely,
    'O'->'0', 'I'->'1', and 'L'->'1'.

    Optional hyphens may be present in the input string to break it
    into symbol groups. These bear no information and are simply
    ignored.

    The optional checksum suffix from Crockford's proposal is
    not supported.

    """
    sep = '-'
    inverted_codex = {
        _crockford_base32_codex[i]: i
        for i in range(32)
    }
    # add normalization alternatives
    inverted_codex.update({'O':0, 'I':1, 'L':1})

    if not isinstance(s, str):
        raise TypeError(f"bad operand for crockford_b32decode() {s=}")

    # make decoding case-insensitive
    s = s.upper()
    # remove separators
    s = s.replace(sep, '')

    res = 0
    for d in range(len(s)):
        try:
            symbol = s[d]
            coded = inverted_codex[symbol]
        except KeyError as e:
            raise ValueError(f"bad operand for crockford_b32decode(): unsupported {symbol=} in {s=}")

        res = (res << 5) + coded

    return res

def int_to_uintX(i: int, nbits: int) -> int:
    """Cast integer to an unsigned integer of desired width.

    :param i: Signed integer to encode.
    :param nbits: Number output bits.

    For negative inputs, the requested nbits must be equal or greater
    than i.bit_length(). For non-negative inputs, the requested nbits
    must be greater than i.bit_length(). The output bits are to be
    interpreted as 2's complement, so the most-significant bit is set
    to represent negative inputs and kept clear to represent
    non-negative inputs.

    This function is the inverse of uintX_to_int() when both are called
    using the same nbits operand.

    """
    if not isinstance(i, int):
        raise TypeError(f"bad operand to int_to_uintX() {i=}")

    if not isinstance(nbits, int):
        raise TypeError(f"bad operand to int_to_uintX() {nbits=}")

    if nbits < 1:
        raise ValueError(f"bad operand to int_to_uintX() {nbits=}")

    if i >= 0:
        if i.bit_length() >= nbits:
            raise ValueError(f"bad operand to int_to_uintX() {i=} {nbits=}")
        return i
    else:
        if i.bit_length() > nbits:
            raise ValueError(f"bad operand to int_to_uintX() {i=} {nbits=}")
        hibit_mask = (1 << (nbits-1))
        return i + hibit_mask + hibit_mask

def uintX_to_int(b: int, nbits: int) -> int:
    """Cast unsigned integer of known width into signed integer.

    :param b: The non-negative integer holding bits to convert.
    :param nbits: The number of input bits.

    The specified input nbits must be equal or greater than
    i.bit_length(). The input bits are interpreted as 2's complement,
    so values with the most-significant bit set are recast as negative
    numbers while inputs with the highest bit unset remain unchanged.

    This function is the inverse of int_to_uintX() when both are called
    using the same nbits operand.

    """
    if not isinstance(b, int):
        raise TypeError(f"bad operand to uintX_to_int() {b=}")

    if not isinstance(nbits, int):
        raise TypeError(f"bad operand to uintX_to_int() {nbits=}")

    if b < 0:
        raise ValueError(f"bad operand to uintX_to_int() {b=}")

    if nbits < 1:
        raise ValueError(f"bad operand to uintX_to_int() {nbits=}")

    if b.bit_length() > nbits:
        raise ValueError(f"bad operand to uintX_to_int() {b=} {nbits=}")

    hibit_mask = 1 << (nbits-1)

    if b & hibit_mask:
        return b - hibit_mask - hibit_mask
    else:
        return b

def datetime_to_epoch_microseconds(dt: datetime.datetime) -> int:
    """Convert a datatime to integer microseconds-since-epoch.

    :param dt: A timezone-aware datetime.datetime instance.
    """
    # maintain exact microsecond precision in integer result
    delta = dt - datetime.datetime(
        1970, 1, 1, tzinfo=datetime.timezone.utc
    )
    whole_seconds = delta.days * 86400 + delta.seconds
    return whole_seconds * 1000000 + delta.microseconds

def epoch_microseconds_to_datetime(us: int) -> datetime.datetime:
    """Convert integer microseconds-since-epoch to timezone-aware datetime.

    :param us: Integer microseconds-since-epoch.
    """
    return datetime.datetime(
        1970, 1, 1, tzinfo=datetime.timezone.utc
    ) + datetime.timedelta(
        seconds=us//1000000,
        microseconds=us%1000000,
    )

class AttrDict (dict):
    """Dictionary with optional attribute-based lookup.

       For keys that are valid attributes, self.key is equivalent to
       self[key].
    """
    def __getattr__(self, a):
        try:
            return self[a]
        except KeyError as e:
            raise AttributeError(str(e))

    def __setattr__(self, a, v):
        self[a] = v

    def update(self, d):
        dict.update(self, d)


# convenient enumeration of common annotation tags
tag = AttrDict({
    'display':            'tag:misd.isi.edu,2015:display',
    'table_alternatives': 'tag:isrd.isi.edu,2016:table-alternatives',
    'column_display':     'tag:isrd.isi.edu,2016:column-display',
    'key_display':        'tag:isrd.isi.edu,2017:key-display',
    'foreign_key':        'tag:isrd.isi.edu,2016:foreign-key',
    'generated':          'tag:isrd.isi.edu,2016:generated',
    'immutable':          'tag:isrd.isi.edu,2016:immutable',
    'non_deletable':      'tag:isrd.isi.edu,2016:non-deletable',
    'app_links':          'tag:isrd.isi.edu,2016:app-links',
    'table_display':      'tag:isrd.isi.edu,2016:table-display',
    'visible_columns':    'tag:isrd.isi.edu,2016:visible-columns',
    'visible_foreign_keys': 'tag:isrd.isi.edu,2016:visible-foreign-keys',
    'export':             'tag:isrd.isi.edu,2016:export',
    'export_2019':        'tag:isrd.isi.edu,2019:export',
    'export_fragment_definitions': 'tag:isrd.isi.edu,2021:export-fragment-definitions',    
    'asset':              'tag:isrd.isi.edu,2017:asset',
    'citation':           'tag:isrd.isi.edu,2018:citation',
    'required':           'tag:isrd.isi.edu,2018:required',
    'indexing_preferences': 'tag:isrd.isi.edu,2018:indexing-preferences',
    'bulk_upload':        'tag:isrd.isi.edu,2017:bulk-upload',
    'chaise_config':      'tag:isrd.isi.edu,2019:chaise-config',
    'source_definitions': 'tag:isrd.isi.edu,2019:source-definitions',
    'indexing_preferences': 'tag:isrd.isi.edu,2018:indexing-preferences',
    'google_dataset':     'tag:isrd.isi.edu,2021:google-dataset',
    'column_defaults':    'tag:isrd.isi.edu,2023:column-defaults',
    'viz_3d_display':     'tag:isrd.isi.edu,2021:viz-3d-display',
})
