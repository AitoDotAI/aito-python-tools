"""A local Aito in Docker, managed for the user: start, inspect, stop, rotate keys, upgrade

Talks to the ``docker`` command rather than the Docker API, so it needs nothing beyond
the standard library and works wherever the user's own ``docker`` works.

The image contract it relies on (the free image, aito-core docker/free):

- ``READ_WRITE_APIKEY`` / ``APIKEY`` in the environment are the keys, read by the
  engine itself. When both are set the entrypoint generates nothing.
- ``GET /version`` answers 200 without a key once the server is up; an authenticated
  ``GET /api/v2/schema`` proves the key.
- HTTP on 9005, the Postgres wire on 5432, state on ``/io/state``.
- ``JVM_XMX`` sets the heap (the image's default is 2g); an offline licence is read from
  ``/run/secrets/aito-license`` by the image's user, uid 1000, and ``GET /api/v2/_version``
  (with a key; the public ``/version`` carries no licence) reports its state as
  ``license.state`` and ``license.reason``.
"""

import hashlib
import io
import json
import os
import re
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import stat
import tarfile
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from . import profiles

#: The engine release this SDK version runs. Pinned by digest: a tag can be re-pointed,
#: a digest cannot. Moves with SDK releases; ``aito upgrade`` applies it.
PINNED_IMAGE = ('ghcr.io/aitohq/aito:v2.13.3'
                '@sha256:0d504cfa785642eace8acc31efd02c623da0baef3edf5ee81af76711cf48dfa3')
#: The volume name aito.ai/docker already tells people to use, so a user who started
#: there keeps their data when they switch to ``aito start``.
DEFAULT_VOLUME = 'aito-state'
DEFAULT_CONTAINER = 'aito'
DEFAULT_PROFILE = 'local'
DEFAULT_PORT = 9005
DEFAULT_SQL_PORT = 5432
#: Marks the containers this tool may replace. One it did not create is never touched.
MANAGED_LABEL = 'ai.aito.managed-by=aitoai-cli'
#: Which profile a managed container belongs to: another profile never replaces it.
PROFILE_LABEL = 'ai.aito.profile'
KEY_FILE = '/io/state/.aito-api-keys'
#: What a profile written by `aito start` holds; `from_profile` refuses one missing any.
PROFILE_FIELDS = ('instance_url', 'api_key', 'read_only_api_key', 'container', 'volume', 'image', 'port', 'sql_port')
#: Optional profile fields: absent in profiles written before them, and empty when cleared.
OPTIONAL_FIELDS = ('memory', 'license_file', 'license_key', 'license_api')
#: Where the image validates an online licence key unless --license-api says otherwise.
DEFAULT_LICENSE_API = 'https://console.aito.ai'
_LOOPBACK_HOSTS = ('127.0.0.1', 'localhost', '::1')
#: Where `aito start --license-token/--license-file` keeps the licence: one owner-only file
#: per profile, next to the credentials. The profile stores its path, never the token.
LICENSE_DIR = profiles.CONFIG_DIR / 'licenses'
#: The image's secret path. This tool COPIES the licence there (owned by the image's user, uid
#: 1000, mode 0400) rather than bind-mounting the host file: a 0600 host file is unreadable to
#: uid 1000 on a Linux host whose user is another uid, and under rootless Docker or Podman.
LICENSE_MOUNT = '/run/secrets/aito-license'
IMAGE_UID = 1000
#: Which licence a container was started with (a digest, not the token): the engine reads the
#: licence at startup, so a renewed one needs a new container.
LICENSE_LABEL = 'ai.aito.license-sha256'
#: The states in which a licence is in force (aito-core LicenseStatus.Paid).
LICENSED_STATES = ('licensed', 'expiring', 'grace')
_MEMORY = re.compile(r'([1-9][0-9]*)([mMgG])')
#: below this the engine cannot load even a small data set
MIN_MEMORY_MB = 1024
#: the heap may take at most this share of Docker's memory: the JVM needs room beyond its heap,
#: and an OOM-killed server under --restart unless-stopped would restart forever
MAX_MEMORY_SHARE = 0.75
#: how long a configured licence's state may take to appear on /version after a start
LICENSE_CHECK_TIMEOUT = 30.0


def _memory_mb(memory: str) -> int:
    n, unit = _MEMORY.fullmatch(memory).groups()
    return int(n) * (1024 if unit in 'gG' else 1)


def _mb_text(mb: int) -> str:
    return f'{mb // 1024}g' if mb % 1024 == 0 else f'{mb}m'


def default_container(profile: str) -> str:
    """`aito` for the default profile, `aito-<profile>` otherwise, so profiles never share one"""
    return DEFAULT_CONTAINER if profile == DEFAULT_PROFILE else f'aito-{profile}'


def default_volume(profile: str) -> str:
    return DEFAULT_VOLUME if profile == DEFAULT_PROFILE else f'aito-{profile}-state'


def say(message: str) -> None:
    """print now: docker's own output (a pull) goes straight to the terminal, and a buffered
    line of ours would otherwise appear after it"""
    print(message, flush=True)


class LocalServerError(RuntimeError):
    """a step failed; the message says what to do"""


@dataclass
class ServerConfig:
    profile: str = DEFAULT_PROFILE
    container: str = DEFAULT_CONTAINER
    volume: str = DEFAULT_VOLUME
    image: str = PINNED_IMAGE
    port: int = DEFAULT_PORT
    sql_port: int = DEFAULT_SQL_PORT
    #: the JVM heap (JVM_XMX), e.g. '6g'; None runs the image's default (2g)
    memory: Optional[str] = None
    #: the stored licence file mounted at LICENSE_MOUNT; None runs without a licence (free caps)
    license_file: Optional[str] = None
    #: an ONLINE licence key (ak_live_...), passed as AITO_LICENSE_KEY: the image validates it against its
    #: licence validator (console.aito.ai). Not a file: a value in the secret file is read as an OFFLINE token,
    #: which is authoritative, and an online key there is 'invalid' (aito-core LicenseHolder.LicenseSources).
    license_key: Optional[str] = None
    #: the validator the server sends the key to (AITO_LICENSE_API), when not the default: explicit and remembered,
    #: never read from the user's shell, since it decides where the customer's key goes
    license_api: Optional[str] = None

    @property
    def url(self) -> str:
        # 127.0.0.1, not localhost: the ports are published on IPv4 loopback only, and a
        # client that resolves localhost to ::1 first (macOS, some Linux) is refused there
        return f'http://127.0.0.1:{self.port}'

    @classmethod
    def from_profile(cls, name: str) -> 'ServerConfig':
        """the server a profile describes; raises when there is none, or it is incomplete"""
        p = profiles.load_profile(name)
        again = "`aito start`" + (f" --profile {name}" if name != DEFAULT_PROFILE else "")
        if not p or 'container' not in p:
            raise LocalServerError(f"no local server profile '{name}'. Start one with {again}")
        missing = [f for f in PROFILE_FIELDS if not p.get(f)]
        if missing:
            raise LocalServerError(
                f"profile '{name}' is missing {', '.join(missing)} (edited by hand, or written by "
                f"`aito configure`?). {again} fills them in again.")
        try:
            if p.get('license_key') and p.get('license_file'):
                raise LocalServerError(
                    f"profile '{name}' holds both an online licence key and a licence file (edited by hand?); "
                    f"give the one to use with `{again} --license-key -` or `{again} --license-file FILE`")
            return cls(profile=name, container=p['container'], volume=p['volume'], image=p['image'],
                       port=int(p['port']), sql_port=int(p['sql_port']),
                       memory=p.get('memory') or None, license_file=p.get('license_file') or None,
                       license_key=p.get('license_key') or None, license_api=p.get('license_api') or None)
        except ValueError:
            raise LocalServerError(f"profile '{name}' has a non-numeric port; {again} fixes it")

    @classmethod
    def for_start(cls, name: str, **given) -> 'ServerConfig':
        """what `aito start` runs: the options given, else the profile's stored values, else defaults

        So a rerun keeps the image, ports, names, memory and licence it ran with: only `aito
        upgrade` moves the image, and a fallback SQL port stays put. A licence given here
        (``license_token`` or ``license_file``) is stored for the profile; ``no_license``
        drops the stored one.
        """
        token, lic_path, no_license = (given.pop('license_token', None), given.pop('license_file', None),
                                       given.pop('no_license', False))
        key = given.pop('license_key', None)
        if sum(x is not None for x in (token, lic_path, key, no_license or None)) > 1:
            raise LocalServerError("give one of --license-key, --license-token, --license-file and --no-license")
        if key is not None and not key.strip():
            raise LocalServerError("the licence key is empty")
        api = given.pop('license_api', None)
        if api is not None:
            _check_license_api(api)
        memory = given.get('memory')
        if memory is not None and not _MEMORY.fullmatch(memory):
            raise LocalServerError(
                f"--memory {memory!r} is not a heap size: a whole number of megabytes or gigabytes, e.g. 6g or 4096m")
        if memory is not None and _memory_mb(memory) < MIN_MEMORY_MB:
            raise LocalServerError(f"--memory {memory} is too small: the server needs at least 1g")
        stored = profiles.load_profile(name) or {}
        if stored.get('instance_url') and 'container' not in stored:
            # a profile from `aito configure` (a cloud or other instance): never overwrite it
            raise LocalServerError(
                f"profile '{name}' already holds credentials for {stored['instance_url']} (from `aito "
                f"configure`); `aito start` would overwrite them. Use another --profile.")

        def pick(key, default):
            if given.get(key) is not None:
                return given[key]
            return stored.get(key) or default

        # A new profile other than `local` starts on the first free port after 9005, so it
        # never collides with the `local` server (running or not yet started)
        first_port = DEFAULT_PORT
        if name != DEFAULT_PROFILE and given.get('port') is None and not stored.get('port'):
            first_port = next((p for p in range(DEFAULT_PORT + 1, DEFAULT_PORT + 50) if _port_free(p)),
                              DEFAULT_PORT + 1)
        try:
            cfg = cls(profile=name,
                      container=pick('container', default_container(name)),
                      volume=pick('volume', default_volume(name)),
                      image=pick('image', PINNED_IMAGE),
                      port=int(pick('port', first_port)),
                      sql_port=int(pick('sql_port', DEFAULT_SQL_PORT)),
                      memory=pick('memory', None) or None,
                      license_file=stored.get('license_file') or None,
                      license_key=stored.get('license_key') or None,
                      license_api=(api if api is not None else stored.get('license_api')) or None)
        except ValueError:
            raise LocalServerError(f"profile '{name}' has a non-numeric port; pass --port / --sql-port")
        for what, port in (('--port', cfg.port), ('--sql-port', cfg.sql_port)):
            if not 0 < port < 65536:
                raise LocalServerError(f"{what} {port} is not a usable port (1-65535)")
        if not cfg.container or not cfg.volume or not cfg.image:
            raise LocalServerError("--container, --volume and --image may not be empty")
        # the licence last: every other option is checked before anything is written
        if token is not None or lic_path is not None:
            cfg.license_file = store_license(name, token=token, file=lic_path)
            cfg.license_key = None
        elif key is not None:
            # one licence at a time: an offline one would be authoritative over the key, so it goes
            cfg.license_key = key.strip()
            cfg.license_file = None
            clear_license(name)
        elif no_license:
            cfg.license_file = None
            cfg.license_key = None
            cfg.license_api = None
            clear_license(name)
        return cfg


def _check_license_api(url: str) -> None:
    """https, or plain http on this machine only (a local proxy or a test): the key travels in the request"""
    from urllib.parse import urlparse
    u = urlparse(url)
    if u.scheme == 'https' and u.hostname:
        return
    if u.scheme == 'http' and u.hostname in _LOOPBACK_HOSTS:
        return
    raise LocalServerError(
        f"--license-api {url!r}: the licence key is sent there, so it must be an https:// URL "
        f"(plain http only to this machine: 127.0.0.1 or localhost)")


def _license_path(profile: str) -> Path:
    return LICENSE_DIR / f'{profile}.license'


def store_license(profile: str, token: Optional[str] = None, file: Optional[str] = None) -> str:
    """keep the profile's licence in an owner-only file (0600, directory 0700); returns its path

    A given file is copied, so moving or deleting the original does not break later starts.
    The token is never printed, logged or written anywhere else.
    """
    if file is not None:
        try:
            token = Path(file).read_text()
        except OSError as e:
            raise LocalServerError(f"cannot read the licence file {file}: {e.strerror}")
    token = (token or '').strip()
    if token.startswith('ak_'):
        # never echo it: the message names the option, not the value
        raise LocalServerError(
            "that is an ONLINE licence key (ak_...), not an offline licence: give it with `aito start "
            "--license-key -`, which passes it to the server's licence validator. The licence file and "
            "--license-token take an offline licence (aito1...).")
    if not token:
        raise LocalServerError("the licence is empty" + (f" ({file})" if file is not None else ""))
    LICENSE_DIR.mkdir(parents=True, exist_ok=True)
    os.chmod(LICENSE_DIR, stat.S_IRWXU)
    path = _license_path(profile)
    fd, tmp = tempfile.mkstemp(prefix=path.name + '.', suffix='.tmp', dir=str(LICENSE_DIR))  # created 0600
    try:
        with os.fdopen(fd, 'w') as f:
            f.write(token + '\n')
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise
    # the profile names it only when the start succeeds far enough to save (start/_save), so a
    # start that fails early leaves no partial profile behind
    return str(path)


def clear_license(profile: str) -> None:
    """drop the profile's licence: the next start runs with the free caps"""
    if profiles.load_profile(profile) is not None:
        profiles.save_profile(profile, {'license_file': ''})
    path = _license_path(profile)
    if path.exists():
        path.unlink()


def _license_bytes(path: str) -> bytes:
    try:
        return Path(path).read_bytes()
    except OSError:
        raise LocalServerError(
            f"the stored licence {path} is gone (deleted or moved?). Give it again with "
            f"`aito start --license-file FILE`, or run on the free caps with `aito start --no-license`.")


def _license_digest(path: str) -> str:
    return hashlib.sha256(_license_bytes(path)).hexdigest()[:16]


def _license_tar(token: bytes) -> bytes:
    """a tar stream for `docker cp - CTR:/run/`: secrets/aito-license owned by the image's user, 0400"""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode='w') as tar:
        d = tarfile.TarInfo('secrets')
        d.type, d.mode, d.mtime = tarfile.DIRTYPE, 0o755, int(time.time())
        tar.addfile(d)
        f = tarfile.TarInfo('secrets/aito-license')
        f.size, f.mode, f.uid, f.gid, f.mtime = len(token), 0o400, IMAGE_UID, IMAGE_UID, int(time.time())
        tar.addfile(f, io.BytesIO(token))
    return buf.getvalue()


def stored_keys(name: str) -> Dict[str, str]:
    p = profiles.load_profile(name) or {}
    if not p.get('api_key') or not p.get('read_only_api_key'):
        raise LocalServerError(
            f"profile '{name}' holds no complete key pair; `aito start` stores one, "
            f"`aito keys --rotate` makes a new one")
    return {'api_key': p['api_key'], 'read_only_api_key': p['read_only_api_key']}


def _docker(*args: str, check: bool = True, capture: bool = True,
            input: Optional[bytes] = None) -> subprocess.CompletedProcess:
    """run docker; `input` is bytes for its stdin (a tar stream for `docker cp -`)"""
    try:
        res = subprocess.run(['docker', *args], text=input is None, input=input,
                             stdout=subprocess.PIPE if capture else None,
                             stderr=subprocess.PIPE if capture else None)
        if input is not None and capture:
            res.stdout, res.stderr = (res.stdout or b'').decode(errors='replace'), (res.stderr or b'').decode(errors='replace')
    except FileNotFoundError:
        raise LocalServerError(
            "Docker is not installed. `aito start` runs Aito in Docker: install Docker Desktop "
            "(macOS, Windows) or Docker Engine (Linux), https://docs.docker.com/get-docker/")
    if check and res.returncode != 0:
        err = (res.stderr or '').strip() or f'exit {res.returncode}'
        raise LocalServerError(f"docker {args[0]} failed: {err}")
    return res


def check_docker() -> None:
    if shutil.which('docker') is None:
        _docker('version')  # raises the install hint
    # No --format: podman-as-docker has no .ServerVersion, and only the exit code matters here
    res = _docker('info', check=False)
    if res.returncode != 0:
        raise LocalServerError(
            "Docker is installed but its daemon is not reachable. Start Docker Desktop, or on Linux "
            "`sudo systemctl start docker` (and make sure your user may use it: `docker info`).\n"
            f"docker said: {(res.stderr or '').strip()}")
    # Docker Desktop on Windows can be in Windows-containers mode, where a Linux image cannot run
    os_type = _docker('version', '--format', '{{.Server.Os}}', check=False).stdout.strip().lower()
    if os_type == 'windows':
        raise LocalServerError(
            "Docker is running Windows containers, and Aito is a Linux image. Switch Docker Desktop to "
            "Linux containers (tray icon, \"Switch to Linux containers...\"), then run `aito start` again.")


def _inspect(container: str) -> Optional[Dict]:
    res = _docker('container', 'inspect', container, check=False)
    return json.loads(res.stdout)[0] if res.returncode == 0 else None


def _is_managed(info: Dict) -> bool:
    key, value = MANAGED_LABEL.split('=')
    return (info.get('Config', {}).get('Labels') or {}).get(key) == value


def _volume_exists(volume: str) -> bool:
    return _docker('volume', 'inspect', volume, check=False).returncode == 0


def _keys_on_volume(volume: str, image: str) -> Optional[Dict[str, str]]:
    """the keys an earlier plain `docker run` generated into this volume, if any

    Adopting them keeps every client that already uses them working. Read with a
    throwaway container, so nothing needs the volume's host path.
    """
    res = _docker('run', '--rm', '--entrypoint', 'cat', '-v', f'{volume}:/io/state', image, KEY_FILE,
                  check=False)
    if res.returncode != 0:
        return None
    keys = dict(line.split('=', 1) for line in res.stdout.splitlines() if '=' in line)
    if keys.get('READ_WRITE_APIKEY') and keys.get('APIKEY'):
        return {'api_key': keys['READ_WRITE_APIKEY'], 'read_only_api_key': keys['APIKEY']}
    return None


def _new_keys() -> Dict[str, str]:
    return {'api_key': secrets.token_hex(24), 'read_only_api_key': secrets.token_hex(24)}


def _port_free(port: int) -> bool:
    """whether Docker could publish this port on 127.0.0.1

    SO_REUSEADDR, as Docker's own proxy binds: without it, the TIME_WAIT sockets our
    health polls leave behind would make a just-stopped server's port look taken.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind(('127.0.0.1', port))
            return True
        except OSError:
            return False


def _get(url: str, key: Optional[str] = None, timeout: float = 3.0) -> int:
    req = urllib.request.Request(url, headers={'x-api-key': key} if key else {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except (urllib.error.URLError, OSError):
        return 0


def _exited(container: str) -> Optional[str]:
    """None while the container runs; else why it stopped, with the last lines of its log"""
    info = _inspect(container)
    if info is None:
        return "the container no longer exists (removed while starting?)"
    state = info['State']
    # --restart unless-stopped restarts a crashing container, so "running" alone hides the
    # crash: a restart before the server ever answered is the same failure
    crashed = state.get('Restarting') or info.get('RestartCount', 0) > 0
    if state.get('Running') and not crashed:
        return None
    tail = _docker('logs', '--tail', '15', container, check=False)
    log = ((tail.stdout or '') + (tail.stderr or '')).strip()
    hint = ""
    if 'exec format error' in log:
        hint = ("\nThe image is for another CPU architecture and this host cannot emulate it. On an arm64 "
                "Linux host, install emulation (`docker run --privileged --rm tonistiigi/binfmt --install amd64`) "
                "or wait for the multi-arch image.")
    how = (f"restarted {info.get('RestartCount', 0)} time(s)" if crashed else f"exit code {state.get('ExitCode')}")
    return f"{how}:\n{log}{hint}"


#: A native start is ~5 s on Linux, but ~70 s inside colima's VM and longer under CPU
#: emulation (measured in CI, .github/workflows/local-server.yml), so the wait is generous
#: and reports progress rather than sitting silent.
STARTUP_TIMEOUT = 300.0


def wait_healthy(url: str, api_key: str, timeout: float = STARTUP_TIMEOUT, container: Optional[str] = None,
                 log=None) -> float:
    """seconds until /version answers and the key is accepted; raises on timeout, a refused key,
    or (given the container) as soon as the container stops"""
    start = time.monotonic()
    next_note = 15.0
    while _get(f'{url}/version') != 200:
        if container and (why := _exited(container)):
            raise LocalServerError(f"the Aito container stopped during startup, {why}")
        waited = time.monotonic() - start
        if waited > timeout:
            raise LocalServerError(
                f"Aito did not answer on {url} within {timeout:.0f}s. See `aito logs`.")
        if log and waited > next_note:
            log(f"  still starting ({waited:.0f}s) ...")
            next_note += 15.0
        time.sleep(0.5)
    # The first authenticated request can be slow on a slow host (colima's VM took more
    # than 3 s): no answer, or a 5xx, is "not ready yet". Only 401/403 mean the key is wrong.
    while True:
        status = _get(f'{url}/api/v2/schema', api_key, timeout=30.0)
        if status == 200:
            return time.monotonic() - start
        if status in (401, 403):
            raise LocalServerError(
                f"Aito is up but refused the stored key (HTTP {status}). If this volume was started "
                f"with other keys, run `aito keys --rotate`.")
        if time.monotonic() - start > timeout:
            raise LocalServerError(
                f"Aito answered /version but not an authenticated request within {timeout:.0f}s "
                f"(last: {'no answer' if status == 0 else f'HTTP {status}'}). See `aito logs`.")
        time.sleep(1.0)


def _run_container(cfg: ServerConfig, keys: Dict[str, str]) -> None:
    # Keys go in through an env file, not -e arguments, so they never appear in the
    # process list. (docker inspect still shows them: the image takes keys by env.)
    fd, env_path = tempfile.mkstemp(prefix='aito-keys-', text=True)
    try:
        with os.fdopen(fd, 'w') as f:
            f.write(f"READ_WRITE_APIKEY={keys['api_key']}\nAPIKEY={keys['read_only_api_key']}\n")
            if cfg.memory:
                f.write(f"JVM_XMX={cfg.memory}\n")
            if cfg.license_key:
                f.write(f"AITO_LICENSE_KEY={cfg.license_key}\n")
            # where the key is validated, only when configured (--license-api), never from the user's shell
            if cfg.license_api:
                f.write(f"AITO_LICENSE_API={cfg.license_api}\n")
        token = _license_bytes(cfg.license_file) if cfg.license_file else None
        lic = ['--label', f'{LICENSE_LABEL}={hashlib.sha256(token).hexdigest()[:16]}'] if token else []
        _docker('create', '--name', cfg.container, '--label', MANAGED_LABEL,
                '--label', f'{PROFILE_LABEL}={cfg.profile}', *lic,
                '--restart', 'unless-stopped',
                '-p', f'127.0.0.1:{cfg.port}:9005', '-p', f'127.0.0.1:{cfg.sql_port}:5432',
                '-v', f'{cfg.volume}:/io/state', '--env-file', env_path, cfg.image)
    finally:
        os.unlink(env_path)
    if token:
        # Copied in, not bind-mounted: owned by the image's user and 0400, whoever owns the host
        # file and whatever runs Docker (rootless Docker, Podman, Docker Desktop). Never an env var,
        # so `docker inspect` does not show it. Every recreate copies it again.
        res = _docker('cp', '-a', '-', f'{cfg.container}:/run/', check=False, input=_license_tar(token))
        if res.returncode != 0:
            _docker('rm', '-f', cfg.container, check=False)
            raise LocalServerError(
                f"could not copy the licence into the container: {(res.stderr or '').strip() or res.returncode}")
    _docker('start', cfg.container)


def _remove_managed(container: str, profile: str) -> None:
    info = _inspect(container)
    if info is None:
        return
    if not _is_managed(info):
        raise LocalServerError(
            f"a container named '{container}' exists that `aito start` did not create; it is left "
            f"alone. Remove it (`docker rm -f {container}`) or choose another name with --container.")
    owner = (info.get('Config', {}).get('Labels') or {}).get(PROFILE_LABEL)
    if owner and owner != profile:
        raise LocalServerError(
            f"container '{container}' belongs to profile '{owner}'; replacing it would break that "
            f"profile's keys. Use --profile {owner}, or give this profile its own --container.")
    _docker('rm', '-f', container)


def _profile_on_port(port: int) -> Optional[str]:
    """the profile whose managed container publishes this port, if any"""
    for name, p in profiles.profiles().items():
        if p.get('container') and p.get('port') == str(port):
            info = _inspect(p['container'])
            if info and info['State'].get('Running'):
                return name
    return None


def _running_with(cfg: ServerConfig, keys: Dict[str, str]) -> bool:
    """the managed container is up with exactly this image, keys, ports, memory and licence"""
    info = _inspect(cfg.container)
    if not info or not _is_managed(info) or not info['State'].get('Running'):
        return False
    env = dict(e.split('=', 1) for e in info['Config'].get('Env', []) if '=' in e)
    ports = info['HostConfig'].get('PortBindings') or {}
    host_port = lambda p: int((ports.get(p) or [{}])[0].get('HostPort') or 0)  # noqa: E731
    # by image ID, not by the reference string: podman normalises the reference it stores
    return (str(info.get('Image', '')).replace('sha256:', '') == _image_id(cfg.image)
            and env.get('READ_WRITE_APIKEY') == keys['api_key']
            and env.get('APIKEY') == keys['read_only_api_key']
            and host_port('9005/tcp') == cfg.port and host_port('5432/tcp') == cfg.sql_port
            and env.get('JVM_XMX') == cfg.memory
            and env.get('AITO_LICENSE_KEY') == cfg.license_key
            and env.get('AITO_LICENSE_API') == cfg.license_api
            and (info['Config'].get('Labels') or {}).get(LICENSE_LABEL)
            == (_license_digest(cfg.license_file) if cfg.license_file else None))


def start(cfg: ServerConfig, activate: Optional[bool] = None, log=say) -> Dict:
    """start (or confirm) the local server and store its profile; idempotent

    Keys, in order: the profile's (so a restart never changes them), the ones an earlier
    plain `docker run` generated into the same volume, else new ones.
    """
    check_docker()
    _check_memory(cfg)
    if cfg.license_api and cfg.license_api.rstrip('/') != DEFAULT_LICENSE_API:
        # said before anything runs, failure or not: it decides where the customer's key is sent
        log(f"note: the licence key is validated at {cfg.license_api} (--license-api), not {DEFAULT_LICENSE_API}")
    stored = profiles.load_profile(cfg.profile) or {}
    notes: List[str] = []
    if stored.get('api_key') and stored.get('read_only_api_key'):
        keys = {'api_key': stored['api_key'], 'read_only_api_key': stored['read_only_api_key']}
    else:
        keys = None
        if _volume_exists(cfg.volume):
            _ensure_image(cfg.image, log)
            keys = _keys_on_volume(cfg.volume, cfg.image)
            notes.append(f"Adopted the keys already stored in volume '{cfg.volume}'." if keys else
                         f"Volume '{cfg.volume}' exists (its data is kept) but holds no keys this tool can "
                         f"read, so new keys were generated; keys it was started with no longer work.")
        keys = keys or _new_keys()

    if _running_with(cfg, keys):
        seconds = wait_healthy(cfg.url, keys['api_key'])
        state = 'already running'
    else:
        _remove_managed(cfg.container, cfg.profile)
        _ensure_image(cfg.image, log)
        if not _port_free(cfg.port):
            # the hint repeats --profile: without it, following the hint would restart the
            # `local` server on the new port instead (fresh-eyes rerun, 30.9)
            profile_flag = f" --profile {cfg.profile}" if cfg.profile != DEFAULT_PROFILE else ""
            holder = _profile_on_port(cfg.port)
            by = f"by the local Aito of profile '{holder}'" if holder else "by something else"
            raise LocalServerError(
                f"port {cfg.port} on 127.0.0.1 is in use {by}. Pick another: "
                f"`aito start{profile_flag} --port {cfg.port + 1}`")
        if not _port_free(cfg.sql_port):
            free = next((p for p in range(cfg.sql_port + 1, cfg.sql_port + 20) if _port_free(p)), None)
            if free is None:
                raise LocalServerError(f"no free port for SQL near {cfg.sql_port}; pass --sql-port")
            notes.append(f"Port {cfg.sql_port} is taken (a local Postgres?), so SQL is on {free}.")
            cfg.sql_port = free
        emulated = _emulation_note(cfg.image)
        if emulated:
            log(f"note: {emulated}")
        _run_container(cfg, keys)
        # Stored BEFORE the wait: if startup fails, `aito logs`, `status` and `stop` can still
        # reach the container, and the keys it runs with are not lost
        _save(cfg, keys)
        seconds = wait_healthy(cfg.url, keys['api_key'], container=cfg.container, log=log)
        state = 'started'

    _save(cfg, keys)
    notes.extend(check_license(cfg, keys['read_only_api_key']))
    active = profiles.active_profile_name()
    if activate or (activate is None and profiles.load_profile(active) is None):
        profiles.set_active_profile(cfg.profile)
        active = cfg.profile
    return {'state': state, 'seconds': seconds, 'keys': keys, 'config': cfg,
            'active': active == cfg.profile, 'notes': notes}


def _docker_memory() -> Optional[int]:
    """the memory Docker can give containers, in bytes (Docker Desktop's VM size), if it says"""
    res = _docker('info', '--format', '{{.MemTotal}}', check=False)
    try:
        return int(res.stdout.strip()) if res.returncode == 0 else None
    except ValueError:
        return None


def _check_memory(cfg: ServerConfig) -> None:
    if not cfg.memory:
        return
    total = _docker_memory()
    if not total:
        return
    most = int(total / 1024 ** 2 * MAX_MEMORY_SHARE) // 1024 * 1024   # whole gigabytes
    if _memory_mb(cfg.memory) > most:
        raise LocalServerError(
            f"--memory {cfg.memory} is more than this Docker can give it: Docker has "
            f"{total / 1024 ** 3:.1f} GB, and the heap may take at most {MAX_MEMORY_SHARE:.0%} of it "
            f"({_mb_text(max(most, MIN_MEMORY_MB))}), or the server is killed and restarted in a loop. "
            f"Pass a smaller --memory, or give Docker more memory (Docker Desktop: Settings, Resources).")


def _save(cfg: ServerConfig, keys: Dict[str, str]) -> None:
    profiles.save_profile(cfg.profile, {
        'instance_url': cfg.url, **keys, 'container': cfg.container, 'volume': cfg.volume,
        'image': cfg.image, 'port': str(cfg.port), 'sql_port': str(cfg.sql_port),
        'memory': cfg.memory or '', 'license_file': cfg.license_file or '',
        'license_key': cfg.license_key or '', 'license_api': cfg.license_api or ''})


def _get_json(url: str, key: Optional[str] = None) -> Tuple[int, Optional[Dict]]:
    """(HTTP status, JSON body) of a GET; status 0 when there is no answer"""
    req = urllib.request.Request(url, headers={'x-api-key': key} if key else {})
    try:
        with urllib.request.urlopen(req, timeout=3.0) as r:
            return r.status, json.loads(r.read().decode('utf-8'))
    except urllib.error.HTTPError as e:
        return e.code, None
    except (urllib.error.URLError, OSError, ValueError):
        return 0, None


#: what license_state found, besides a licence block
REFUSED, NOT_REPORTED, NO_ANSWER = 'refused', 'not reported', 'no answer'


def license_state(cfg: ServerConfig, key: Optional[str] = None) -> Tuple[str, Optional[Dict]]:
    """('ok', the `license` block), or (REFUSED | NOT_REPORTED | NO_ANSWER, None)

    From GET /api/v2/_version with the READ key (a read needs no write rights): the public
    /version carries no licence block. An engine without that route (404), or one whose body
    has no `license`, does not report its licence.
    """
    key = key or (profiles.load_profile(cfg.profile) or {}).get('read_only_api_key')
    status, body = _get_json(f'{cfg.url}{VERSION_PATH}', key)
    if status in (401, 403):
        return REFUSED, None
    if status == 404 or (status == 200 and not (body or {}).get('license')):
        return NOT_REPORTED, None
    if status != 200:
        return NO_ANSWER, None
    return 'ok', body['license']


VERSION_PATH = '/api/v2/_version'


def check_license(cfg: ServerConfig, key: Optional[str] = None) -> List[str]:
    """raise when a configured licence is not in force; notes for what cannot be checked

    Without this, a licence the server cannot read or rejects leaves it on the free caps, which a
    customer would only discover at the 10 001st row of a table. Only no answer is retried.
    """
    if not cfg.license_file and not cfg.license_key:
        return []
    deadline = time.monotonic() + LICENSE_CHECK_TIMEOUT
    kind, lic = license_state(cfg, key)
    while kind == NO_ANSWER and time.monotonic() < deadline:
        time.sleep(1.0)
        kind, lic = license_state(cfg, key)
    if kind == NO_ANSWER:
        raise LocalServerError(
            f"Aito did not answer {cfg.url}{VERSION_PATH} within {LICENSE_CHECK_TIMEOUT:.0f}s, so whether "
            f"its licence is in force is unknown. See `aito logs`, then `aito status`.")
    if kind == REFUSED:
        raise LocalServerError(
            f"Aito refused the stored read key on {VERSION_PATH}, so whether its licence is in force is "
            f"unknown. `aito keys --rotate` issues new keys.")
    if kind == NOT_REPORTED:
        return ["this engine does not report its licence state; `aito upgrade` moves to one that does"]
    if lic.get('state') not in LICENSED_STATES:
        raise LocalServerError(
            f"Aito is up but its licence is not in force: state {lic.get('state')!r}, reason "
            f"{lic.get('reason')!r}. "
            + ("The server validates the online licence key itself (it needs outbound HTTPS to its validator); "
               "give another with `aito start --license-key -`" if cfg.license_key else
               f"Give another with `aito start --license-file FILE` (or check the one stored at {cfg.license_file})")
            + ", or run on the free caps with `aito start --no-license`.")
    return []


def _emulation_note(image: str) -> Optional[str]:
    """a warning when the image is for another CPU than the Docker host (Apple Silicon, arm64 Linux)"""
    host = _docker('version', '--format', '{{.Server.Arch}}', check=False).stdout.strip()
    img = _docker('image', 'inspect', '--format', '{{.Architecture}}', image, check=False).stdout.strip()
    if not host or not img or host == img or '<no value>' in (host + img):
        return None
    return (f"this image is {img}-only and this Docker host is {host}, so Docker has to emulate it: slower, and "
            f"the first start can take a few minutes (a host without {img} emulation fails with 'exec format "
            f"error'). A native {host} image comes with the multi-arch release.")


def _image_id(image: str) -> str:
    res = _docker('image', 'inspect', '--format', '{{.Id}}', image, check=False)
    return res.stdout.strip().replace('sha256:', '')


def _image_present(image: str) -> bool:
    return _docker('image', 'inspect', image, check=False).returncode == 0


def _pull(image: str, log) -> None:
    log(f"Pulling {image.split('@')[0]} (first run only) ...")
    _docker('pull', image, capture=False)


def _ensure_image(image: str, log) -> None:
    """the image locally, as the Docker host's own CPU variant when the image has one

    A copy pulled for another CPU (``docker pull --platform`` on this machine, or a
    single-arch build of the same tag) shadows a multi-arch image: Docker runs what it
    has, and an arm64 copy on an amd64 host fails with 'exec format error'. So when the
    local copy is for another CPU, fetch the host's variant. Docker's classic image store
    maps a digest to one local image and refuses to re-pull it ("cannot overwrite
    digest"), so the stale reference is removed first; ``docker image rm`` refuses while
    a container uses it, and then nothing changes. A single-arch image has no variant for
    this host: that pull fails, the image is pulled back as it was, and the start goes on
    under emulation, which the start note explains.
    """
    if not _image_present(image):
        _pull(image, log)
        return
    host = _docker('version', '--format', '{{.Server.Arch}}', check=False).stdout.strip()
    local = _docker('image', 'inspect', '--format', '{{.Architecture}}', image, check=False).stdout.strip()
    if not host or not local or host == local or '<no value>' in host + local:
        return
    if _docker('image', 'rm', image, check=False).returncode != 0:
        return   # a container still uses this copy: leave it, emulation note applies
    log(f"The local copy of {image.split('@')[0]} was for {local}; pulling the {host} variant ...")
    if _docker('pull', '--platform', f'linux/{host}', image, check=False).returncode != 0:
        _pull(image, log)


def status(cfg: ServerConfig) -> Dict:
    info = _inspect(cfg.container)
    p = profiles.load_profile(cfg.profile) or {}
    return {
        'container': ('missing' if info is None else info['State'].get('Status', 'unknown')),
        'image': (info or {}).get('Config', {}).get('Image', cfg.image),
        'version_http': _get(f'{cfg.url}/version'),
        'key_accepted': _get(f'{cfg.url}/api/v2/schema', p.get('api_key')) == 200 if p.get('api_key') else None,
        'license': license_state(cfg),
        'config': cfg,
        'active': profiles.active_profile_name() == cfg.profile,
    }


def logs(cfg: ServerConfig, follow: bool = False, tail: int = 200) -> int:
    args = ['logs', '--tail', str(tail)] + (['-f'] if follow else []) + [cfg.container]
    return _docker(*args, check=False, capture=False).returncode


def stop(cfg: ServerConfig) -> bool:
    """stop the container; the volume, and so the data and keys, stay"""
    info = _inspect(cfg.container)
    if info is None or not info['State'].get('Running'):
        return False
    if not _is_managed(info):
        raise LocalServerError(f"'{cfg.container}' was not started by `aito start`; not stopping it")
    owner = (info.get('Config', {}).get('Labels') or {}).get(PROFILE_LABEL)
    if owner and owner != cfg.profile:
        raise LocalServerError(f"'{cfg.container}' belongs to profile '{owner}'; use `aito stop --profile {owner}`")
    _docker('stop', cfg.container)
    return True


def rotate_keys(cfg: ServerConfig) -> Dict:
    """new keys: recreate the container with them and store them; the data stays

    The container is recreated to take the new keys, so a stopped server runs again
    afterwards; `was_running` lets the caller say so.
    """
    check_docker()
    info = _inspect(cfg.container)
    was_running = bool(info and info['State'].get('Running'))
    keys = _new_keys()
    _remove_managed(cfg.container, cfg.profile)
    _run_container(cfg, keys)
    profiles.save_profile(cfg.profile, keys)
    wait_healthy(cfg.url, keys['api_key'], container=cfg.container)
    check_license(cfg, keys['read_only_api_key'])
    return {'keys': keys, 'was_running': was_running}


def upgrade(cfg: ServerConfig, image: str = PINNED_IMAGE, log=say) -> Dict:
    """move the container to `image` (default: the one this SDK version pins), same keys and data"""
    check_docker()
    keys = stored_keys(cfg.profile)
    before = cfg.image
    cfg.image = image
    _ensure_image(image, log)
    _remove_managed(cfg.container, cfg.profile)
    _run_container(cfg, keys)
    profiles.save_profile(cfg.profile, {'image': image})
    wait_healthy(cfg.url, keys['api_key'], container=cfg.container)
    check_license(cfg, keys['read_only_api_key'])
    return {'from': before, 'to': image}
