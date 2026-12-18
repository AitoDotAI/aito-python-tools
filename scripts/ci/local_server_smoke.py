#!/usr/bin/env python3
"""The `aito start` path end to end, as a newcomer runs it, on whatever the CI runner has

    python scripts/ci/local_server_smoke.py                 # expect it to work
    python scripts/ci/local_server_smoke.py --expect-refusal "Linux containers"

aito start -> aito.Client() writes and predicts -> aito keys --rotate (the old key is
refused, the data stays, Client() follows) -> aito status -> aito stop. Each step is
timed. With --expect-refusal, `aito start` must fail cleanly: a non-zero exit, the given
phrase in its message, and no traceback. That covers hosts where Aito cannot run (Windows
containers), where the message is the product.

Uses its own config directory, so it never touches the runner user's profiles.
"""
import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request


#: A candidate engine image to test instead of the pin (the workflow's `image` input).
IMAGE = os.environ.get('AITO_SMOKE_IMAGE') or None


def aito(*args, check=True, stdin=None):
    if IMAGE and args and args[0] == 'start':
        args = (*args, '--image', IMAGE)
    exe = shutil.which('aito')
    assert exe, "the `aito` console script is not on PATH; was the package installed?"
    t = time.monotonic()
    res = subprocess.run([exe, *args], capture_output=True, text=True, input=stdin)
    print(f"$ aito {' '.join(args)}  ->  exit {res.returncode} in {time.monotonic() - t:.1f}s")
    for line in (res.stdout + res.stderr).splitlines():
        print(f"    {line}")
    if check and res.returncode != 0:
        dump_logs()
        sys.exit(f"FAIL: aito {' '.join(args)} exited {res.returncode}")
    return res


def dump_logs():
    exe = shutil.which('aito')
    if exe:
        subprocess.run([exe, 'logs', '--tail', '80'])


def status_of(url, key):
    req = urllib.request.Request(f'{url}/api/v2/schema', headers={'x-api-key': key})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


def licence_path():
    """`aito start --license-file` with the host file owned by the runner's user (uid 1001 on
    GitHub's runners, not the image's uid 1000) and 0600: the container must still read it.

    A bogus licence is enough: a server that READ the file reports it `invalid`, one that could
    not read it reports `free`. The start must fail with the server's reason, no traceback, and
    never print the licence; `--no-license` then runs it on the free caps again.
    """
    secret_dir = tempfile.mkdtemp(prefix='aito-ci-secret-')            # 0700
    path = os.path.join(secret_dir, 'aito-license')
    bogus = 'not-a-licence-' + os.urandom(6).hex()
    with open(os.open(path, os.O_WRONLY | os.O_CREAT, 0o600), 'w') as f:
        f.write(bogus + '\n')
    print(f"licence file owned by uid {os.stat(path).st_uid}, mode {oct(os.stat(path).st_mode & 0o777)}")
    res = aito('start', '--license-file', path, '--memory', '1g', check=False)
    out = res.stdout + res.stderr
    assert 'Traceback' not in out, "aito start crashed on a bad licence"
    assert bogus not in out, "aito start printed the licence"
    if 'does not report its licence state' in out:
        print("SKIP licence check: this engine does not report licence states")
    else:
        assert res.returncode == 1, f"a bogus licence was accepted (exit {res.returncode})"
        assert "state 'invalid'" in out, ("the server did not READ the licence (a file the container "
                                          "cannot read reports 'free'): " + out)
        print("licence: copied in and read by the container (state invalid, as a bogus one should be)")
    # An ONLINE key (ak_...) goes to the image as AITO_LICENSE_KEY and its validator decides. The validator is
    # pointed at a closed local port (--license-api), so no request leaves the runner for the live one: the
    # server must report the VALIDATOR's state ('free', validator unreachable), not 'invalid' (which is what an
    # ak_ key read as an offline file token gives), and the start must fail with that reason.
    bogus_key = 'ak_test_' + os.urandom(8).hex()
    res = aito('start', '--license-key', '-', '--license-api', 'http://127.0.0.1:9', check=False,
               stdin=bogus_key + '\n')
    out = res.stdout + res.stderr
    assert 'http://127.0.0.1:9' in out, "a non-default validator was not announced"
    assert 'Traceback' not in out, "aito start crashed on an online key"
    assert bogus_key not in out, "aito start printed the licence key"
    if 'does not report its licence state' in out:
        print("SKIP online-key check: this engine does not report licence states")
    else:
        assert res.returncode == 1, f"an unconfirmed online key was accepted (exit {res.returncode})"
        assert "state 'invalid'" not in out, "the key was read as an offline token, not validated online: " + out
        assert "state 'free'" in out and 'validator unreachable' in out, (
            "the validator's own state is missing: " + out)
        print("licence key: passed to the online validator (free, validator unreachable, as it should be)")
    res = aito('start', '--no-license')
    st = aito('status')
    assert 'memory     1g' in st.stdout, "--memory was not remembered"
    assert 'none configured' in st.stdout, "--no-license did not drop the licence"
    aito('stop')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--expect-refusal', metavar='PHRASE')
    a = ap.parse_args()
    os.environ['XDG_CONFIG_HOME'] = tempfile.mkdtemp(prefix='aito-ci-config-')
    for var in ('AITO_URL', 'AITO_INSTANCE_URL', 'AITO_API_KEY', 'AITO_PROFILE'):
        os.environ.pop(var, None)

    if a.expect_refusal:
        res = aito('start', check=False)
        out = res.stdout + res.stderr
        assert res.returncode != 0, "aito start succeeded where it was expected to refuse"
        assert 'Traceback' not in out, "aito start crashed instead of explaining"
        assert a.expect_refusal in out, f"the refusal does not mention {a.expect_refusal!r}"
        print(f"OK: aito start refused cleanly ({a.expect_refusal!r})")
        return

    t0 = time.monotonic()
    aito('start')
    import aito as sdk  # after start: Client() reads the profile it wrote
    client = sdk.Client()
    assert client.instance_url.startswith('http://127.0.0.1:'), client.instance_url
    client.create_collection('invoices', {
        'vendor': {'type': 'String'},
        'description': {'type': 'Text', 'analyzer': 'english'},
        'gl': {'type': 'String'}})
    client.upload_entries('invoices', [
        {'vendor': 'Canon', 'description': 'printer toner', 'gl': 'Office'},
        {'vendor': 'Canon', 'description': 'paper and toner', 'gl': 'Office'},
        {'vendor': 'Finnair', 'description': 'flight to Oulu', 'gl': 'Travel'}])
    first = client.predict(from_table='invoices', where={'vendor': 'Canon'}, predict='gl').first
    print(f"first prediction: {first.value} p={first.probability:.3f}, "
          f"{time.monotonic() - t0:.1f}s after `aito start` began")
    assert first.value == 'Office', first.value

    old_url, old_key = client.instance_url, client.api_key
    aito('keys', '--rotate')
    # a refused key is 403 on engines up to v2.11.1 and 401 from v2.11.2
    refused = status_of(old_url, old_key)
    assert refused in (401, 403), f"the old key still works after --rotate (HTTP {refused})"
    rotated = sdk.Client()
    assert rotated.api_key != old_key
    again = rotated.predict(from_table='invoices', where={'vendor': 'Canon'}, predict='gl').first
    assert again.value == 'Office', "the data did not survive --rotate"
    print("rotate: old key refused, new key works, data kept")

    aito('status')
    aito('start')                       # idempotent on a healthy server
    aito('stop')
    res = aito('status', check=False)
    assert res.returncode == 1, "status should report NOT READY after stop"
    for word in ('serve', 'run', 'up'):
        res = aito(word, check=False)
        assert res.returncode == 2 and 'aito start' in res.stderr, word
    licence_path()
    print(f"OK: the whole path in {time.monotonic() - t0:.1f}s")


if __name__ == '__main__':
    main()
