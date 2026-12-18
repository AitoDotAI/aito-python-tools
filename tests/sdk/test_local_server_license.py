"""`aito start` for a customer install: a licence and memory, configured once and remembered

A test or paying customer needs two things a plain `aito start` cannot give: a licence (else
the free caps, 10k rows per table) and more memory than the image's 2g default. Both are given
once, stored in the profile like the image and ports, and reused by every later start,
restart, `aito upgrade` and `aito keys --rotate`. The licence is mounted read-only at the
image's secret path, /run/secrets/aito-license, never passed as an argument or printed.
"""

import io
import os
import stat
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from aito.local import cli, profiles, server
from tests.sdk.test_local_server import LocalServerCase

TOKEN = 'eyJhbGciOiJFZERTQSJ9.c2VjcmV0LWxpY2VuY2UtcGF5bG9hZA.c2lnbmF0dXJl'


class LicenceAndMemoryCase(LocalServerCase):
    def setUp(self):
        super().setUp()
        # the stored licence lives next to the credentials file, in this test's own directory
        p = mock.patch.object(server, 'LICENSE_DIR', profiles.CREDENTIALS_FILE.parent / 'licenses')
        p.start()
        self.addCleanup(p.stop)
        self.version = {'license': {'state': 'licensed', 'reason': 'valid until 2027-01-17', 'tier': 'trial',
                                    'limits': {'rowsPerTable': 0, 'rowsTotal': 0}}}
        self.version_calls = []
        p = mock.patch.object(server, '_get_json', lambda url, key=None: (self.version_calls.append((url, key)), (200, self.version))[1])
        p.start()
        self.addCleanup(p.stop)

    def last_run(self):
        return self.docker.runs[-1]


class TestTheLicenceIsStoredPrivately(LicenceAndMemoryCase):
    def test_a_token_is_stored_owner_only_and_named_in_the_profile(self):
        self.start(license_token=TOKEN)
        path = Path(profiles.load_profile('local')['license_file'])
        self.assertEqual(path.read_text().strip(), TOKEN)
        if os.name == 'posix':      # Windows keeps no owner/group/other mode bits (ACLs instead)
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            self.assertEqual(stat.S_IMODE(path.parent.stat().st_mode), 0o700)

    def test_the_token_itself_is_not_in_the_credentials_file(self):
        self.start(license_token=TOKEN)
        self.assertNotIn(TOKEN, profiles.CREDENTIALS_FILE.read_text())

    def test_a_licence_file_is_copied_so_moving_the_original_does_not_break_it(self):
        src = profiles.CREDENTIALS_FILE.parent / 'trial.license'
        src.write_text(TOKEN + '\n')
        self.start(license_file=str(src))
        src.unlink()
        stored = Path(profiles.load_profile('local')['license_file'])
        self.assertNotEqual(stored, src)
        self.assertEqual(stored.read_text().strip(), TOKEN)

    def test_a_missing_or_empty_licence_file_is_refused(self):
        empty = profiles.CREDENTIALS_FILE.parent / 'empty.license'
        empty.write_text('  \n')
        for path in (str(empty), str(empty) + '.nope'):
            with self.assertRaises(server.LocalServerError, msg=path):
                self.start(license_file=path)
        self.assertEqual(self.docker.runs, [], "a refused licence still started a server")

    def test_token_and_file_together_are_refused(self):
        with self.assertRaises(server.LocalServerError):
            server.ServerConfig.for_start('local', license_token=TOKEN, license_file='/x')


class TestConfiguredOnceAndRemembered(LicenceAndMemoryCase):
    def test_a_plain_rerun_keeps_the_licence_and_memory(self):
        self.start(license_token=TOKEN, memory='6g')
        self.docker.containers['aito']['State']['Running'] = False      # e.g. after `aito stop`
        self.start()
        cfg = self.last_run()[5]
        self.assertEqual((cfg.memory, bool(cfg.license_file)), ('6g', True))

    def test_a_rerun_with_the_same_settings_is_already_running(self):
        self.start(license_token=TOKEN, memory='6g')
        self.assertEqual(self.start()['state'], 'already running')
        self.assertEqual(len(self.docker.runs), 1)

    def test_new_memory_recreates_the_container(self):
        self.start(memory='4g')
        res = self.start(memory='8g')
        self.assertEqual(res['state'], 'started')
        self.assertEqual(self.last_run()[5].memory, '8g')

    def test_a_new_licence_recreates_the_container(self):
        # the engine reads the licence at startup, so a renewed token needs a new container
        self.start(license_token=TOKEN)
        res = self.start(license_token=TOKEN + 'renewed')
        self.assertEqual(res['state'], 'started')
        self.assertEqual(len(self.docker.runs), 2)

    def test_no_license_drops_it(self):
        self.start(license_token=TOKEN)
        stored = Path(profiles.load_profile('local')['license_file'])
        self.version = {'license': {'state': 'free', 'reason': 'no licence'}}
        self.start(no_license=True)
        self.assertIsNone(self.last_run()[5].license_file)
        self.assertFalse(profiles.load_profile('local').get('license_file'))
        self.assertFalse(stored.exists(), "the dropped licence stayed on disk")

    def test_upgrade_and_rotate_keep_the_licence_and_memory(self):
        self.start(license_token=TOKEN, memory='6g')
        with mock.patch.object(server, '_ensure_image', lambda image, log: None):
            server.upgrade(server.ServerConfig.from_profile('local'), image='ghcr.io/aitohq/aito:v9@sha256:9')
        self.assertEqual((self.last_run()[5].memory, bool(self.last_run()[5].license_file)), ('6g', True))
        server.rotate_keys(server.ServerConfig.from_profile('local'))
        self.assertEqual((self.last_run()[5].memory, bool(self.last_run()[5].license_file)), ('6g', True))

    def test_a_bad_memory_size_is_refused(self):
        for memory in ('6', 'lots', '0g', '6gb', '-1g'):
            with self.assertRaises(server.LocalServerError, msg=memory):
                server.ServerConfig.for_start('local', memory=memory)

    def test_a_profile_from_before_this_release_still_loads(self):
        # profiles written by aitoai <= 1.3.0 have no memory or licence fields
        self.start()
        p = profiles.load_profile('local')
        self.assertNotIn('memory', {k for k, v in p.items() if v})
        cfg = server.ServerConfig.from_profile('local')
        self.assertEqual((cfg.memory, cfg.license_file), (None, None))


class TestALicenceTheServerDoesNotAcceptIsLoud(LicenceAndMemoryCase):
    def test_a_configured_licence_reported_free_fails_the_start(self):
        # e.g. a container user that cannot read the mounted file: the server falls back to free caps,
        # which a customer would otherwise only discover at the 10 001st row
        self.version = {'license': {'state': 'free', 'reason': 'no AITO_LICENSE_KEY set'}}
        with self.assertRaises(server.LocalServerError) as ctx:
            self.start(license_token=TOKEN)
        self.assertIn('no AITO_LICENSE_KEY set', str(ctx.exception))
        self.assertNotIn(TOKEN, str(ctx.exception))

    def test_an_invalid_licence_names_the_reason(self):
        self.version = {'license': {'state': 'invalid', 'reason': 'the licence is not valid base64url'}}
        with self.assertRaises(server.LocalServerError) as ctx:
            self.start(license_token=TOKEN)
        self.assertIn('not valid base64url', str(ctx.exception))


class TestTheContainerGetsThem(LicenceAndMemoryCase):
    """the real `docker create` arguments (the other cases fake the run itself); the licence copy is
    TestTheLicenceIsCopiedInNotMounted"""

    #: captured at import, before LocalServerCase patches _run_container with the fake
    REAL_RUN = staticmethod(server._run_container)

    def run_args(self, cfg):
        seen = {}

        def docker(*args, check=True, capture=True, input=None):
            if args[0] == 'create':
                seen['args'] = args
                seen['env'] = Path(args[args.index('--env-file') + 1]).read_text()
            return mock.Mock(returncode=0, stdout='', stderr='')

        with mock.patch.object(server, '_docker', docker):
            self.REAL_RUN(cfg, {'api_key': 'rw', 'read_only_api_key': 'ro'})
        return seen

    def test_memory_goes_in_as_jvm_xmx(self):
        seen = self.run_args(server.ServerConfig(memory='6g'))
        self.assertIn('JVM_XMX=6g\n', seen['env'])

    def test_without_them_the_run_is_as_before(self):
        seen = self.run_args(server.ServerConfig())
        self.assertNotIn('JVM_XMX', seen['env'])
        self.assertFalse([a for a in seen['args'] if 'aito-license' in a])


class TestStatusShowsTheLicence(LicenceAndMemoryCase):
    def status_output(self):
        out = io.StringIO()
        with redirect_stdout(out), mock.patch.object(server, '_get', lambda url, key=None, timeout=3.0: 200):
            rc = cli.main(['status'])
        return rc, out.getvalue()

    def test_status_prints_state_reason_and_memory_never_the_token(self):
        self.start(license_token=TOKEN, memory='6g')
        rc, out = self.status_output()
        self.assertEqual(rc, 0, out)
        self.assertIn('licensed', out)
        self.assertIn('valid until 2027-01-17', out)
        self.assertIn('6g', out)
        self.assertNotIn(TOKEN, out)

    def test_status_names_the_free_caps(self):
        self.start()
        self.version = {'license': {'state': 'free', 'reason': 'no licence',
                                    'limits': {'rowsPerTable': 10000, 'rowsTotal': 0}}}
        rc, out = self.status_output()
        self.assertIn('free', out)
        self.assertIn('10000 rows per table', out)
        self.assertIn('2g (image default)', out)

    def test_a_configured_licence_the_server_reports_free_is_not_up(self):
        self.start(license_token=TOKEN)
        self.version = {'license': {'state': 'free', 'reason': 'no AITO_LICENSE_KEY set'}}
        rc, out = self.status_output()
        self.assertEqual(rc, 1, out)

    def test_an_engine_that_reports_no_licence_block_says_so(self):
        self.start()
        self.version = {}
        rc, out = self.status_output()
        self.assertEqual(rc, 0, out)
        self.assertIn('not reported', out)


class TestTheTokenFromStdin(LicenceAndMemoryCase):
    def test_license_token_dash_reads_stdin_and_never_echoes_it(self):
        out = io.StringIO()
        with redirect_stdout(out), mock.patch('sys.stdin', io.StringIO(TOKEN + '\n')):
            rc = cli.main(['start', '--license-token', '-'])
        self.assertEqual(rc, 0, out.getvalue())
        self.assertEqual(Path(profiles.load_profile('local')['license_file']).read_text().strip(), TOKEN)
        self.assertNotIn(TOKEN, out.getvalue())


# ---- #114 review (CPO, 18.12.2026) -------------------------------------------------------------

import tarfile  # noqa: E402


def _docker_recorder(fail_cp=False):
    calls = []

    def docker(*args, check=True, capture=True, input=None):
        calls.append({'args': args, 'input': input,
                      'env': (Path(args[args.index('--env-file') + 1]).read_text() if '--env-file' in args else None)})
        bad = fail_cp and args[0] == 'cp'
        return mock.Mock(returncode=1 if bad else 0, stdout='', stderr='no such directory' if bad else '')
    return calls, docker


class TestTheLicenceIsCopiedInNotMounted(LicenceAndMemoryCase):
    """a bind mount of a 0600 file is unreadable to the image's uid 1000 on a Linux host whose user
    is another uid (and under rootless Docker/Podman); a copy owned 1000:1000 works everywhere"""
    REAL_RUN = staticmethod(server._run_container)

    def run_real(self, cfg, fail_cp=False):
        calls, docker = _docker_recorder(fail_cp)
        with mock.patch.object(server, '_docker', docker):
            self.REAL_RUN(cfg, {'api_key': 'rw', 'read_only_api_key': 'ro'})
        return calls

    def test_create_then_copy_a_1000_owned_0400_licence_then_start(self):
        lic = server.store_license('local', token=TOKEN)
        calls = self.run_real(server.ServerConfig(license_file=lic))
        verbs = [c['args'][0] for c in calls]
        self.assertEqual(verbs, ['create', 'cp', 'start'])
        create, cp = calls[0]['args'], calls[1]
        self.assertFalse([a for a in create if 'aito-license' in a], "the licence is still bind-mounted")
        self.assertIn(f'{server.LICENSE_LABEL}={server._license_digest(lic)}', create)
        self.assertEqual(cp['args'], ('cp', '-a', '-', 'aito:/run/'))
        with tarfile.open(fileobj=__import__('io').BytesIO(cp['input'])) as tar:
            entry = tar.getmember('secrets/aito-license')
            self.assertEqual((entry.uid, entry.gid, entry.mode), (1000, 1000, 0o400))
            self.assertEqual(tar.extractfile(entry).read().decode().strip(), TOKEN)
        self.assertNotIn(TOKEN, ' '.join(a for c in calls for a in c['args']) + (calls[0]['env'] or ''))

    def test_the_copy_does_not_depend_on_who_owns_the_host_file(self):
        # the stored file is 0600 and owned by whoever ran `aito start` (uid 1001 on a CI runner,
        # 0 under sudo); the container gets its own 1000-owned copy either way
        lic = server.store_license('local', token=TOKEN)
        # create=True: Windows has no os.getuid; the copy must not consult it on any platform
        with mock.patch.object(os, 'getuid', lambda: 1001, create=True), \
                mock.patch.object(os, 'getgid', lambda: 1001, create=True):
            calls = self.run_real(server.ServerConfig(license_file=lic))
        with tarfile.open(fileobj=__import__('io').BytesIO(calls[1]['input'])) as tar:
            self.assertEqual(tar.getmember('secrets/aito-license').uid, 1000)

    def test_a_failed_copy_removes_the_container_and_says_so(self):
        # a created container without its licence must not be left for the next start to adopt
        lic = server.store_license('local', token=TOKEN)
        calls, docker = _docker_recorder(fail_cp=True)
        with mock.patch.object(server, '_docker', docker):
            with self.assertRaises(server.LocalServerError) as ctx:
                self.REAL_RUN(server.ServerConfig(license_file=lic), {'api_key': 'rw', 'read_only_api_key': 'ro'})
        self.assertIn('licence', str(ctx.exception))
        self.assertEqual([c['args'][:3] for c in calls if c['args'][0] in ('rm', 'start')], [('rm', '-f', 'aito')])

    def test_without_a_licence_there_is_no_copy(self):
        calls = self.run_real(server.ServerConfig())
        self.assertEqual([c['args'][0] for c in calls], ['create', 'start'])


class TestTheTokenStaysOutOfHistory(LicenceAndMemoryCase):
    def test_a_literal_token_warns_on_stderr(self):
        err = io.StringIO()
        with redirect_stdout(io.StringIO()), mock.patch('sys.stderr', err):
            rc = cli.main(['start', '--license-token', TOKEN])
        self.assertEqual(rc, 0)
        self.assertIn('--license-token -', err.getvalue())
        self.assertNotIn(TOKEN, err.getvalue())

    def test_dash_on_a_terminal_asks_without_echo(self):
        tty = io.StringIO()
        tty.isatty = lambda: True
        with redirect_stdout(io.StringIO()), mock.patch('sys.stdin', tty), \
                mock.patch('getpass.getpass', return_value=TOKEN) as ask:
            rc = cli.main(['start', '--license-token', '-'])
        self.assertEqual(rc, 0)
        ask.assert_called_once()
        self.assertEqual(Path(profiles.load_profile('local')['license_file']).read_text().strip(), TOKEN)


class TestAProfileWrittenBy130(LicenceAndMemoryCase):
    """a credentials file exactly as aitoai 1.3.0 wrote it: no memory or licence fields"""
    PROFILE_130 = (
        "[local]\n"
        "instance_url = http://127.0.0.1:9005\n"
        "api_key = 0123456789abcdef0123456789abcdef0123456789abcdef\n"
        "read_only_api_key = fedcba9876543210fedcba9876543210fedcba9876543210\n"
        "container = aito\n"
        "volume = aito-state\n"
        "image = ghcr.io/aitohq/aito:v2.11.2@sha256:" + "a" * 64 + "\n"
        "port = 9005\n"
        "sql_port = 5432\n")

    def setUp(self):
        super().setUp()
        profiles.CREDENTIALS_FILE.parent.mkdir(parents=True, exist_ok=True)
        profiles.CREDENTIALS_FILE.write_text(self.PROFILE_130)

    def test_status_upgrade_and_rotate_load_it(self):
        cfg = server.ServerConfig.from_profile('local')
        self.assertEqual((cfg.memory, cfg.license_file, cfg.port), (None, None, 9005))

    def test_a_plain_start_keeps_its_keys_and_runs_without_a_licence(self):
        res = self.start()
        self.assertEqual(res['keys']['api_key'], '0123456789abcdef0123456789abcdef0123456789abcdef')
        self.assertIsNone(self.last_run()[5].license_file)

    def test_a_licence_can_be_added_to_it(self):
        self.start(license_token=TOKEN, memory='4g')
        cfg = server.ServerConfig.from_profile('local')
        self.assertEqual((cfg.memory, bool(cfg.license_file)), ('4g', True))


class TestMemoryWithinWhatDockerHas(LicenceAndMemoryCase):
    def test_below_the_floor_is_refused(self):
        for memory in ('512m', '1023m'):
            with self.assertRaises(server.LocalServerError, msg=memory):
                server.ServerConfig.for_start('local', memory=memory)
        server.ServerConfig.for_start('local', memory='1g')

    def test_more_than_three_quarters_of_dockers_memory_is_refused(self):
        # under --restart unless-stopped, an OOM-killed JVM would restart forever
        with mock.patch.object(server, '_docker_memory', lambda: 8 * 1024 ** 3):
            with self.assertRaises(server.LocalServerError) as ctx:
                self.start(memory='7g')
            self.assertIn('6g', str(ctx.exception))
            self.assertEqual(self.docker.runs, [])
            self.start(memory='6g')

    def test_an_unknown_docker_memory_does_not_block(self):
        with mock.patch.object(server, '_docker_memory', lambda: None):
            self.start(memory='64g')


class TestTheLicenceCheckIsNotFooledByASlowServer(LicenceAndMemoryCase):
    def test_no_answer_is_retried_then_a_clear_failure(self):
        answers = iter([(0, None), (0, None), (200, self.version)])
        with mock.patch.object(server, '_get_json', lambda url, key=None: next(answers)), \
                mock.patch.object(server.time, 'sleep', lambda s: None):
            res = self.start(license_token=TOKEN)
        self.assertEqual(res['notes'], [])

    def test_a_server_that_never_answers_is_not_called_licence_unaware(self):
        clock = iter(range(0, 10_000, 5))
        with mock.patch.object(server, '_get_json', lambda url, key=None: (0, None)), \
                mock.patch.object(server.time, 'sleep', lambda s: None), \
                mock.patch.object(server.time, 'monotonic', lambda: next(clock)):
            with self.assertRaises(server.LocalServerError) as ctx:
                self.start(license_token=TOKEN)
        self.assertIn('did not answer', str(ctx.exception))
        self.assertNotIn('does not report', str(ctx.exception))


class TestADeletedStoredLicence(LicenceAndMemoryCase):
    def test_says_how_to_give_it_again(self):
        self.start(license_token=TOKEN)
        Path(profiles.load_profile('local')['license_file']).unlink()
        self.docker.containers['aito']['State']['Running'] = False
        with self.assertRaises(server.LocalServerError) as ctx:
            self.start()
        self.assertIn('--license-file', str(ctx.exception))


class TestNoPartialProfile(LicenceAndMemoryCase):
    def test_a_start_that_fails_before_running_writes_no_profile(self):
        def no_docker():
            raise server.LocalServerError('Docker is not installed')
        with mock.patch.object(server, 'check_docker', no_docker):
            with self.assertRaises(server.LocalServerError):
                self.start(license_token=TOKEN, memory='4g')
        self.assertIsNone(profiles.load_profile('local'))


class TestAnUnacceptedLicenceIsNeverReportedUp(LicenceAndMemoryCase):
    def test_the_cli_prints_no_up_message(self):
        self.version = {'license': {'state': 'invalid', 'reason': 'the licence is not valid base64url'}}
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), mock.patch('sys.stderr', err), \
                mock.patch('sys.stdin', io.StringIO(TOKEN + '\n')):
            rc = cli.main(['start', '--license-token', '-'])
        self.assertEqual(rc, 1)
        self.assertNotIn('Aito is', out.getvalue())
        self.assertIn('not valid base64url', err.getvalue())


class TestTheLicenceIsReadWhereTheEngineReportsIt(LicenceAndMemoryCase):
    """the public /version carries no licence block; only GET /api/v2/_version with a key does
    (aito-core LicenseInfo: "served only behind the read key"). Reading /version would make every
    configured licence look like an engine that reports none, and the loud check could never fire."""

    def test_start_and_status_ask_api_v2_version_with_the_stored_key(self):
        res = self.start(license_token=TOKEN)
        key = res['keys']['read_only_api_key']     # a read needs no write rights
        self.assertTrue(self.version_calls)
        self.assertEqual({(url.rsplit('9005', 1)[1], k) for url, k in self.version_calls},
                         {('/api/v2/_version', key)})
        self.version_calls.clear()
        with redirect_stdout(io.StringIO()), mock.patch.object(server, '_get', lambda url, key=None, timeout=3.0: 200):
            cli.main(['status'])
        self.assertEqual({(url.rsplit('9005', 1)[1], k) for url, k in self.version_calls},
                         {('/api/v2/_version', key)})


class TestEachVersionAnswerIsNamed(LicenceAndMemoryCase):
    """a refused key, an engine without /api/v2/_version and no answer are three causes, three messages"""

    def answer(self, status, body=None):
        return mock.patch.object(server, '_get_json', lambda url, key=None: (status, body))

    def test_a_refused_key_says_so_not_no_answer(self):
        with self.answer(401), mock.patch.object(server.time, 'sleep', lambda s: None):
            with self.assertRaises(server.LocalServerError) as ctx:
                self.start(license_token=TOKEN)
        self.assertIn('refused', str(ctx.exception))
        self.assertIn('aito keys --rotate', str(ctx.exception))
        self.assertNotIn('did not answer', str(ctx.exception))

    def test_an_engine_without_api_v2_version_is_a_note_not_a_failure(self):
        with self.answer(404):
            res = self.start(license_token=TOKEN)
        self.assertTrue([n for n in res['notes'] if 'does not report its licence state' in n], res['notes'])

    def test_no_answer_names_the_endpoint_it_asked(self):
        clock = iter(range(0, 10_000, 5))
        with self.answer(0), mock.patch.object(server.time, 'sleep', lambda s: None), \
                mock.patch.object(server.time, 'monotonic', lambda: next(clock)):
            with self.assertRaises(server.LocalServerError) as ctx:
                self.start(license_token=TOKEN)
        self.assertIn('/api/v2/_version', str(ctx.exception))
        self.assertNotIn('/version within', str(ctx.exception).replace('/api/v2/_version', ''))

    def test_status_tells_a_refused_key_from_a_silent_server(self):
        self.start()
        out = io.StringIO()
        with self.answer(403), redirect_stdout(out), \
                mock.patch.object(server, '_get', lambda url, key=None, timeout=3.0: 200):
            cli.main(['status'])
        self.assertIn('refused', out.getvalue().lower())
        self.assertNotIn('no answer', out.getvalue().split('licence', 1)[1])


# ---- an ONLINE licence key (ak_live_...), validated by the image against console.aito.ai ---------------------
# The engine reads it only from AITO_LICENSE_KEY (docker/free/validate-license.sh). A value in
# /run/secrets/aito-license is taken as an OFFLINE token, is authoritative, and an ak_ key there is 'invalid'
# (aito-core LicenseHolder.LicenseSources). So --license-key goes in through the env file, like the API keys.

ONLINE_KEY = 'ak_live_0123456789abcdef0123456789abcdef'


class TestAnOnlineLicenceKey(LicenceAndMemoryCase):
    def create_call(self, cfg):
        calls, docker = _docker_recorder()
        with mock.patch.object(server, '_docker', docker):
            TestTheLicenceIsCopiedInNotMounted.REAL_RUN(cfg, {'api_key': 'rw', 'read_only_api_key': 'ro'})
        return calls

    def test_the_key_goes_in_as_aito_license_key_never_in_argv_and_nothing_is_copied(self):
        calls = self.create_call(server.ServerConfig(license_key=ONLINE_KEY))
        self.assertEqual([c['args'][0] for c in calls], ['create', 'start'])
        self.assertIn(f'AITO_LICENSE_KEY={ONLINE_KEY}\n', calls[0]['env'])
        self.assertNotIn(ONLINE_KEY, ' '.join(a for c in calls for a in c['args']))

    def test_the_validator_url_goes_in_only_when_configured_never_from_the_shell(self):
        calls = self.create_call(server.ServerConfig(license_key=ONLINE_KEY, license_api='http://127.0.0.1:9'))
        self.assertIn('AITO_LICENSE_API=http://127.0.0.1:9\n', calls[0]['env'])
        # a variable in the user's shell must not reroute the key (CPO review of #114)
        with mock.patch.dict(os.environ, {'AITO_LICENSE_API': 'https://elsewhere.example'}):
            calls = self.create_call(server.ServerConfig(license_key=ONLINE_KEY))
        self.assertNotIn('AITO_LICENSE_API', calls[0]['env'])

    def test_it_is_remembered_and_a_changed_key_recreates_the_container(self):
        self.start(license_key=ONLINE_KEY)
        self.assertEqual(profiles.load_profile('local')['license_key'], ONLINE_KEY)
        self.assertEqual(self.start()['state'], 'already running')
        self.assertEqual(self.start(license_key=ONLINE_KEY + 'x')['state'], 'started')
        self.assertEqual(self.last_run()[5].license_key, ONLINE_KEY + 'x')

    def test_upgrade_and_rotate_keep_it(self):
        self.start(license_key=ONLINE_KEY)
        with mock.patch.object(server, '_ensure_image', lambda image, log: None):
            server.upgrade(server.ServerConfig.from_profile('local'), image='ghcr.io/aitohq/aito:v9@sha256:9')
        self.assertEqual(self.last_run()[5].license_key, ONLINE_KEY)
        server.rotate_keys(server.ServerConfig.from_profile('local'))
        self.assertEqual(self.last_run()[5].license_key, ONLINE_KEY)

    def test_no_license_drops_it(self):
        self.start(license_key=ONLINE_KEY)
        self.version = {'license': {'state': 'free', 'reason': 'no licence'}}
        self.start(no_license=True)
        self.assertIsNone(self.last_run()[5].license_key)
        self.assertFalse(profiles.load_profile('local').get('license_key'))

    def test_it_is_exclusive_with_a_licence_file_or_token(self):
        for other in ({'license_token': TOKEN}, {'license_file': '/x'}, {'no_license': True}):
            with self.assertRaises(server.LocalServerError, msg=other):
                server.ServerConfig.for_start('local', license_key=ONLINE_KEY, **other)

    def test_a_key_switches_off_a_stored_licence_file_and_back(self):
        self.start(license_token=TOKEN)
        stored = Path(profiles.load_profile('local')['license_file'])
        self.start(license_key=ONLINE_KEY)
        self.assertFalse(stored.exists(), "the licence file stayed on disk after --license-key")
        self.assertFalse(profiles.load_profile('local').get('license_file'))
        cfg = self.last_run()[5]
        self.assertEqual((cfg.license_key, cfg.license_file), (ONLINE_KEY, None))
        self.start(license_token=TOKEN)
        cfg = self.last_run()[5]
        self.assertEqual((cfg.license_key, bool(cfg.license_file)), (None, True))

    def test_an_online_key_given_as_a_token_or_file_is_refused_with_the_right_option(self):
        f = profiles.CREDENTIALS_FILE.parent / 'key.txt'
        f.write_text(ONLINE_KEY + '\n')
        for given in ({'license_token': ONLINE_KEY}, {'license_file': str(f)}):
            with self.assertRaises(server.LocalServerError, msg=given) as ctx:
                self.start(**given)
            self.assertIn('--license-key', str(ctx.exception))
            self.assertNotIn(ONLINE_KEY, str(ctx.exception))

    def test_a_key_the_validator_does_not_confirm_fails_the_start_with_its_reason(self):
        self.version = {'license': {'state': 'free', 'reason':
                                    'licence validator unreachable at http://127.0.0.1:9 and no usable cached validation'}}
        with self.assertRaises(server.LocalServerError) as ctx:
            self.start(license_key=ONLINE_KEY)
        self.assertIn('validator unreachable', str(ctx.exception))
        self.assertNotIn(ONLINE_KEY, str(ctx.exception))

    def test_dash_reads_it_from_stdin_and_a_literal_warns(self):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), mock.patch('sys.stderr', err), mock.patch('sys.stdin', io.StringIO(ONLINE_KEY + '\n')):
            self.assertEqual(cli.main(['start', '--license-key', '-']), 0)
        self.assertEqual(profiles.load_profile('local')['license_key'], ONLINE_KEY)
        self.assertNotIn(ONLINE_KEY, out.getvalue() + err.getvalue())
        err = io.StringIO()
        with redirect_stdout(io.StringIO()), mock.patch('sys.stderr', err):
            self.assertEqual(cli.main(['start', '--license-key', ONLINE_KEY + 'y']), 0)
        self.assertIn('--license-key -', err.getvalue())
        self.assertNotIn(ONLINE_KEY, err.getvalue())

    def test_status_says_an_online_key_is_configured_and_never_prints_it(self):
        self.start(license_key=ONLINE_KEY)
        out = io.StringIO()
        with redirect_stdout(out), mock.patch.object(server, '_get', lambda url, key=None, timeout=3.0: 200):
            rc = cli.main(['status'])
        self.assertEqual(rc, 0, out.getvalue())
        self.assertIn('online licence key', out.getvalue())
        self.assertNotIn(ONLINE_KEY, out.getvalue())
        self.assertNotIn(ONLINE_KEY[-6:], out.getvalue())


class TestTheValidatorUrlIsExplicit(LicenceAndMemoryCase):
    """--license-api reroutes where the server sends the licence key: an explicit, remembered, visible setting,
    https only (or loopback, for a test), never read from the user's shell"""

    def start_logged(self, **given):
        lines = []
        try:
            server.start(server.ServerConfig.for_start('local', **given), log=lines.append)
        except server.LocalServerError:
            pass
        return lines

    def test_a_non_default_validator_is_announced_before_the_start_even_one_that_fails(self):
        self.version = {'license': {'state': 'free', 'reason': 'licence validator unreachable at http://127.0.0.1:9'}}
        lines = self.start_logged(license_key=ONLINE_KEY, license_api='http://127.0.0.1:9')
        self.assertTrue([l for l in lines if 'http://127.0.0.1:9' in l], lines)

    def test_it_is_remembered_compared_and_kept_by_upgrade(self):
        self.start(license_key=ONLINE_KEY, license_api='https://proxy.example/aito')
        self.assertEqual(profiles.load_profile('local')['license_api'], 'https://proxy.example/aito')
        self.assertEqual(self.start()['state'], 'already running')
        self.assertEqual(self.start(license_api='https://other.example')['state'], 'started')
        with mock.patch.object(server, '_ensure_image', lambda image, log: None):
            server.upgrade(server.ServerConfig.from_profile('local'), image='ghcr.io/aitohq/aito:v9@sha256:9')
        self.assertEqual(self.last_run()[5].license_api, 'https://other.example')

    def test_plain_http_is_refused_except_on_loopback(self):
        for url in ('http://validator.example', 'ftp://x', 'console.aito.ai'):
            with self.assertRaises(server.LocalServerError, msg=url):
                server.ServerConfig.for_start('local', license_key=ONLINE_KEY, license_api=url)
        for url in ('http://127.0.0.1:9', 'http://localhost:8080', 'https://console.aito.ai'):
            server.ServerConfig.for_start('local', license_key=ONLINE_KEY, license_api=url)

    def test_the_default_or_no_validator_says_nothing(self):
        for given in ({}, {'license_api': 'https://console.aito.ai'}):
            lines = self.start_logged(license_key=ONLINE_KEY, **given)
            self.assertFalse([l for l in lines if 'validator' in l.lower()], (given, lines))


class TestAHandEditedProfileWithBothLicences(LicenceAndMemoryCase):
    def test_is_an_error_not_a_silent_choice(self):
        self.start(license_token=TOKEN)
        profiles.save_profile('local', {'license_key': ONLINE_KEY})
        with self.assertRaises(server.LocalServerError) as ctx:
            server.ServerConfig.from_profile('local')
        self.assertIn('both', str(ctx.exception))
        self.assertNotIn(ONLINE_KEY, str(ctx.exception))
