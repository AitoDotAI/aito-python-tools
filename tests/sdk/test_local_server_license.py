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
        p = mock.patch.object(server, '_get_json', lambda url: self.version)
        p.start()
        self.addCleanup(p.stop)

    def last_run(self):
        return self.docker.runs[-1]


class TestTheLicenceIsStoredPrivately(LicenceAndMemoryCase):
    def test_a_token_is_stored_owner_only_and_named_in_the_profile(self):
        self.start(license_token=TOKEN)
        path = Path(profiles.load_profile('local')['license_file'])
        self.assertEqual(path.read_text().strip(), TOKEN)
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
    """the real `docker run` arguments (the other cases fake the run itself)"""

    #: captured at import, before LocalServerCase patches _run_container with the fake
    REAL_RUN = staticmethod(server._run_container)

    def run_args(self, cfg):
        seen = {}

        def docker(*args, check=True, capture=True):
            if args[0] == 'run':
                seen['args'] = args
                seen['env'] = Path(args[args.index('--env-file') + 1]).read_text()
            return mock.Mock(returncode=0, stdout='', stderr='')

        with mock.patch.object(server, '_docker', docker):
            self.REAL_RUN(cfg, {'api_key': 'rw', 'read_only_api_key': 'ro'})
        return seen

    def test_the_licence_is_mounted_read_only_at_the_secret_path(self):
        lic = server.store_license('local', token=TOKEN)
        seen = self.run_args(server.ServerConfig(license_file=lic))
        self.assertIn(f'{lic}:/run/secrets/aito-license:ro', seen['args'])
        self.assertNotIn(TOKEN, ' '.join(seen['args']) + seen['env'])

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
