# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
# implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import unittest
from unittest import mock

from oslo_config import cfg

from backup.drivers import base
from backup.drivers import mariabackup
from backup.drivers import postgres
from backup.drivers import xtrabackup

CONF = cfg.CONF
CONF.backup_encryption_key = None
CONF.db_user = "db_user"
CONF.db_password = "db_password"
CONF.db_host = "db_host"

IMAGE = 'registry.example/library/mariadb:11.8'


class ToolImageTestCase(unittest.TestCase):
    """The tools of the datastore in containers of their own image."""

    def setUp(self):
        CONF.tool_image = IMAGE
        CONF.tool_volume = ['/var/lib/mysql:/var/lib/mysql:rw',
                            '/etc/mysql:/etc/mysql:ro']

    def tearDown(self):
        del CONF.tool_image
        del CONF.tool_volume

    def test_a_tool_runs_in_the_tool_image(self):
        runner = mariabackup.MariaBackup()

        self.assertEqual(
            ['docker', 'run', '--rm', '--network=host', '--user=0:0',
             '--entrypoint=mbstream', '--interactive',
             '--volume=/var/lib/mysql:/var/lib/mysql:rw',
             '--volume=/etc/mysql:/etc/mysql:ro',
             IMAGE, '-x', '-C', '/var/lib/mysql/data'],
            runner.restore_args(runner.restore_command))

    def test_the_backup_command_runs_in_the_tool_image(self):
        runner = mariabackup.MariaBackup()

        args = runner._backup_command()

        self.assertEqual('--entrypoint=mariadb-backup', args[5])
        self.assertNotIn('--interactive', args)
        self.assertEqual(['--backup', '--stream=xbstream'],
                         args[args.index(IMAGE) + 2:args.index(IMAGE) + 4])

    def test_tar_runs_here(self):
        runner = postgres.PgBasebackupIncremental(
            wal_archive_dir='/var/lib/postgresql/data/wal_archive')
        runner.command = 'tar -czf - -C /wal 000000010000000000000003'

        self.assertEqual(runner.command.split(), runner._backup_command())
        self.assertEqual(['tar', 'xzf', '-', '-C', '/data'],
                         runner.restore_args('tar xzf - -C /data'))

    def test_pg_basebackup_runs_in_the_tool_image(self):
        runner = postgres.PgBasebackup(
            wal_archive_dir='/var/lib/postgresql/data/wal_archive')

        self.assertIn('--entrypoint=pg_basebackup', runner._backup_command())

    @mock.patch.object(mariabackup.processutils, 'execute',
                       return_value=('', 'prepare: completed OK!'))
    def test_prepare_runs_in_the_tool_image(self, mock_execute):
        runner = mariabackup.MariaBackup()

        runner.post_restore()

        args = mock_execute.call_args[0]
        self.assertEqual('docker', args[0])
        self.assertIn('--entrypoint=mariadb-backup', args)
        self.assertIn('--prepare', args)

    @mock.patch.object(xtrabackup.processutils, 'execute',
                       return_value=('', 'xtrabackup version 8.4.0-8 based '
                                         'on MySQL server 8.4.0 Linux'))
    def test_the_xtrabackup_version_is_the_tool_image_one(self, mock_execute):
        runner = xtrabackup.XtraBackupIncremental(lsn='1234')

        self.assertFalse(runner.add_incremental_opts)
        self.assertIn('--entrypoint=xtrabackup', mock_execute.call_args[0])

    @mock.patch.object(base.os, 'killpg')
    def test_the_log_is_read_after_the_tool_exits(self, mock_killpg):
        runner = mariabackup.MariaBackup()
        runner.process = mock.Mock()
        runner._producer = mock.Mock()
        events = []
        runner._producer.wait.side_effect = (
            lambda timeout: events.append('wait'))
        runner.check_process = lambda: events.append('check') or True

        runner.__exit__(None, None, None)

        self.assertEqual(['wait', 'check'], events)


class WithoutToolImageTestCase(unittest.TestCase):
    """Without a tool image the tools run in the backup container."""

    def test_a_tool_runs_here(self):
        runner = mariabackup.MariaBackup()

        self.assertIsNone(base.tool_image())
        self.assertEqual(['mbstream', '-x', '-C', '/var/lib/mysql/data'],
                         runner.restore_args(runner.restore_command))

    def test_the_log_is_read_at_once(self):
        runner = mariabackup.MariaBackup()
        runner._producer = mock.Mock()
        runner.check_process = lambda: True

        runner.__exit__(None, None, None)

        runner._producer.wait.assert_not_called()


if __name__ == '__main__':
    unittest.main()
