# Copyright 2021 Catalyst Cloud
#
#    Licensed under the Apache License, Version 2.0 (the "License");
#    you may not use this file except in compliance with the License.
#    You may obtain a copy of the License at
#
#        http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS,
#    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#    See the License for the specific language governing permissions and
#    limitations under the License.
import getpass
import os
import shutil
import tempfile
from unittest import mock

from trove.common import cfg
from trove.common import stream_codecs
from trove.guestagent.common import cluster_probe
from trove.guestagent.common import configuration
from trove.guestagent.common import operating_system
from trove.guestagent.datastore.postgres import manager
from trove.guestagent.datastore.postgres import service
from trove.instance import service_status
from trove.tests.unittests import trove_testtools


class TestPostgresManager(trove_testtools.TestCase):
    def setUp(self):
        super(TestPostgresManager, self).setUp()
        manager.PostgresManager._docker_client = mock.MagicMock()
        self.patch_datastore_manager('postgresql')
        # The manager starts the cluster probe; not its loop here.
        mock.patch.object(cluster_probe.ClusterProbe, 'start').start()
        self.addCleanup(mock.patch.stopall)
        self.pg_manager = manager.PostgresManager()
        self.pg_manager.status = mock.Mock(is_installed=True)
        m = mock.Mock()
        m.side_effect = lambda *a, **kw: m.call_count == 1
        self.first_call_true = m

    def test_clean_wal_archives_before_prepare(self):
        self.pg_manager.status.is_installed = False
        self.pg_manager.app.get_config_param = mock.Mock()

        self.pg_manager.clean_wal_archives(None)

        self.pg_manager.app.get_config_param.assert_not_called()

    @mock.patch('trove.guestagent.common.operating_system.remove')
    @mock.patch('os.listdir')
    @mock.patch('trove.guestagent.common.operating_system.exists')
    def test_clean_wal_archives(self, mock_exists, mock_listdir, mock_remove):
        mock_exists.return_value = True
        mock_listdir.return_value = [
            '0000000100000002000000D4',
            '00000001000000000000008D',
            '0000000100000000000000A7.00000028.backup',
            '0000000100000000000000A7',
            '0000000100000002000000E7'
        ]

        # prevent infinite recursive call
        self.pg_manager._check_wal_archive_size = self.first_call_true
        self.pg_manager.app.get_config_param = mock.Mock()
        self.pg_manager.app.get_config_param.return_value = ''
        self.pg_manager.clean_wal_archives(mock.ANY)
        self.assertEqual(1, mock_remove.call_count)

        archive_path = service.WAL_ARCHIVE_DIR
        expected_calls = [
            mock.call(
                path=os.path.join(archive_path, '00000001000000000000008D'),
                force=True, recursive=False,
                as_root=True),
        ]
        self.assertEqual(expected_calls, mock_remove.call_args_list)

    @mock.patch('trove.guestagent.common.operating_system.remove')
    @mock.patch('os.listdir')
    @mock.patch('trove.guestagent.common.operating_system.exists')
    def test_clean_wal_archives_no_backups(self, mock_exists,
                                           mock_listdir,
                                           mock_remove):
        mock_exists.return_value = True
        mock_listdir.return_value = [
            '0000000100000002000000D4',
            '00000001000000000000008D',
            '0000000100000000000000A7',
            '0000000100000002000000E7'
        ]

        # prevent infinite recursive call
        self.pg_manager._check_wal_archive_size = self.first_call_true
        self.pg_manager.app.get_config_param = mock.Mock()
        self.pg_manager.app.get_config_param.return_value = ''
        self.pg_manager.clean_wal_archives(mock.ANY)

        self.assertEqual(3, mock_remove.call_count)

        archive_path = service.WAL_ARCHIVE_DIR
        expected_calls = [
            mock.call(
                path=os.path.join(archive_path, '0000000100000002000000D4'),
                force=True, recursive=False,
                as_root=True),
            mock.call(
                path=os.path.join(archive_path, '0000000100000000000000A7'),
                force=True, recursive=False,
                as_root=True),
            mock.call(
                path=os.path.join(archive_path, '00000001000000000000008D'),
                force=True, recursive=False,
                as_root=True),
        ]
        self.assertEqual(expected_calls, mock_remove.call_args_list)

    @mock.patch.object(operating_system, 'get_dir_size')
    @mock.patch.object(operating_system, 'get_filesystem_size')
    def test_check_wal_archive_size_units(
        self, mock_get_filesystem_size, mock_get_dir_size
    ):
        """Test _check_wal_archive_size with various max_wal_size formats."""
        cases = [
            ('200', True),    # interpreted as MB
            ('200MB', True),
            ('200M', True),
            ('1G', False),
            ('2GB', False),
            ('2G', False),
            ('10G', False),
            ('2T', False),
        ]

        # fake archive dir size
        mock_get_dir_size.return_value = 5 * 1024**3  # 5GB

        # fake data dir size
        mock_get_filesystem_size.return_value = 100 * 1024**3  # 100GB

        self.pg_manager.app.get_config_param = mock.Mock()

        for val, expected_result in cases:
            with self.subTest(value=val):
                # Set fake max_wal_size in config
                self.pg_manager.app.get_config_param.return_value = val

                result = self.pg_manager._check_wal_archive_size(
                    '/fake/archive', '/fake/data'
                )

                # since archive size is 5GB, only <1GB max_wal_size config
                # should trigger True
                self.assertEqual(
                    expected_result, result,
                    ('For %s should be %s', val, expected_result))

    @mock.patch.object(operating_system, 'get_dir_size')
    @mock.patch.object(operating_system, 'get_filesystem_size')
    def test_check_wal_archive_bigger_than_half(
        self, mock_get_filesystem_size, mock_get_dir_size
    ):
        # fake archive dir size
        mock_get_dir_size.return_value = 600 * 1024**2  # 600MB

        # fake data dir size
        mock_get_filesystem_size.return_value = 1024**3  # 1GB

        self.pg_manager.app.get_config_param = mock.Mock()
        # Set fake max_wal_size in config
        self.pg_manager.app.get_config_param.return_value = '1G'

        # archive size is 600MB and data volume is 1GB, check should pass
        self.assertTrue(self.pg_manager._check_wal_archive_size(
            '/fake/archive', '/fake/data'
        ))

    def test_skip_archive_cleanup_on_disable_mark_present(self):
        self.pg_manager.app.get_config_param = mock.Mock()
        self.pg_manager.app.get_config_param.return_value = (
            "echo DISABLE_TROVE_WAL_CLEANUP > /dev/null")

        with mock.patch.object(cfg, 'get_configuration_property') as m:
            self.pg_manager.clean_wal_archives(mock.ANY)
            m.assert_not_called()

    def test_get_datastore_log_defs_owner_fallback(self):
        """The log file owner should fall back to the DEFAULT group value
        when 'database_service_uid' is not set in the datastore group.
        """
        self.pg_manager.app.get_data_dir = mock.Mock(
            return_value='/var/lib/postgresql/data')
        self.pg_manager.build_log_file_name = mock.Mock(
            return_value='/var/lib/postgresql/data/postgres-general.log')

        log_defs = self.pg_manager.get_datastore_log_defs()

        expected_owner = cfg.CONF.database_service_uid
        self.assertIsNotNone(expected_owner)
        self.pg_manager.build_log_file_name.assert_called_once_with(
            self.pg_manager.GUEST_LOG_DEFS_GENERAL_LABEL, expected_owner,
            group=expected_owner, datastore_dir='/var/lib/postgresql/data')
        general_def = log_defs[self.pg_manager.GUEST_LOG_DEFS_GENERAL_LABEL]
        self.assertEqual(
            expected_owner,
            general_def[self.pg_manager.GUEST_LOG_USER_LABEL])

    def test_upgrade_updates_guest_info(self):
        upgrade_info = {'datastore_version': '8.4.4'}
        self.pg_manager.app = mock.Mock()
        self.pg_manager.override_guest_info = mock.Mock()

        self.pg_manager.upgrade(None, upgrade_info)

        self.pg_manager.app.upgrade.assert_called_once_with(upgrade_info)
        self.pg_manager.override_guest_info.assert_called_once_with(
            datastore_version='8.4.4')

    def test_upgrade_does_not_update_guest_info_on_failure(self):
        upgrade_info = {'datastore_version': '8.4.4'}
        self.pg_manager.app = mock.Mock()
        self.pg_manager.app.upgrade.side_effect = RuntimeError
        self.pg_manager.override_guest_info = mock.Mock()

        self.assertRaises(
            RuntimeError,
            self.pg_manager.upgrade,
            None,
            upgrade_info)

        self.pg_manager.override_guest_info.assert_not_called()

    def test_a_wal_location_as_a_number(self):
        self.assertEqual(0x16 << 32 | 0xB374D848,
                         service.lsn_number('16/B374D848'))
        # PostgreSQL prints no leading zeros: as text '0/A000000' would
        # come after '0/9FFFFFF0'.
        self.assertLess(service.lsn_number('0/A000000'),
                        service.lsn_number('0/9FFFFFF0'))

    def test_the_last_txn_of_a_standby(self):
        app = self.pg_manager.app
        with mock.patch.object(app, 'is_replica', return_value=True), \
                mock.patch.object(app, 'get_last_wal_replay_lsn',
                                  return_value='0/9FFFFFF0'), \
                mock.patch.object(app, 'get_primary_host',
                                  return_value='10.0.0.1'):
            self.assertEqual(['10.0.0.1', 0x9FFFFFF0],
                             self.pg_manager.get_last_txn(None))

    def test_a_standby_waits_for_the_location_as_a_number(self):
        app = self.pg_manager.app
        replayed = iter(['0/A000000', '0/9FFFFFF0'])

        def poll(caught_up, **kwargs):
            while not caught_up():
                pass
        with mock.patch.object(app, 'is_replica', return_value=True), \
                mock.patch.object(app, 'get_last_wal_replay_lsn',
                                  side_effect=lambda: next(replayed)), \
                mock.patch.object(manager.utils, 'poll_until',
                                  side_effect=poll):
            self.pg_manager.wait_for_txn(None, '0/9FFFFFF0')
        # Not caught up at 0/A000000, which is before 0/9FFFFFF0.
        self.assertRaises(StopIteration, next, replayed)

    def _settings(self):
        self.pg_manager.app = mock.Mock()
        return self.pg_manager.app.configuration_manager

    def test_a_backup_is_recovered_with_the_members_wal_senders(self):
        # A cluster's backup comes from a member; with fewer wal senders
        # than the member had the recovery aborts.
        from trove.guestagent.datastore.postgres import cluster
        conf = self._settings()
        self.pg_manager.app.settings_for_recovery.return_value = {
            'max_wal_senders': 10}
        self.pg_manager._raise_settings_for_recovery()
        conf.apply_system_override.assert_called_once_with(
            {'max_wal_senders': cluster.MAX_WAL_SENDERS}, 'recovery')
        self.assertEqual(
            cluster.MAX_WAL_SENDERS,
            cluster.PostgresqlClusterAppMixin._cluster_settings(
                mock.Mock())['max_wal_senders'])

    def test_a_backup_is_recovered_with_the_settings_it_needs(self):
        # max_connections was 150 by a configuration group the restored
        # instance does not have.
        conf = self._settings()
        self.pg_manager.app.settings_for_recovery.return_value = {
            'max_connections': 150, 'max_wal_senders': 30}
        self.pg_manager._raise_settings_for_recovery('16')
        self.pg_manager.app.settings_for_recovery.assert_called_once_with(
            '16')
        conf.apply_system_override.assert_called_once_with(
            {'max_connections': 150, 'max_wal_senders': 30}, 'recovery')

    def test_a_backup_is_recovered_when_its_needs_are_not_known(self):
        conf = self._settings()
        self.pg_manager.app.settings_for_recovery.side_effect = Exception()
        self.pg_manager._raise_settings_for_recovery('16')
        conf.apply_system_override.assert_called_once_with(
            {'max_wal_senders': 20}, 'recovery')

    def test_its_own_settings_once_the_recovery_is_over(self):
        conf = self._settings()
        self.pg_manager.app.is_replica.return_value = False
        self.pg_manager._lower_settings_after_recovery()
        conf.remove_system_override.assert_called_once_with('recovery')
        self.pg_manager.app.restart.assert_called_once_with()

    def test_the_recovery_settings_stay_while_it_recovers(self):
        conf = self._settings()
        for answer in (mock.Mock(return_value=True),
                       mock.Mock(side_effect=Exception('starting up'))):
            self.pg_manager.app.is_replica = answer
            self.pg_manager._lower_settings_after_recovery()
        conf.remove_system_override.assert_not_called()
        self.pg_manager.app.restart.assert_not_called()


class TestPostgresLogs(trove_testtools.TestCase):
    """The 'general' and 'slow_query' logs of a server that writes one
    log, with the configuration files they are made of.
    """

    def setUp(self):
        super(TestPostgresLogs, self).setUp()
        manager.PostgresManager._docker_client = mock.MagicMock()
        self.patch_datastore_manager('postgresql')
        mock.patch.object(cluster_probe.ClusterProbe, 'start').start()
        self.addCleanup(mock.patch.stopall)
        self.pg_manager = manager.PostgresManager()
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)
        user = getpass.getuser()
        self.conf = configuration.ConfigurationManager(
            os.path.join(self.dir, 'postgresql.conf'), user, user,
            stream_codecs.KeyValueCodec(
                value_quoting=True,
                bool_case=stream_codecs.KeyValueCodec.BOOL_LOWER,
                big_ints=True),
            requires_root=False,
            override_strategy=configuration.ImportOverrideStrategy(
                os.path.join(self.dir, 'conf.d'), 'conf'))
        self.conf.reset_configuration({'max_connections': 100})
        self.pg_manager.app._configuration_manager = self.conf
        self.pg_manager.app.get_data_dir = mock.Mock(return_value=self.dir)
        self.pg_manager.build_log_file_name = mock.Mock(
            return_value=os.path.join(self.dir, 'postgresql-general.log'))
        self.pg_manager.status.set_status = mock.Mock()

    def _set(self, name, enable):
        self.assertTrue(
            self.pg_manager.guest_log_enable(None, name, not enable))

    def _get(self, key):
        return self.conf.get_value(key)

    def test_both_logs_are_the_servers_one_file(self):
        defs = self.pg_manager.get_datastore_log_defs()
        self.assertEqual(['general', 'slow_query'], sorted(defs))
        self.assertEqual(defs['general']['file'], defs['slow_query']['file'])

    def test_slow_query_has_the_statements_over_the_time(self):
        self._set('slow_query', True)
        self.assertIs(True, self._get('logging_collector'))
        self.assertEqual('1000', self._get('log_min_duration_statement'))
        self.assertEqual('postgresql-general.log', self._get('log_filename'))
        self.assertEqual('%m [%p] %q%u@%d ', self._get('log_line_prefix'))
        # Not every statement, nor its plan.
        self.assertIsNone(self._get('log_statement'))
        self.assertIsNone(self._get('debug_print_plan'))
        self.assertTrue(self.pg_manager.is_log_enabled('slow_query'))
        self.assertFalse(self.pg_manager.is_log_enabled('general'))

    def test_slow_query_time_is_an_option(self):
        cfg.CONF.set_override('guest_log_slow_query_time', 250,
                              group='postgresql')
        self.addCleanup(cfg.CONF.clear_override,
                        'guest_log_slow_query_time', group='postgresql')
        self._set('slow_query', True)
        self.assertEqual('250', self._get('log_min_duration_statement'))

    def test_a_configuration_group_has_the_last_word(self):
        self._set('slow_query', True)
        self.conf.apply_user_override({'log_min_duration_statement': 50})
        self.assertEqual('50', self._get('log_min_duration_statement'))

    def test_disabling_one_log_leaves_the_other(self):
        self._set('slow_query', True)
        self._set('general', True)
        self.assertEqual('all', self._get('log_statement'))
        self._set('general', False)
        self.assertIs(True, self._get('logging_collector'))
        self.assertIsNone(self._get('log_statement'))
        self.assertEqual('1000', self._get('log_min_duration_statement'))
        self.assertTrue(self.pg_manager.is_log_enabled('slow_query'))
        self.assertFalse(self.pg_manager.is_log_enabled('general'))

        self._set('general', True)
        self._set('slow_query', False)
        self.assertIs(True, self._get('logging_collector'))
        self.assertEqual('all', self._get('log_statement'))
        self.assertEqual('0', self._get('log_min_duration_statement'))

    def test_with_both_disabled_the_server_collects_nothing(self):
        self._set('slow_query', True)
        self._set('general', True)
        self._set('slow_query', False)
        self._set('general', False)
        for key in ('logging_collector', 'log_statement', 'log_filename',
                    'log_min_duration_statement', 'log_line_prefix'):
            self.assertIsNone(self._get(key), key)
        self.assertEqual('100', self._get('max_connections'))

    def test_what_an_older_agent_left_of_a_disabled_log_goes(self):
        # An agent before this one disabled 'general' by turning the
        # collector off.
        self.conf.apply_system_override(
            {'logging_collector': False}, 'disable_general_log',
            pre_user=True)
        self._set('slow_query', True)
        self.assertIs(True, self._get('logging_collector'))
        self._set('general', True)
        self._set('general', False)
        self.assertFalse(self.conf.has_system_override('disable_general_log'))
        self.assertIs(True, self._get('logging_collector'))

    def test_a_restart_is_asked_for(self):
        self._set('slow_query', True)
        self.pg_manager.status.set_status.assert_called_once_with(
            service_status.ServiceStatuses.RESTART_REQUIRED)


class TestPostgresStatStatements(trove_testtools.TestCase):

    def setUp(self):
        super(TestPostgresStatStatements, self).setUp()
        manager.PostgresManager._docker_client = mock.MagicMock()
        self.patch_datastore_manager('postgresql')
        mock.patch.object(cluster_probe.ClusterProbe, 'start').start()
        mock.patch.object(manager.PostgresManager,
                          '_apply_access_rules').start()
        mock.patch.object(manager.operating_system,
                          'ensure_directory').start()
        self.connection = mock.patch.object(
            service, 'PostgresConnection').start()
        self.addCleanup(mock.patch.stopall)
        self.pg_manager = manager.PostgresManager()
        self.connection.reset_mock()
        self.pg_manager.app = mock.Mock()
        self.overrides = self.pg_manager.app.configuration_manager \
            .apply_system_override

    def _prepare(self, backup_info=None, snapshot=None):
        with mock.patch.object(self.pg_manager, 'perform_restore'), \
                mock.patch.object(self.pg_manager, 'attach_replica'), \
                mock.patch.object(manager.operating_system,
                                  'execute_shell_cmd'), \
                mock.patch.object(manager.operating_system, 'chown'):
            self.pg_manager.do_prepare(
                'ctx', [], [], 512, [], None, None, backup_info, None, None,
                None, None, snapshot)

    def _preloaded(self):
        return mock.call({'shared_preload_libraries': 'pg_stat_statements'},
                         'stat_statements', pre_user=True) \
            in self.overrides.call_args_list

    def test_not_unless_asked_for(self):
        self._prepare()
        self.assertFalse(self._preloaded())
        self.connection.assert_not_called()

    def test_a_new_instance_preloads_it_and_has_the_extension(self):
        self.patch_conf_property('stat_statements', True,
                                 section='postgresql')
        self._prepare()
        self.assertTrue(self._preloaded())
        self.assertEqual(
            [mock.call('postgres', database='template1'),
             mock.call('postgres', database='postgres')],
            self.connection.call_args_list)
        self.assertEqual(
            [mock.call('CREATE EXTENSION IF NOT EXISTS pg_stat_statements')]
            * 2, self.connection.return_value.execute.call_args_list)
        # Loaded before the server starts.
        started = self.pg_manager.app.method_calls.index(
            mock.call.start_db(ds_version=None, command=mock.ANY))
        preload = self.pg_manager.app.method_calls.index(
            mock.call.configuration_manager.apply_system_override(
                {'shared_preload_libraries': 'pg_stat_statements'},
                'stat_statements', pre_user=True))
        self.assertLess(preload, started)

    def test_a_restored_instance_or_a_replica_has_what_its_data_has(self):
        self.patch_conf_property('stat_statements', True,
                                 section='postgresql')
        self._prepare(backup_info={'id': 'b1', 'storage_driver': 'swift'})
        self.assertTrue(self._preloaded())
        self.connection.assert_not_called()
        self._prepare(snapshot={'config': {}})
        self.connection.assert_not_called()

    def test_an_instance_is_made_without_the_extension_when_it_fails(self):
        self.patch_conf_property('stat_statements', True,
                                 section='postgresql')
        self.connection.return_value.execute.side_effect = Exception('no')
        self._prepare()
        self.assertEqual(2, self.connection.return_value.execute.call_count)
