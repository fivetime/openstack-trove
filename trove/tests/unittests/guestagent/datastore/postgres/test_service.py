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

from unittest import mock

from trove.common import exception
from trove.guestagent.datastore.postgres import service
from trove.guestagent.strategies.replication import postgresql
from trove.tests.unittests import trove_testtools

statement = (
    "SELECT usename FROM pg_catalog.pg_user WHERE usesuper = true"
)
username = "postgres"
port = 5432
result = [(1, "one"), (2, 'two'), (3, 'three')]


class TestPostgresConnection(trove_testtools.TestCase):
    def setUp(self):
        super(TestPostgresConnection, self).setUp()

    # execute is expected to returns nothing
    @mock.patch(
        'trove.guestagent.datastore.postgres.service.PostgresConnection')
    def test_execute(self, mock_postgres_connection):
        postgres_connection = mock.MagicMock()
        postgres_connection.execute = mock.MagicMock(return_value=None)
        mock_postgres_connection.return_value = postgres_connection

        # assertion here
        connection = service.PostgresConnection(username, port=port)
        self.assertIsNone(connection.execute(statement),
                          'postgres_connection_execute does not returns None')

    # query is expected to returns result
    @mock.patch(
        'trove.guestagent.datastore.postgres.service.PostgresConnection')
    def test_query(self, mock_postgres_connection):
        postgres_connection = mock.MagicMock()
        postgres_connection.query = mock.MagicMock(return_value=result)
        mock_postgres_connection.return_value = postgres_connection

        # assertion here
        connection = service.PostgresConnection(username, port=port)
        self.assertEqual(result, connection.query(statement),
                         'postgres_connection_query does not returns expected')


# pg_controldata and pg_waldump of PostgreSQL 16.16: 100 connections when the
# backup was taken, 150 in the WAL after it.
RECOVERY_OUTPUT = '''\
wal_level setting:                    replica
wal_log_hints setting:                on
max_connections setting:              100
max_worker_processes setting:         8
max_wal_senders setting:              10
max_prepared_xacts setting:           7
max_locks_per_xact setting:           64
track_commit_timestamp setting:       off
rmgr: XLOG        len (rec/tot):     54/    54, tx:          0, \
lsn: 0/01504948, prev 0/015048D0, desc: PARAMETER_CHANGE \
max_connections=150 max_worker_processes=8 max_wal_senders=10 \
max_prepared_xacts=0 max_locks_per_xact=64 wal_level=replica \
wal_log_hints=on track_commit_timestamp=off'''.split('\n')


class TestSettingsForRecovery(trove_testtools.TestCase):
    def _settings(self, output, ret=True):
        app = service.PgSqlApp.__new__(service.PgSqlApp)
        app.docker_client = mock.Mock()
        app.datadir = '/var/lib/postgresql/data/pgdata'
        spec = {'image': 'postgres:16', 'volumes': {}, 'user': '1001:1001'}
        with mock.patch.object(app, 'container_spec', return_value=spec), \
                mock.patch.object(service.docker_util, 'run_container',
                                  return_value=(output, ret)), \
                mock.patch.object(service.docker_util, 'remove_container'):
            return app.settings_for_recovery('16')

    def test_the_highest_of_the_control_file_and_the_wal(self):
        self.assertEqual(
            {'max_connections': 150, 'max_worker_processes': 8,
             'max_wal_senders': 10, 'max_prepared_transactions': 7,
             'max_locks_per_transaction': 64},
            self._settings(RECOVERY_OUTPUT))

    def test_an_unreadable_control_file_is_an_error(self):
        self.assertRaises(exception.TroveError, self._settings,
                          ['pg_controldata: error'], False)


class TestReplicationUser(trove_testtools.TestCase):
    """A promoted replica has the replication user of its old primary, and
    not the file with its password: it makes the user again.
    """
    def test_the_user_is_dropped_and_made_again(self):
        adm = service.PgSqlAdmin.__new__(service.PgSqlAdmin)
        app = mock.Mock(adm=adm, datadir='/var/lib/postgresql/data/pgdata')
        strategy = postgresql.PostgresqlReplicationStreaming()
        with mock.patch.object(adm, 'user_exists', return_value=True), \
                mock.patch.object(adm, 'list_access', return_value=[]), \
                mock.patch.object(adm, 'psql') as psql, \
                mock.patch.object(postgresql.operating_system, 'exists',
                                  return_value=False), \
                mock.patch.object(strategy, '_create_replication_user',
                                  return_value='secret'):
            user = strategy._get_or_create_replication_user(app)
        self.assertEqual({'name': 'replicator', 'password': 'secret'}, user)
        psql.assert_called_once_with('DROP USER IF EXISTS "replicator"')
