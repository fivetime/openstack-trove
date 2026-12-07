# Licensed under the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License. You may obtain
# a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations
# under the License.

"""Backups of a cluster: the member a backup is taken on, and the API that
takes it there."""

import json
from unittest import mock

from trove.backup import service as backup_service
from trove.cluster import models as cluster_models
from trove.cluster.tasks import ClusterTasks
from trove.common import cluster_health
from trove.common import exception
from trove.common.strategies.cluster.experimental.common import api as \
    common_api
from trove.common.strategies.cluster.experimental.postgresql import api as \
    pg_api
from trove.instance.tasks import InstanceTasks
from trove.tests.unittests import trove_testtools


def _member(name, task=InstanceTasks.NONE):
    member = mock.Mock(spec=['id', 'task_status', 'name'])
    member.id = 'id-' + name
    member.task_status = task
    # Not Mock(name=...): that names the mock.
    member.name = name
    return member


def _cluster(clazz, members, status=cluster_health.HEALTHY, writers=(),
             out=(), task=ClusterTasks.NONE):
    cluster = clazz.__new__(clazz)
    cluster.db_info = mock.Mock(task_status=task)
    cluster._db_instances = members
    if status is None:
        cluster._health = None
    else:
        cluster._health = mock.Mock(status=status, detail=json.dumps(
            {'out': list(out), 'writers': list(writers)}))
    return cluster


class TestBackupMember(trove_testtools.TestCase):

    def setUp(self):
        super(TestBackupMember, self).setUp()
        self.a, self.b, self.c = (_member('m-a'), _member('m-b'),
                                  _member('m-c'))
        self.members = [self.c, self.a, self.b]

    def test_a_reader_spares_the_writer(self):
        cluster = _cluster(common_api.HomogeneousCluster, self.members,
                           writers=['m-a'])
        self.assertIs(self.b, cluster.backup_member())

    def test_the_writer_when_no_other_member_is_in(self):
        cluster = _cluster(common_api.HomogeneousCluster, self.members,
                           writers=['m-a'], out=['m-b', 'm-c'])
        self.assertIs(self.a, cluster.backup_member())

    def test_postgresql_on_its_primary(self):
        cluster = _cluster(pg_api.PostgresqlCluster, self.members,
                           writers=['m-c'])
        self.assertIs(self.c, cluster.backup_member())

    def test_postgresql_without_a_primary(self):
        cluster = _cluster(pg_api.PostgresqlCluster, self.members,
                           writers=[], status=cluster_health.DEGRADED)
        self.assertRaises(exception.BadRequest, cluster.backup_member)

    def test_not_on_a_member_out_or_busy(self):
        self.b.task_status = InstanceTasks.REBOOTING
        cluster = _cluster(common_api.HomogeneousCluster, self.members,
                           writers=['m-a'], out=['m-c'])
        self.assertIs(self.a, cluster.backup_member())

    def test_not_while_the_cluster_is_unknown_or_down(self):
        for status in (None, cluster_health.UNKNOWN, cluster_health.DOWN):
            cluster = _cluster(common_api.HomogeneousCluster, self.members,
                               status=status, writers=['m-a'])
            self.assertRaises(exception.BadRequest, cluster.backup_member)

    def test_not_while_the_cluster_has_a_task(self):
        cluster = _cluster(common_api.HomogeneousCluster, self.members,
                           writers=['m-a'],
                           task=ClusterTasks.GROWING_CLUSTER)
        self.assertRaises(exception.UnprocessableEntity,
                          cluster.backup_member)

    def test_an_increment_on_its_parents_member(self):
        cluster = _cluster(common_api.HomogeneousCluster, self.members,
                           writers=['m-a'])
        parent = mock.Mock(instance_id='id-m-c')
        self.assertIs(self.c, cluster.backup_member(parent))

    def test_no_increment_when_its_parents_member_cannot(self):
        parent = mock.Mock(instance_id='id-m-c')
        # Out, gone, and, for PostgreSQL, no longer the primary.
        for cluster in (
                _cluster(common_api.HomogeneousCluster, self.members,
                         writers=['m-a'], out=['m-c']),
                _cluster(common_api.HomogeneousCluster, [self.a, self.b],
                         writers=['m-a']),
                _cluster(pg_api.PostgresqlCluster, self.members,
                         writers=['m-a'])):
            self.assertRaises(exception.BadRequest, cluster.backup_member,
                              parent)

    def test_other_clusters_cannot_be_backed_up(self):
        cluster = cluster_models.Cluster.__new__(cluster_models.Cluster)
        cluster.ds = mock.Mock()
        cluster.ds.name = 'cassandra'
        self.assertRaises(exception.BadRequest, cluster.backup_member)


class TestClusterBackupApi(trove_testtools.TestCase):

    def setUp(self):
        super(TestClusterBackupApi, self).setUp()
        self.context = mock.Mock()
        self.cluster = mock.Mock(id='cluster-1')
        self.cluster.ds_version.manager = 'postgresql'
        self.cluster.backup_member.return_value = mock.Mock(id='member-1')
        patcher = mock.patch.object(cluster_models.Cluster, 'load',
                                    return_value=self.cluster)
        self.load = patcher.start()
        self.addCleanup(patcher.stop)
        patcher = mock.patch.object(backup_service.Backup,
                                    'running_of_cluster', return_value=None)
        self.running = patcher.start()
        self.addCleanup(patcher.stop)
        self.member = backup_service.BackupController._cluster_member

    def test_a_full_backup(self):
        self.assertEqual(('member-1', 'cluster-1', None, False),
                         self.member(self.context, 'cluster-1', None, False))
        self.cluster.backup_member.assert_called_once_with(None)

    def test_an_increment_continues_the_clusters_last_backup(self):
        last = mock.Mock(id='backup-9')
        with mock.patch.object(backup_service.Backup,
                               'last_completed_of_cluster',
                               return_value=last):
            self.assertEqual(
                ('member-1', 'cluster-1', 'backup-9', False),
                self.member(self.context, 'cluster-1', None, True))
        self.cluster.backup_member.assert_called_once_with(last)

    def test_an_increment_without_any_backup_is_full(self):
        with mock.patch.object(backup_service.Backup,
                               'last_completed_of_cluster',
                               return_value=None):
            self.assertEqual(
                ('member-1', 'cluster-1', None, False),
                self.member(self.context, 'cluster-1', None, True))

    def test_the_parent_given_must_be_the_clusters(self):
        with mock.patch.object(backup_service.Backup, 'get_by_id',
                               return_value=mock.Mock(cluster_id='other')):
            self.assertRaises(exception.BadRequest, self.member,
                              self.context, 'cluster-1', 'backup-9', False)

    def test_one_backup_of_a_cluster_at_a_time(self):
        self.running.return_value = mock.Mock()
        self.assertRaises(exception.UnprocessableEntity, self.member,
                          self.context, 'cluster-1', None, False)

    def test_no_increments_where_the_datastore_has_none(self):
        self.cluster.ds_version.manager = 'redis'
        self.assertRaises(exception.BackupCreationError, self.member,
                          self.context, 'cluster-1', None, True)
        self.cluster.backup_member.assert_not_called()
