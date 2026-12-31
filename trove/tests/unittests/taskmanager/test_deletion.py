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

import datetime
from unittest import mock

from trove.cluster.models import DBCluster
from trove.cluster.tasks import ClusterTasks
from trove.common import exception
from trove.common import timeutils
from trove.instance import models as inst_models
from trove.instance.models import DBInstance
from trove.instance import service_status as srvstatus
from trove.instance.tasks import InstanceTasks
from trove.taskmanager import deletion
from trove.taskmanager import models
from trove.taskmanager import ownership
from trove.tests.unittests.taskmanager import test_ownership


class DeletionTest(test_ownership.OwnershipTestBase):
    """On the real tables; only what is made here is looked at."""

    def setUp(self):
        super(DeletionTest, self).setUp()
        found = deletion._unfinished
        self.patch(deletion, '_unfinished', lambda model, task: [
            row for row in found(model, task)
            if row[0] in [made.id for made in self.made]])
        self.tasks = mock.Mock()
        self.tasks.delete_async.return_value = []
        self.real_load = models.BuiltInstanceTasks.load
        self.built = mock.Mock(return_value=self.tasks)
        self.patch(models.BuiltInstanceTasks, 'load', self.built)

    def _asked(self, kind, target_id, age):
        """The delete was asked ``age`` seconds ago."""
        asked = timeutils.utcnow() - datetime.timedelta(seconds=age)
        with ownership._model(kind).query() as query:
            query.filter_by(id=target_id).update(
                {'updated': asked}, synchronize_session=False)
        return asked

    def _deleting(self, age=120, **kwargs):
        instance_id = self._instance(InstanceTasks.DELETING, **kwargs)
        return instance_id, self._asked('instance', instance_id, age)

    def test_an_unfinished_delete_is_finished(self):
        instance_id, asked = self._deleting()

        def look(asked_at):
            # It is this process's while it works on it.
            self.assertEqual(ownership.PROCESS,
                             DBInstance.find_by(id=instance_id).task_owner)
            self.assertEqual(asked, asked_at)
            return []
        self.tasks.delete_async.side_effect = look

        deletion.finish_all()

        self.tasks.delete_async.assert_called_once()
        self.assertIsNone(DBInstance.find_by(id=instance_id).task_owner)
        self.assertIsNone(self._fault(instance_id))

    def test_the_instance_of_a_tenant_is_loaded(self):
        # The real load, which refuses the instance to another tenant.
        instance_id, asked = self._deleting()
        self.patch(models.BuiltInstanceTasks, 'load', self.real_load)
        self.patch(inst_models, 'load_server', mock.Mock())
        self.patch(inst_models, 'load_simple_instance_addresses', mock.Mock())
        self.patch(inst_models.InstanceServiceStatus, 'find_by', mock.Mock(
            return_value=inst_models.InstanceServiceStatus(
                srvstatus.ServiceStatuses.HEALTHY, instance_id=instance_id)))
        self.patch(inst_models.datastore_models.DatastoreVersion,
                   'load_by_uuid', mock.Mock())
        self.patch(inst_models.datastore_models.Datastore, 'load',
                   mock.Mock())
        done = []
        self.patch(models.BuiltInstanceTasks, 'delete_async',
                   lambda tasks, asked_at: done.append(
                       (tasks.id, tasks.context.project_id, asked_at)))
        deletion.finish_all()
        self.assertEqual([(instance_id, 't', asked)], done)

    def test_an_instance_without_a_server_is_finished(self):
        self._deleting()
        self.built.side_effect = exception.UnprocessableEntity
        fresh = mock.Mock(return_value=self.tasks)
        self.patch(models.FreshInstanceTasks, 'load', fresh)
        deletion.finish_all()
        fresh.assert_called_once()
        self.tasks.delete_async.assert_called_once()

    def test_what_is_not_an_unfinished_delete_is_left(self):
        self._deleting(age=5)
        self._deleting(owner=test_ownership.ELSEWHERE)
        self._asked('instance', self._instance(InstanceTasks.NONE), 120)
        deletion.finish_all()
        self.tasks.delete_async.assert_not_called()

    def test_another_task_manager_took_it_first(self):
        self._deleting()
        self.patch(ownership, 'claim', mock.Mock(return_value=False))
        deletion.finish_all()
        self.tasks.delete_async.assert_not_called()

    def test_a_task_is_claimed_once(self):
        instance_id, _asked = self._deleting()
        self.assertTrue(ownership.claim('instance', instance_id))
        self.assertFalse(ownership.claim('instance', instance_id))
        ownership.let_go('instance', instance_id)
        self.assertTrue(ownership.claim('instance', instance_id))

    def test_one_that_fails_does_not_stop_the_others(self):
        first, second = self._deleting()[0], self._deleting()[0]
        self.tasks.delete_async.side_effect = exception.ModelNotFoundError
        with mock.patch.object(deletion.LOG, 'exception') as log:
            deletion.finish_all()
        self.assertEqual(2, log.call_count)
        self.assertEqual(2, self.tasks.delete_async.call_count)
        for instance_id in (first, second):
            row = DBInstance.find_by(id=instance_id)
            self.assertEqual(InstanceTasks.DELETING, row.task_status)
            self.assertIsNone(row.task_owner)

    def test_a_delete_that_is_stuck_is_told(self):
        slow, stuck = self._deleting()[0], self._deleting(age=3600)[0]
        self.tasks.delete_async.return_value = ['volume v (in-use)']
        with mock.patch.object(deletion.LOG, 'error') as error:
            deletion.finish_all()
        error.assert_called_once()
        self.assertIsNone(self._fault(slow))
        self.assertEqual('Left: volume v (in-use)',
                         self._fault(stuck).details)

    def test_a_cluster_goes_after_its_last_member(self):
        cluster_id = self._cluster(ClusterTasks.DELETING)
        self._asked('cluster', cluster_id, 120)
        member, _asked = self._deleting(cluster_id=cluster_id)
        self.tasks.delete_async.return_value = ['compute server s']
        deletion.finish_all()
        self.assertFalse(DBCluster.find_by(id=cluster_id).deleted)

        def gone(asked_at):
            row = DBInstance.find_by(id=member)
            row.deleted = True
            row.save()
            return []
        self.tasks.delete_async.side_effect = gone
        deletion.finish_all()
        cluster = DBCluster.find_by(id=cluster_id)
        self.assertTrue(cluster.deleted)
        self.assertEqual(ClusterTasks.NONE, cluster.task_status)

    def test_one_look_at_a_time(self):
        with mock.patch.object(deletion, 'finish_all') as finish:
            with deletion._running:
                self.assertIsNone(deletion.scan())
            finish.assert_not_called()
            finish.side_effect = Exception('no database')
            deletion.scan().join(10)
            deletion.scan().join(10)
        self.assertEqual(2, finish.call_count)

    def test_members_still_being_deleted_do_not_hold_the_cluster_up(self):
        cluster_id = self._cluster()
        going, _asked = self._deleting(cluster_id=cluster_id)
        stays = self._instance(cluster_id=cluster_id)
        tasks = models.ClusterTasks.__new__(models.ClusterTasks)
        self.patch(models.utils, 'poll_until',
                   mock.Mock(side_effect=exception.PollTimeOut))
        tasks.wait_for_deletes(cluster_id, [going])
        self.assertRaises(exception.PollTimeOut, tasks.wait_for_deletes,
                          cluster_id, [going, stays])
        self.patch_conf_property('delete_retry_interval', 0)
        self.assertRaises(exception.PollTimeOut, tasks.wait_for_deletes,
                          cluster_id, [going])
