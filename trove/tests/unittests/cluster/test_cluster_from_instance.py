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

"""A cluster made of an instance: which instance, what its members are
like, and what is recorded for the task manager; and its undoing."""

from unittest import mock

import jsonschema

from trove.cluster import models as cluster_models
from trove.cluster.tasks import ClusterTasks
from trove.common import apischema
from trove.common import exception
from trove.common.strategies.cluster.experimental.common import api as \
    common_api
from trove.common.strategies.cluster.experimental.common import \
    taskmanager as common_taskmanager
from trove.common.strategies.cluster.experimental.postgresql import api as \
    pg_api
from trove.instance.tasks import InstanceTasks
from trove.tests.unittests import trove_testtools


def _source(**changes):
    source = mock.Mock(id='i1', status='HEALTHY', flavor_id='f1',
                       volume_size=5, volume_id='v1', access=None)
    source.db_info = mock.Mock(cluster_id=None, slave_of_id=None,
                               task_status=InstanceTasks.NONE,
                               configuration_id='conf1')
    for key, value in changes.items():
        if key in ('cluster_id', 'slave_of_id', 'task_status'):
            setattr(source.db_info, key, value)
        else:
            setattr(source, key, value)
    return source


class TestTheInstance(trove_testtools.TestCase):

    def setUp(self):
        super(TestTheInstance, self).setUp()
        patcher = mock.patch.object(common_api, 'DBInstance')
        self.db_instance = patcher.start()
        self.addCleanup(patcher.stop)
        self.db_instance.find_all.return_value.count.return_value = 0
        self.validate = pg_api.PostgresqlCluster._validate_source

    def test_an_instance_on_its_own_at_rest(self):
        self.validate('ctx', _source())
        self.validate('ctx', _source(status='ACTIVE',
                                     access={'is_public': False}))

    def test_not_a_member_a_replica_or_a_replicated_one(self):
        for source in (_source(cluster_id='c0'), _source(slave_of_id='i0')):
            self.assertRaises(exception.BadRequest, self.validate, 'ctx',
                              source)
        self.db_instance.find_all.return_value.count.return_value = 1
        self.assertRaises(exception.BadRequest, self.validate, 'ctx',
                          _source())

    def test_not_one_busy_or_down(self):
        for source in (_source(task_status=InstanceTasks.REBOOTING),
                       _source(status='SHUTDOWN'), _source(status='ERROR')):
            self.assertRaises(exception.BadRequest, self.validate, 'ctx',
                              source)

    def test_not_one_reached_from_elsewhere(self):
        for access in ({'is_public': True},
                       {'allowed_cidrs': ['203.0.113.0/24']}):
            self.assertRaises(exception.BadRequest, self.validate, 'ctx',
                              _source(access=access))

    def test_other_datastores_do_not(self):
        with mock.patch.object(cluster_models.strategy,
                               'load_api_strategy') as load:
            load.return_value.cluster_class = common_api.HomogeneousCluster
            self.assertRaises(
                exception.BadRequest,
                cluster_models.Cluster.create_from_instance, 'ctx', 'c',
                _source(), mock.Mock(), mock.Mock(manager='mysql'), [{}, {}],
                {}, None)


class TestTheMembersThatJoin(trove_testtools.TestCase):

    def setUp(self):
        super(TestTheMembersThatJoin, self).setUp()
        self.like = pg_api.PostgresqlCluster._like_the_source
        patcher = mock.patch.object(common_api, 'clients')
        self.clients = patcher.start()
        self.addCleanup(patcher.stop)
        self.clients.create_neutron_client.return_value.list_ports.\
            return_value = {'ports': [{'network_id': 'mgmt'},
                                      {'network_id': 'net1'}]}
        self.clients.create_cinder_client.return_value.volumes.get.\
            return_value = mock.Mock(volume_type='nvme')
        self.patch_conf_property('management_networks', ['mgmt'])

    def test_what_they_do_not_name_is_the_instances(self):
        instances = [{}, {'flavor_id': 'f1', 'volume_size': 5,
                          'volume_type': 'hdd',
                          'nics': [{'network_id': 'net2'}]}]
        self.like('ctx', _source(), instances)
        self.assertEqual(
            [{'flavor_id': 'f1', 'volume_size': 5, 'volume_type': 'nvme',
              'nics': [{'network_id': 'net1'}]},
             {'flavor_id': 'f1', 'volume_size': 5, 'volume_type': 'hdd',
              'nics': [{'network_id': 'net2'}]}],
            instances)

    def test_they_are_like_it(self):
        self.assertRaises(exception.ClusterFlavorsNotEqual, self.like,
                          'ctx', _source(), [{'flavor_id': 'f2'}])
        self.assertRaises(exception.ClusterVolumeSizesNotEqual, self.like,
                          'ctx', _source(), [{'volume_size': 10}])


class TestCreateFromInstance(trove_testtools.TestCase):

    def setUp(self):
        super(TestCreateFromInstance, self).setUp()
        self.cluster = pg_api.PostgresqlCluster
        self.db_info = mock.Mock(id='c1')
        for name, value in (
                ('_validate_source', None), ('_like_the_source', None),
                ('_validate_cluster_instances', None),
                ('_create_instances', [mock.Mock(id='i2'),
                                       mock.Mock(id='i3')]),
                ('__init__', None)):
            patcher = mock.patch.object(self.cluster, name,
                                        return_value=value)
            setattr(self, name.strip('_'), patcher.start())
            self.addCleanup(patcher.stop)
        patcher = mock.patch.object(common_api.cluster_models, 'DBCluster')
        self.db_cluster = patcher.start()
        self.addCleanup(patcher.stop)
        self.db_cluster.create.return_value = self.db_info
        patcher = mock.patch.object(common_api, 'task_api')
        self.task_api = patcher.start()
        self.addCleanup(patcher.stop)
        patcher = mock.patch.object(common_api, 'DBInstance')
        self.db_instance = patcher.start()
        self.addCleanup(patcher.stop)
        self.context = mock.Mock(project_id='p1')
        self.version = mock.Mock(id='v18', manager='postgresql')

    def _create(self, source, instances, properties=None):
        return self.cluster.create_from_instance(
            self.context, 'c', source, mock.Mock(), self.version, instances,
            properties, None)

    def test_the_instance_and_enough_others(self):
        self.assertRaises(exception.ClusterNumInstancesNotLargeEnough,
                          self._create, _source(), [{}])
        self.db_cluster.create.assert_not_called()

    def test_the_instance_is_the_first_member(self):
        source = _source()
        self._create(source, [{}, {}], {'replication_mode': 'async'})
        self.db_cluster.create.assert_called_once_with(
            name='c', tenant_id='p1', datastore_version_id='v18',
            task_status=ClusterTasks.GROWING_CLUSTER,
            configuration_id='conf1')
        # The task manager is told which instance, and its mode.
        self.db_info.save_properties.assert_called_once_with(
            {'converting_instance': 'i1', 'replication_mode': 'async'})
        source.db_info.update.assert_called_once_with(cluster_id='c1',
                                                      type='member')
        self.task_api.load.return_value.grow_cluster.assert_called_once_with(
            'c1', ['i2', 'i3'])

    def test_an_instance_again_when_no_member_could_be_created(self):
        source = _source()
        self.create_instances.side_effect = exception.QuotaExceeded()
        self.db_instance.find_all.return_value.count.return_value = 0
        self.assertRaises(exception.QuotaExceeded, self._create, source,
                          [{}, {}])
        self.assertEqual(mock.call(cluster_id=None, type=None),
                         source.db_info.update.call_args)
        self.db_info.delete.assert_called_once_with()


class TestTheRequest(trove_testtools.TestCase):

    def test_an_instance_and_members_that_name_nothing(self):
        schema = apischema.cluster['create']
        jsonschema.validate(
            {'cluster': {'name': 'c',
                         'instance': 'a0a1a2a3-b0b1-4c0c-8d0d-e0e1e2e3e4e5',
                         'instances': [{}, {}]}}, schema)
        self.assertRaises(
            jsonschema.ValidationError, jsonschema.validate,
            {'cluster': {'name': 'c', 'instance': 'the first',
                         'instances': [{}, {}]}}, schema)


class TestUndoing(trove_testtools.TestCase):

    def setUp(self):
        super(TestUndoing, self).setUp()

        class Tasks(common_taskmanager.ClusterAdoptionMixin):
            id = 'c1'
            server_group = 'group'

        self.tasks = Tasks()
        self.props = {'converting_instance': 'i1', 'replication_mode': 'x'}
        self.tasks.db_info = mock.Mock(
            get_properties=lambda: dict(self.props),
            save_properties=lambda props: setattr(self, 'props', props))
        self.tasks.update_db = mock.Mock()
        self.tasks.delete_cluster = mock.Mock()
        self.tasks._release_source = mock.Mock()
        for name in ('DBInstance', 'Instance', 'load_any_instance',
                     'save_instance_fault', 'srv_grp'):
            patcher = mock.patch.object(common_taskmanager, name)
            setattr(self, name, patcher.start())
            self.addCleanup(patcher.stop)

    def test_the_instance_stays_and_the_rest_goes(self):
        self.tasks._release_source.side_effect = Exception('no answer')
        self.tasks._undo_conversion('ctx', 'c1', ['i2', 'i3'], 'octavia')
        # Though it could not be told.
        self.DBInstance.find_by.assert_called_once_with(id='i1')
        self.DBInstance.find_by.return_value.update.assert_called_once_with(
            cluster_id=None, type=None)
        self.assertEqual('i1', self.save_instance_fault.call_args[0][0])
        self.assertEqual({'replication_mode': 'x'}, self.props)
        self.tasks.update_db.assert_called_once_with(
            task_status=ClusterTasks.DELETING)
        self.srv_grp.ServerGroup.delete.assert_called_once_with(
            'ctx', 'group', force=True)
        self.assertEqual(2, self.Instance.delete.call_count)
        self.tasks.delete_cluster.assert_called_once_with('ctx', 'c1')
