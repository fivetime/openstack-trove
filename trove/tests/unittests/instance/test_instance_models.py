#    Copyright 2014 Rackspace Hosting
#    Copyright 2014 Hewlett-Packard Development Company, L.P.
#    Licensed under the Apache License, Version 2.0 (the "License"); you may
#    not use this file except in compliance with the License. You may obtain
#    a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#    License for the specific language governing permissions and limitations
#    under the License.
import json
import threading
from unittest import mock
import uuid

from unittest.mock import Mock
from unittest.mock import patch
from unittest.mock import PropertyMock

from novaclient import exceptions as nova_exceptions
import oslo_messaging as messaging

from trove.backup import models as backup_models
from trove.common import cfg
from trove.common import clients
from trove.common import constants
from trove.common import exception
from trove.common import neutron
from trove.common import timeutils
from trove.common import utils
from trove.datastore import models as datastore_models
from trove.instance import models
from trove.instance.models import DBInstance
from trove.instance.models import DBInstanceFault
from trove.instance.models import DetailInstance
from trove.instance.models import Instance
from trove.instance.models import instance_encryption_key_cache
from trove.instance.models import InstanceServiceStatus
from trove.instance.models import InstanceStatus
from trove.instance.models import SimpleInstance
from trove.instance.service_status import ServiceStatuses
from trove.instance.tasks import InstanceTasks
from trove.taskmanager import api as task_api
from trove.taskmanager import models as taskmanager_models
from trove.tests.fakes import nova
from trove.tests.unittests import trove_testtools

CONF = cfg.CONF


class SimpleInstanceTest(trove_testtools.TestCase):

    def setUp(self):
        super(SimpleInstanceTest, self).setUp()
        self.context = trove_testtools.TroveTestContext(self, is_admin=True)
        db_info = DBInstance(
            InstanceTasks.BUILDING, name="TestInstance")
        self.instance = SimpleInstance(
            None, db_info, InstanceServiceStatus(
                ServiceStatuses.BUILDING), ds_version=Mock(), ds=Mock(),
            locality='affinity')
        self.instance.context = self.context
        db_info.addresses = [{
            'type': 'private',
            'address': '123.123.123.123',
            'network': 'net-id-private'}, {
            'type': 'private',
            'address': '10.123.123.123',
            'network': 'net-id-private'}, {
            'type': 'public',
            'address': '15.123.123.123',
            'network': 'net-id-public'}]

        self.orig_ip_regex = CONF.ip_regex
        self.orig_black_list_regex = CONF.black_list_regex

    def tearDown(self):
        super(SimpleInstanceTest, self).tearDown()
        CONF.ip_start = None
        CONF.management_networks = []
        CONF.ip_regex = self.orig_ip_regex
        CONF.black_list_regex = self.orig_black_list_regex

        neutron.reset_management_networks()

    def test_get_root_on_create(self):
        root_on_create_val = Instance.get_root_on_create(
            'redis')
        self.assertFalse(root_on_create_val)

    def test_filter_ips_white_list(self):
        CONF.ip_regex = '^(15.|123.)'
        CONF.black_list_regex = '^10.123.123.*'
        ip = self.instance.get_visible_ip_addresses()
        self.assertEqual(2, len(ip))
        self.assertIn('123.123.123.123', ip[0].get('address'))
        self.assertIn('15.123.123.123', ip[1].get('address'))

    def test_filter_ips_black_list(self):
        CONF.ip_regex = '.*'
        CONF.black_list_regex = '^10.123.123.*'
        ip = self.instance.get_visible_ip_addresses()
        self.assertEqual(2, len(ip))
        self.assertNotIn('10.123.123.123', ip)

    def test_locality(self):
        self.assertEqual('affinity', self.instance.locality)

    def test_fault(self):
        fault_message = 'Error'
        fault_details = 'details'
        fault_date = 'now'
        temp_fault = Mock()
        temp_fault.message = fault_message
        temp_fault.details = fault_details
        temp_fault.updated = fault_date
        fault_mock = Mock(return_value=temp_fault)
        with patch.object(DBInstanceFault, 'find_by', fault_mock):
            fault = self.instance.fault
            self.assertEqual(fault_message, fault.message)
            self.assertEqual(fault_details, fault.details)
            self.assertEqual(fault_date, fault.updated)


class BaseInstanceTest(trove_testtools.TestCase):

    def setUp(self):
        super(BaseInstanceTest, self).setUp()
        db_info = Mock(
            id='instance-id', tenant_id='tenant-id',
            datastore_version_id=None)
        self.instance = models.BaseInstance(None, db_info, Mock(), None)
        self.instance.db_info.addresses = [
            {
                'address': '192.0.2.10',
                'type': 'private',
                'network': 'user-network',
            },
            {
                'address': '198.51.100.10',
                'type': 'public',
            },
        ]
        self.instance._neutron_client = Mock()

        CONF.set_override('management_networks', ['management-network'])
        CONF.set_override('network_isolation', True, group='network')
        self.addCleanup(CONF.clear_override, 'management_networks')
        self.addCleanup(
            CONF.clear_override, 'network_isolation', group='network')

    @patch.object(models, 'get_instance_encryption_key', return_value=None)
    @patch.object(models.BaseInstance, 'datastore_repl_strategy',
                  new_callable=PropertyMock, return_value='repl-strategy')
    @patch.object(models.BaseInstance, 'datastore_registry_ext',
                  new_callable=PropertyMock, return_value='registry-ext')
    def test_get_injected_files_with_network_isolation(
            self, mock_registry_ext, mock_repl_strategy,
            mock_get_encryption_key):
        self.instance.neutron_client.list_ports.return_value = {
            'ports': [
                {'id': 'user-port', 'network_id': 'user-network'},
            ]
        }
        self.instance.neutron_client.show_port.return_value = {
            'port': {
                'mac_address': '00:00:00:00:00:01',
                'fixed_ips': [{
                    'subnet_id': 'user-subnet',
                    'ip_address': '192.0.2.10',
                }],
            }
        }
        self.instance.neutron_client.show_subnet.return_value = {
            'subnet': {
                'ip_version': 4,
                'cidr': '192.0.2.0/24',
                'gateway_ip': '192.0.2.1',
                'host_routes': [],
            }
        }

        files = self.instance.get_injected_files('mysql', '8.0')

        self.assertEqual(
            {
                'mac_address': '00:00:00:00:00:01',
                'ipv4_address': '192.0.2.10',
                'ipv4_cidr': '192.0.2.0/24',
                'ipv4_gateway': '192.0.2.1',
                'ipv4_host_routes': [],
            },
            json.loads(files[constants.ETH1_CONFIG_PATH])
        )
        self.assertEqual(
            {
                'bridge': 'none',
                'ip-forward': False,
                'iptables': False,
            },
            json.loads(files['/etc/docker/daemon.json'])
        )
        self.instance.neutron_client.list_ports.assert_called_once_with(
            name='trove-instance-id',
            network_id='user-network')
        self.instance.neutron_client.show_port.assert_called_once_with(
            'user-port')
        # The file replaces the image's daemon.json: the limit of what
        # Docker keeps of a container's output is given with it.
        self.patch_conf_property('docker_log_max_size', '100m')
        files = self.instance.get_injected_files('mysql', '8.0')
        self.assertEqual(
            {
                'bridge': 'none',
                'ip-forward': False,
                'iptables': False,
                'log-driver': 'json-file',
                'log-opts': {'max-size': '100m', 'max-file': '5'},
            },
            json.loads(files['/etc/docker/daemon.json'])
        )


class DeleteResourcesTest(trove_testtools.TestCase):

    def setUp(self):
        super(DeleteResourcesTest, self).setUp()
        db_info = Mock(id='instance-id', tenant_id='tenant-id',
                       datastore_version_id=None, compute_instance_id=None,
                       region_id=None)
        self.instance = models.BaseInstance(Mock(), db_info, Mock(), None)
        self.instance._neutron_client = Mock()
        self.instance._neutron_client.list_ports.return_value = {'ports': []}
        self.instance._neutron_client.list_security_groups.return_value = {
            'security_groups': []}
        self.instance._volume_client = Mock()
        self.instance._volume_client.volumes.list.return_value = []
        self.instance._server_group_loaded = True
        self.instance._server_group = None
        self.instance._guest = Mock()
        for target, name in ((models.srv_grp.ServerGroup, 'delete'),
                             (models.notification, 'TroveInstanceDelete')):
            patcher = patch.object(target, name)
            patcher.start()
            self.addCleanup(patcher.stop)

    def _volume(self, status, name='trove-instance-id'):
        vol = Mock(id='vol-1', status=status)
        vol.name = name
        return vol

    def test_delete_resources_deletes_guest_queues(self):
        self.instance._delete_resources(Mock())

        self.instance._guest.delete_queue.assert_called_once_with()

    def test_delete_resources_guest_queue_failure(self):
        # A failure to delete the queues must not stop the deletion.
        self.instance._guest.delete_queue.side_effect = Exception('boom')

        self.assertEqual(['message queues of the guest agent'],
                         self.instance._delete_resources(Mock()))

        self.instance._volume_client.volumes.list.assert_called_once()

    def test_delete_resources_waits_for_a_kept_volume(self):
        # A data volume Nova keeps is still attached for a moment after the
        # server is gone: it is deleted once Cinder has it detached.
        vol = self._volume('in-use')
        self.instance._volume_client.volumes.list.side_effect = [[vol], []]
        self.instance._volume_client.volumes.get.side_effect = [
            Mock(status='detaching'), Mock(status='available')]

        looks = []

        def poll(f, **kw):
            while not f():
                looks.append(1)
                self.assertLess(len(looks), 5)

        with patch.object(models.utils, 'poll_until', side_effect=poll):
            self.assertEqual([], self.instance._delete_resources(Mock()))

        self.assertEqual(
            2, self.instance._volume_client.volumes.get.call_count)
        vol.delete.assert_called_once_with()

    def test_delete_resources_deletes_a_volume_still_attached(self):
        vol = self._volume('in-use')
        self.instance._volume_client.volumes.list.return_value = [vol]

        with patch.object(models.utils, 'poll_until',
                          side_effect=exception.PollTimeOut):
            self.assertEqual(['volume vol-1 (in-use)'],
                             self.instance._delete_resources(Mock()))

        vol.delete.assert_called_once_with()
        models.notification.TroveInstanceDelete.assert_not_called()

    def test_another_look_waits_a_moment_for_what_cinder_deletes(self):
        for status, asked in (('available', 1), ('deleting', 0)):
            vol = self._volume(status)
            self.instance._volume_client.volumes.list.side_effect = [
                [vol], [vol], []]
            with patch.object(models.utils, 'poll_until',
                              side_effect=lambda f, **kw: (f(), f())) as poll:
                self.assertEqual(
                    [], self.instance._delete_resources(Mock(), wait=False))
            self.assertEqual(10, poll.call_args.kwargs['time_out'])
            self.assertEqual(asked, vol.delete.call_count)

    def test_another_look_does_not_wait_for_a_volume_cinder_keeps(self):
        vol = self._volume('in-use')
        vol.delete.side_effect = Exception('it is attached')
        self.instance._volume_client.volumes.list.return_value = [vol]
        with patch.object(models.utils, 'poll_until') as poll:
            self.assertEqual(
                ['volume vol-1 (in-use)'],
                self.instance._delete_resources(Mock(), wait=False))
        poll.assert_not_called()

    def test_only_the_volume_of_the_instance_is_deleted(self):
        other = self._volume('available', name='trove-instance-id-2')
        self.instance._volume_client.volumes.list.return_value = [other]

        self.assertEqual([], self.instance._delete_resources(Mock()))

        other.delete.assert_not_called()

    def test_volumes_that_cannot_be_told_keep_the_instance(self):
        self.instance._volume_client.volumes.list.side_effect = (
            Exception('Cinder is down'))

        self.assertEqual(['volumes (cannot tell: Cinder is down)'],
                         self.instance._delete_resources(Mock()))

    def test_a_failed_notification_does_not_keep_the_instance(self):
        models.notification.TroveInstanceDelete.side_effect = (
            Exception('no such flavor'))

        self.assertEqual([], self.instance._delete_resources(Mock()))

    def test_delete_resources_does_not_wait_for_a_free_volume(self):
        vol = self._volume('available')
        self.instance._volume_client.volumes.list.side_effect = [[vol], []]

        self.instance._delete_resources(Mock())

        self.instance._volume_client.volumes.get.assert_not_called()
        vol.delete.assert_called_once_with()


class InstanceQueueCleanupTest(trove_testtools.TestCase):

    def setUp(self):
        super(InstanceQueueCleanupTest, self).setUp()
        db_info = Mock(id='instance-id', compute_instance_id='server-id',
                       datastore_version_id=None)
        self.instance = models.BaseInstance(None, db_info, Mock(), None)
        self.instance._guest = Mock()
        self.instance._nova_client = Mock()
        self.instance._neutron_client = Mock()
        self.instance._neutron_client.list_ports.return_value = {'ports': []}
        self.instance._neutron_client.list_security_groups.return_value = {
            'security_groups': []}
        self.instance._volume_client = Mock()
        self.instance._volume_client.volumes.list.return_value = []
        self.instance._server_group_loaded = True
        self.instance.server_status_matches = Mock(return_value=False)
        self.notification = Mock()
        self.patch(models.notification, 'TroveInstanceDelete',
                   self.notification)

    def test_delete_queues_after_server_removal(self):
        self.instance.nova_client.servers.get.side_effect = [
            self.instance.server, nova_exceptions.NotFound(404)]

        self.instance._delete_resources(timeutils.utcnow())

        self.instance.guest.delete_queue.assert_called_once()

    def test_delete_queues_when_server_already_missing(self):
        self.instance.nova_client.servers.get.side_effect = (
            nova_exceptions.NotFound(404))

        self.instance._delete_resources(timeutils.utcnow())

        self.instance.guest.delete_queue.assert_called_once()

    def test_delete_queues_when_server_not_created(self):
        self.instance.db_info.compute_instance_id = None

        self.instance._delete_resources(timeutils.utcnow())

        self.instance.guest.delete_queue.assert_called_once()

    def test_keep_queues_when_server_removal_times_out(self):
        with patch.object(models.utils, 'poll_until',
                          side_effect=exception.PollTimeOut):
            self.assertEqual(
                ['compute server server-id'],
                self.instance._delete_resources(timeutils.utcnow()))

        self.instance.guest.delete_queue.assert_not_called()
        # Neither is it told to be deleted.
        self.notification.assert_not_called()

    def test_another_look_at_a_server_that_is_still_there(self):
        server = self.instance.nova_client.servers.get.return_value
        self.instance.server_status_matches.return_value = True

        self.assertEqual(
            ['compute server server-id'],
            self.instance._delete_resources(timeutils.utcnow(), wait=False))

        server.delete.assert_called_once_with()
        self.instance.guest.stop_db.assert_not_called()

    def test_an_instance_with_something_left_is_not_deleted(self):
        self.instance.update_db = Mock()
        with patch.object(models.utils, 'poll_until',
                          side_effect=exception.PollTimeOut):
            self.assertEqual(['compute server server-id'],
                             self.instance.delete_async())

        self.instance.update_db.assert_not_called()

    def test_keep_queues_when_nova_unavailable(self):
        self.instance.nova_client.servers.get.side_effect = (
            nova_exceptions.ClientException(503))

        self.instance._delete_resources(timeutils.utcnow())

        self.instance.guest.delete_queue.assert_not_called()

    def test_continue_deletion_when_queue_cleanup_fails(self):
        self.instance.nova_client.servers.get.side_effect = (
            nova_exceptions.NotFound(404))
        self.instance.guest.delete_queue.side_effect = (
            messaging.MessageDeliveryFailure('RabbitMQ unavailable'))

        self.assertEqual(
            ['message queues of the guest agent'],
            self.instance._delete_resources(timeutils.utcnow()))

        self.instance.guest.delete_queue.assert_called_once()
        self.instance._volume_client.volumes.list.assert_called_once()


class AskedDeleteTest(trove_testtools.TestCase):
    """What the API does with a delete."""

    def setUp(self):
        super(AskedDeleteTest, self).setUp()
        self.instance = models.BaseInstance(
            Mock(), Mock(id='i', tenant_id='t', cluster_id=None,
                         datastore_version_id=None), Mock(), None)
        self.instance.update_db = Mock()
        self.instance.get_flavor = Mock(return_value=Mock(ram=1))
        for name in ('is_building', 'slaves'):
            patcher = patch.object(models.BaseInstance, name, None)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.quotas = patch.object(
            models, 'run_with_quotas',
            side_effect=lambda tenant, deltas, f: f()).start()
        self.api = patch.object(models.task_api, 'API').start().return_value
        self.addCleanup(patch.stopall)

    def test_the_quota_is_given_back_once(self):
        self.instance.db_info.task_status = models.InstanceTasks.NONE
        self.instance.delete()
        self.quotas.assert_called_once()

        self.instance.db_info.task_status = models.InstanceTasks.DELETING
        self.instance.delete()
        self.quotas.assert_called_once()
        self.assertEqual(2, self.api.delete_instance.call_count)

    def test_a_delete_nobody_was_told_of_is_on_record(self):
        self.instance.db_info.task_status = models.InstanceTasks.NONE
        self.api.delete_instance.side_effect = Exception('no bus')
        self.instance.delete()
        self.instance.update_db.assert_called_once()

        self.patch_conf_property('delete_retry_interval', 0)
        self.assertRaisesRegex(Exception, 'no bus', self.instance.delete)


class CreateInstanceTest(trove_testtools.TestCase):

    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    def setUp(self):
        self.context = trove_testtools.TroveTestContext(self, is_admin=True)
        self.name = "name"
        self.flavor_id = 5
        self.image_id = "UUID"
        self.databases = []
        self.users = []
        self.datastore = datastore_models.DBDatastore.create(
            id=str(uuid.uuid4()),
            name='mysql' + str(uuid.uuid4()),
        )
        self.datastore_version = (
            datastore_models.DBDatastoreVersion.create(
                id=str(uuid.uuid4()),
                datastore_id=self.datastore.id,
                name="5.5" + str(uuid.uuid4()),
                manager="mysql",
                image_id="image_id",
                packages="",
                registry_ext="registry_ext",
                repl_strategy="repl_strategy",
                active=True))
        self.volume_size = 1
        self.az = "az"
        self.nics = None
        self.configuration = None
        self.tenant_id = "UUID"
        self.datastore_version_id = str(uuid.uuid4())

        self.db_info = DBInstance.create(
            name=self.name, flavor_id=self.flavor_id,
            tenant_id=self.tenant_id,
            volume_size=self.volume_size,
            datastore_version_id=self.datastore_version.id,
            task_status=InstanceTasks.BUILDING,
            configuration_id=self.configuration
        )

        self.backup_name = "name"
        self.descr = None
        self.backup_state = backup_models.BackupState.COMPLETED
        self.instance_id = self.db_info.id
        self.parent_id = None
        self.deleted = False

        self.backup = backup_models.DBBackup.create(
            name=self.backup_name,
            description=self.descr,
            tenant_id=self.tenant_id,
            state=self.backup_state,
            instance_id=self.instance_id,
            parent_id=self.parent_id,
            datastore_version_id=self.datastore_version.id,
            deleted=False
        )
        self.backup_id = self.backup.id

        self.orig_client = clients.create_nova_client
        clients.create_nova_client = nova.fake_create_nova_client

        self.orig_api = task_api.API(self.context).create_instance
        task_api.API(self.context).create_instance = Mock()
        self.run_with_quotas = models.run_with_quotas
        models.run_with_quotas = Mock()
        self.check = backup_models.DBBackup.check_swift_object_exist
        backup_models.DBBackup.check_swift_object_exist = Mock(
            return_value=True)
        self.locality = 'affinity'

        self.swift_verify_patch = patch.object(models.Backup,
                                               'verify_swift_auth_token')
        self.addCleanup(self.swift_verify_patch.stop)
        self.swift_verify_patch.start()

        super(CreateInstanceTest, self).setUp()

    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    def tearDown(self):
        self.db_info.delete()
        self.backup.delete()
        self.datastore.delete()
        self.datastore_version.delete()
        clients.create_nova_client = self.orig_client
        task_api.API(self.context).create_instance = self.orig_api
        models.run_with_quotas = self.run_with_quotas
        backup_models.DBBackup.check_swift_object_exist = self.check
        self.backup.delete()
        self.db_info.delete()
        super(CreateInstanceTest, self).tearDown()

    def test_exception_on_invalid_backup_size(self):
        self.backup.size = 1.1
        self.backup.save()
        self.assertEqual(self.backup.id, self.backup_id)
        exc = self.assertRaises(
            exception.BackupTooLarge, models.Instance.create,
            self.context, self.name, self.flavor_id,
            self.image_id, self.databases, self.users,
            self.datastore, self.datastore_version,
            self.volume_size, self.backup_id,
            self.az, self.nics, self.configuration
        )
        self.assertIn("Backup is too large for "
                      "given flavor or volume.", str(exc))

    def test_can_restore_from_backup_with_almost_equal_size(self):
        # target size equals to "1Gb"
        self.backup.size = 0.99
        self.backup.save()
        instance = models.Instance.create(
            self.context, self.name, self.flavor_id,
            self.image_id, self.databases, self.users,
            self.datastore, self.datastore_version,
            self.volume_size, self.backup_id,
            self.az, self.nics, self.configuration)
        self.assertIsNotNone(instance)

    def test_can_instantiate_with_locality(self):
        # make sure the backup will fit
        self.backup.size = 0.2
        self.backup.save()
        instance = models.Instance.create(
            self.context, self.name, self.flavor_id,
            self.image_id, self.databases, self.users,
            self.datastore, self.datastore_version,
            self.volume_size, self.backup_id,
            self.az, self.nics, self.configuration,
            locality=self.locality)
        self.assertIsNotNone(instance)

    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    @patch.object(task_api.API, 'create_instance')
    @patch.object(models.msg_partition, 'choose', return_value='p2')
    def test_instance_placed_on_a_message_partition(self, choose,
                                                    create_instance):
        # The partition is chosen for the instance's availability zone and
        # stored with it.
        self.backup.size = 0.2
        self.backup.save()
        models.run_with_quotas = Mock(
            side_effect=lambda tenant, deltas, f: f())

        instance = models.Instance.create(
            self.context, self.name, self.flavor_id,
            self.image_id, self.databases, self.users,
            self.datastore, self.datastore_version,
            self.volume_size, self.backup_id,
            self.az, self.nics, self.configuration)
        self.addCleanup(DBInstance.find_by(id=instance.id).delete)

        choose.assert_called_once_with(self.az)
        self.assertEqual(
            'p2', DBInstance.find_by(id=instance.id).message_partition)
        create_instance.assert_called_once()

    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    @patch.object(task_api.API, 'create_instance')
    def test_the_instance_keeps_its_properties(self, create_instance):
        self.backup.size = 0.2
        self.backup.save()
        models.run_with_quotas = Mock(
            side_effect=lambda tenant, deltas, f: f())

        instance = models.Instance.create(
            self.context, self.name, self.flavor_id,
            self.image_id, self.databases, self.users,
            self.datastore, self.datastore_version,
            self.volume_size, self.backup_id,
            self.az, self.nics, self.configuration,
            properties={'sync_writes': True})
        self.addCleanup(DBInstance.find_by(id=instance.id).delete)

        db_info = DBInstance.find_by(id=instance.id)
        self.assertEqual({'sync_writes': True}, db_info.get_properties())
        status = models.InstanceServiceStatus.find_by(instance_id=instance.id)
        self.assertEqual({'sync_writes': True},
                         models.SimpleInstance(self.context, db_info,
                                               status).extended_properties)

    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    @patch.object(task_api.API, 'create_instance')
    def test_an_instance_without_properties_shows_none(self,
                                                       create_instance):
        self.backup.size = 0.2
        self.backup.save()
        models.run_with_quotas = Mock(
            side_effect=lambda tenant, deltas, f: f())

        instance = models.Instance.create(
            self.context, self.name, self.flavor_id,
            self.image_id, self.databases, self.users,
            self.datastore, self.datastore_version,
            self.volume_size, self.backup_id,
            self.az, self.nics, self.configuration, properties={})
        self.addCleanup(DBInstance.find_by(id=instance.id).delete)

        db_info = DBInstance.find_by(id=instance.id)
        self.assertIsNone(db_info.properties)
        self.assertEqual({}, db_info.get_properties())
        status = models.InstanceServiceStatus.find_by(instance_id=instance.id)
        self.assertIsNone(models.SimpleInstance(
            self.context, db_info, status).extended_properties)

    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    @patch.object(task_api.API, 'create_instance')
    @patch.object(models.msg_partition, 'choose',
                  side_effect=exception.GuestMessagePartitionsFull(
                      zone='az'))
    def test_no_instance_when_every_partition_is_full(self, choose,
                                                      create_instance):
        self.backup.size = 0.2
        self.backup.save()
        models.run_with_quotas = Mock(
            side_effect=lambda tenant, deltas, f: f())
        before = DBInstance.find_all(name=self.name, deleted=False).count()

        self.assertRaises(
            exception.GuestMessagePartitionsFull, models.Instance.create,
            self.context, self.name, self.flavor_id,
            self.image_id, self.databases, self.users,
            self.datastore, self.datastore_version,
            self.volume_size, self.backup_id,
            self.az, self.nics, self.configuration)

        self.assertEqual(
            before, DBInstance.find_all(name=self.name, deleted=False).count())
        create_instance.assert_not_called()

    def test_exception_on_configuration_datastore_version_mismatch(self):
        configuration = models.Configuration.create(
            "configuration",
            "",
            self.tenant_id,
            self.datastore,
            # some random datastore version id
            str(uuid.uuid4()),
        )

        self.addCleanup(configuration.delete)

        exc = self.assertRaises(
            exception.ConfigurationDatastoreNotMatchInstance,
            models.Instance.create,
            self.context, self.name, self.flavor_id,
            self.image_id, self.databases, self.users,
            self.datastore, self.datastore_version,
            self.volume_size, None,
            self.az, self.nics, configuration.id
        )

        self.assertIn(
            "Datastore Version on Configuration",
            str(exc)
        )

    def test_no_exception_on_configuration_datastore_version_match(self):
        configuration = models.Configuration.create(
            "configuration",
            "",
            self.tenant_id,
            self.datastore,
            self.datastore_version.id,
        )

        self.addCleanup(configuration.delete)

        models.Instance.create(
            self.context, self.name, self.flavor_id,
            self.image_id, self.databases, self.users,
            self.datastore, self.datastore_version,
            self.volume_size, None,
            self.az, self.nics, configuration.id
        )


class TestInstanceUpgrade(trove_testtools.TestCase):
    """What an instance may be upgraded in place to, asked before its
    record takes the new version: the guest agent is cast to, and what it
    refuses is not seen by anyone.
    """

    def setUp(self):
        self.context = trove_testtools.TroveTestContext(self, is_admin=True)

        self.datastore = datastore_models.DBDatastore.create(
            id=str(uuid.uuid4()),
            name='test' + str(uuid.uuid4()),
            default_version_id=str(uuid.uuid4()))

        self.datastore_version1 = self._version(
            '11.4', id=self.datastore.default_version_id)
        self.datastore_version2 = self._version('12.3')

        self.safe_nova_client = clients.create_nova_client
        clients.create_nova_client = nova.fake_create_nova_client
        super(TestInstanceUpgrade, self).setUp()

    def tearDown(self):
        self.datastore.delete()
        self.datastore_version1.delete()
        self.datastore_version2.delete()
        clients.create_nova_client = self.safe_nova_client
        super(TestInstanceUpgrade, self).tearDown()

    def _version(self, version, manager='mariadb', image_id='image',
                 image_tags='trove-incus,fivetime', id=None):
        return datastore_models.DBDatastoreVersion.create(
            id=id or str(uuid.uuid4()),
            name='name' + str(uuid.uuid4()),
            version=version,
            image_id=image_id,
            image_tags=image_tags,
            packages=str(uuid.uuid4()),
            datastore_id=self.datastore.id,
            manager=manager,
            registry_ext="registry_ext",
            repl_strategy="repl_strategy",
            active=1)

    def _instance(self, version=None, task=InstanceTasks.NONE, **fields):
        """An instance at ``version`` (the first one by default), loaded."""
        db_info = DBInstance(
            task,
            id=str(uuid.uuid4()),
            name="TestUpgradeInstance",
            datastore_version_id=(version or self.datastore_version1).id,
            server_status='ACTIVE',
            **fields)
        db_info.set_task_status(task)
        db_info.save()
        self.addCleanup(db_info.delete)
        status = InstanceServiceStatus(
            ServiceStatuses.HEALTHY,
            id=str(uuid.uuid4()),
            instance_id=db_info.id)
        status.save()
        self.addCleanup(status.delete)
        nova = Mock()
        nova.servers.get.return_value = Mock(status='ACTIVE')
        with patch.object(clients, 'create_nova_client', return_value=nova):
            return models.load_instance(models.Instance, self.context,
                                        db_info.id)

    def _refused(self, instance, version, error=exception.BadRequest,
                 match=''):
        self.assertRaisesRegex(error, match, instance.upgrade, version)
        record = DBInstance.find_by(id=instance.id)
        self.assertEqual(instance.db_info.datastore_version_id,
                         record.datastore_version_id)

    @patch('trove.common.clients.create_neutron_client')
    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    @patch.object(task_api.API, 'upgrade')
    @patch('trove.tests.fakes.nova.LOG')
    def test_upgrade(self, mock_logging, task_upgrade, mock_neutron_client):
        instance = self._instance()

        instance.upgrade(self.datastore_version2)

        self.assertEqual(self.datastore_version2.id,
                         instance.db_info.datastore_version_id)
        self.assertEqual(InstanceTasks.UPGRADING,
                         instance.db_info.task_status)
        self.assertTrue(task_upgrade.called)

    @patch('trove.common.clients.create_neutron_client')
    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    @patch.object(task_api.API, 'upgrade')
    @patch('trove.tests.fakes.nova.LOG')
    def test_refused_upgrade_leaves_the_record(self, mock_logging,
                                               task_upgrade,
                                               mock_neutron_client):
        instance = self._instance(self.datastore_version2)

        self._refused(instance, self.datastore_version1,
                      match='cannot go back')

        record = DBInstance.find_by(id=instance.id)
        self.assertEqual(InstanceTasks.NONE, record.task_status)
        self.assertFalse(task_upgrade.called)

    @patch('trove.common.clients.create_neutron_client')
    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    @patch.object(task_api.API, 'upgrade')
    @patch('trove.tests.fakes.nova.LOG')
    def test_another_guest_image_is_refused(self, mock_logging, task_upgrade,
                                            mock_neutron_client):
        for other in (self._version('12.3', image_tags='trove-kata,fivetime'),
                      self._version('12.3', image_id='another')):
            self.addCleanup(other.delete)
            self._refused(self._instance(), other, match='another guest image')
        self.assertFalse(task_upgrade.called)

    @patch('trove.common.clients.create_neutron_client')
    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    @patch.object(task_api.API, 'upgrade')
    @patch('trove.tests.fakes.nova.LOG')
    def test_a_busy_instance_is_refused(self, mock_logging, task_upgrade,
                                        mock_neutron_client):
        instance = self._instance(task=InstanceTasks.RESIZING)

        self._refused(instance, self.datastore_version2,
                      error=exception.UnprocessableEntity,
                      match='not currently available')
        self.assertFalse(task_upgrade.called)

    @patch('trove.common.clients.create_neutron_client')
    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    @patch.object(task_api.API, 'upgrade')
    @patch('trove.tests.fakes.nova.LOG')
    def test_a_cluster_member_is_refused(self, mock_logging, task_upgrade,
                                         mock_neutron_client):
        instance = self._instance(cluster_id=str(uuid.uuid4()))

        self._refused(instance, self.datastore_version2,
                      match='member of a cluster')
        self.assertFalse(task_upgrade.called)

    @patch('trove.common.clients.create_neutron_client')
    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    @patch.object(task_api.API, 'upgrade')
    @patch('trove.tests.fakes.nova.LOG')
    def test_a_replica_and_its_primary_are_refused(self, mock_logging,
                                                   task_upgrade,
                                                   mock_neutron_client):
        primary = self._instance()
        replica = self._instance(slave_of_id=primary.id)

        self._refused(replica, self.datastore_version2, match='replicat')
        nova = Mock()
        nova.servers.get.return_value = Mock(status='ACTIVE')
        with patch.object(clients, 'create_nova_client', return_value=nova):
            primary = models.load_instance(models.Instance, self.context,
                                           primary.id)
        self._refused(primary, self.datastore_version2, match='replicat')
        self.assertFalse(task_upgrade.called)


class TestInstanceResizeVolume(trove_testtools.TestCase):
    """The API accepts the current size, the retry of a resize whose
    filesystem step failed, and nothing smaller.
    """

    def setUp(self):
        super(TestInstanceResizeVolume, self).setUp()
        self.context = trove_testtools.TroveTestContext(self, is_admin=True)
        self.datastore = datastore_models.DBDatastore.create(
            id=str(uuid.uuid4()),
            name='test' + str(uuid.uuid4()),
            default_version_id=str(uuid.uuid4()))
        self.addCleanup(self.datastore.delete)
        self.datastore_version = datastore_models.DBDatastoreVersion.create(
            id=self.datastore.default_version_id,
            name='name' + str(uuid.uuid4()),
            image_id='image',
            packages=str(uuid.uuid4()),
            datastore_id=self.datastore.id,
            manager='mysql',
            registry_ext='registry_ext',
            repl_strategy='repl_strategy',
            active=1)
        self.addCleanup(self.datastore_version.delete)
        self.safe_nova_client = clients.create_nova_client
        clients.create_nova_client = nova.fake_create_nova_client
        self.addCleanup(setattr, clients, 'create_nova_client',
                        self.safe_nova_client)

        db_info = DBInstance(
            InstanceTasks.NONE,
            id=str(uuid.uuid4()),
            name='TestResizeVolume',
            tenant_id=self.context.project_id,
            volume_size=2,
            datastore_version_id=self.datastore_version.id)
        db_info.set_task_status(InstanceTasks.NONE)
        db_info.save()
        self.addCleanup(db_info.delete)
        status = InstanceServiceStatus(ServiceStatuses.HEALTHY,
                                       id=str(uuid.uuid4()),
                                       instance_id=db_info.id)
        status.save()
        self.addCleanup(status.delete)
        # Loading asks the guest for its filesystem stats and Neutron for
        # the addresses; there is neither.
        with patch.object(models, 'load_guest_info'), \
                patch('trove.common.clients.create_neutron_client'), \
                patch('trove.tests.fakes.nova.LOG'):
            self.instance = models.load_instance(models.Instance,
                                                 self.context, db_info.id)

    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    @patch.object(task_api.API, 'resize_volume')
    @patch.object(models.Instance, 'validate_can_perform_action')
    def test_the_current_size_is_accepted(self, validate, resize_volume):
        with patch.object(models, 'run_with_quotas',
                          side_effect=lambda tenant, deltas, f, *args:
                          f(*args)) as run_with_quotas:
            self.instance.resize_volume(2)

        resize_volume.assert_called_once_with(2, self.instance.id)
        self.assertEqual({'volumes': 0}, run_with_quotas.call_args[0][1])

    def test_a_smaller_size_is_refused(self):
        self.assertRaisesRegex(exception.BadRequest,
                               'must not be smaller',
                               self.instance.resize_volume, 1)

    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    @patch.object(task_api.API, 'rebuild')
    def test_a_member_of_a_cluster_is_not_rebuilt(self, rebuild):
        for manager in ('vertica', 'mongodb', 'cassandra', 'mysql',
                        'redis'):
            self.instance.db_info.cluster_id = 'cluster-1'
            with patch.object(type(self.instance), 'datastore_version',
                              new_callable=PropertyMock) as version:
                version.return_value.manager = manager
                self.assertRaisesRegex(exception.BadRequest,
                                       'member of a cluster cannot be '
                                       'rebuilt',
                                       self.instance.rebuild, 'image-id')
        rebuild.assert_not_called()

    @patch.object(task_api.API, 'get_client', Mock(return_value=Mock()))
    @patch.object(task_api.API, 'rebuild')
    def test_a_single_instance_is_rebuilt(self, rebuild):
        self.instance.db_info.cluster_id = None
        self.instance.rebuild('image-id')
        rebuild.assert_called_once_with(self.instance.id, 'image-id')

    def _load(self):
        with patch.object(models, 'load_guest_info'), \
                patch('trove.common.clients.create_neutron_client'), \
                patch('trove.tests.fakes.nova.LOG'):
            return models.load_instance(models.Instance, self.context,
                                        self.instance.id)

    def test_a_resize_that_succeeds_hides_the_fault_of_one_that_failed(self):
        self.addCleanup(self._delete_fault)
        failed = ('Volume resize to 2G failed: the filesystem was not '
                  'grown; resize to 2G again to retry')
        models.save_instance_fault(self.instance.id, failed, 'details')
        instance = self._load()
        # Saved faults are wrapped for display.
        self.assertEqual(utils.format_output(failed), instance.fault.message)

        taskmanager_models.ResizeVolumeAction(instance, 2, 2)._clear_fault()

        self.assertIsNone(self._load().fault)

    def test_a_fault_after_a_cleared_one_is_shown(self):
        self.addCleanup(self._delete_fault)
        models.save_instance_fault(self.instance.id,
                                   'Volume resize to 2G failed: x', 'd')
        self._load().set_instance_fault_deleted()

        models.save_instance_fault(self.instance.id, 'Backup failed', 'd')

        self.assertEqual('Backup failed', self._load().fault.message)

    def _delete_fault(self):
        try:
            DBInstanceFault.find_by(instance_id=self.instance.id).delete()
        except exception.ModelNotFoundError:
            pass


class TestReplication(trove_testtools.TestCase):

    def setUp(self):

        self.datastore = datastore_models.DBDatastore.create(
            id=str(uuid.uuid4()),
            name='name' + str(uuid.uuid4()),
            default_version_id=str(uuid.uuid4()))

        self.datastore_version = datastore_models.DBDatastoreVersion.create(
            id=self.datastore.default_version_id,
            name='name' + str(uuid.uuid4()),
            image_id=str(uuid.uuid4()),
            packages=str(uuid.uuid4()),
            datastore_id=self.datastore.id,
            manager='mysql',
            registry_ext="registry_ext",
            repl_strategy="repl_strategy",
            active=1)

        self.databases = []

        self.users = []

        self.master = DBInstance(
            InstanceTasks.NONE,
            id=str(uuid.uuid4()),
            name="TestMasterInstance",
            datastore_version_id=self.datastore_version.id,
            flavor_id=str(uuid.uuid4()),
            volume_size=2)
        self.master.set_task_status(InstanceTasks.NONE)
        self.master.save()
        self.master_status = InstanceServiceStatus(
            ServiceStatuses.RUNNING,
            id=str(uuid.uuid4()),
            instance_id=self.master.id)
        self.master_status.save()

        self.safe_nova_client = clients.create_nova_client
        clients.create_nova_client = nova.fake_create_nova_client

        self.swift_verify_patch = patch.object(models.Backup,
                                               'verify_swift_auth_token')
        self.addCleanup(self.swift_verify_patch.stop)
        self.swift_verify_patch.start()

        super(TestReplication, self).setUp()

    def tearDown(self):
        self.master.delete()
        self.master_status.delete()
        self.datastore.delete()
        self.datastore_version.delete()
        clients.create_nova_client = self.safe_nova_client
        super(TestReplication, self).tearDown()

    @patch('trove.instance.models.LOG')
    def test_replica_with_invalid_slave_of_id(self, mock_logging):
        self.assertRaises(exception.NotFound,
                          Instance.create,
                          None, 'name', 1, "UUID", [], [], self.datastore,
                          self.datastore_version, 2,
                          None, slave_of_id=str(uuid.uuid4()))


class TestInstanceActionValidation(trove_testtools.TestCase):

    def setUp(self):
        super(TestInstanceActionValidation, self).setUp()
        self.context = trove_testtools.TroveTestContext(self)
        self.db_info = Mock(
            id='instance-id',
            cluster_id=None,
            datastore_version_id=None,
            server_status='ACTIVE',
            task_status=InstanceTasks.NONE,
        )
        self.service_status = InstanceServiceStatus(
            ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT)
        self.instance = Instance(
            self.context, self.db_info, Mock(), self.service_status)

    @patch.object(backup_models.Backup, 'running', return_value=False)
    def test_validation_reports_datastore_service_status(
            self, mock_backup_running):
        with patch.object(models, 'LOG') as mock_log:
            error = self.assertRaises(
                exception.UnprocessableEntity,
                self.instance.validate_can_perform_action)

        self.assertIn(
            '(datastore service status was guestagent error)', str(error))
        mock_backup_running.assert_not_called()
        mock_log.error.assert_called_once()

    @patch.object(backup_models.Backup, 'running', return_value=False)
    def test_validation_allows_additional_service_status(
            self, mock_backup_running):
        self.instance.validate_can_perform_action(
            allowed_service_statuses=(
                ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT,
            )
        )

        mock_backup_running.assert_called_once_with(self.instance.id)

    def test_restart_validation_allows_guestagent_timeout_status(self):
        with patch.object(
                self.instance, 'validate_can_perform_action') as mock_validate:
            self.instance.validate_can_perform_restart()

        mock_validate.assert_called_once_with(
            allowed_service_statuses=(
                ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT,
            )
        )

    def test_restart_uses_restart_validation(self):
        with (
            patch.object(self.instance, 'validate_can_perform_restart')
            as mock_validate,
            patch.object(self.instance, 'update_db') as mock_update_db,
            patch.object(self.instance, 'set_servicestatus_restart')
            as mock_set_restart,
            patch.object(task_api, 'API') as mock_task_api,
        ):
            self.instance.restart()

        mock_validate.assert_called_once_with()
        mock_update_db.assert_called_once_with(
            task_status=InstanceTasks.REBOOTING)
        mock_set_restart.assert_called_once_with()
        mock_task_api.return_value.restart.assert_called_once_with(
            self.instance.id)

    @patch.object(models, 'load_simple_instance_addresses')
    @patch.object(models, 'load_simple_instance_server_status')
    @patch.object(InstanceServiceStatus, 'find_by')
    @patch.object(models, 'get_db_info')
    @patch.object(models, 'LOG')
    def test_action_load_uses_expired_heartbeat_status(
            self, mock_log, mock_get_db_info, mock_find_status,
            mock_load_server_status, mock_load_addresses):
        service_status = InstanceServiceStatus(ServiceStatuses.HEALTHY)
        service_status.is_uptodate = Mock(return_value=False)
        service_status.save = Mock()
        mock_get_db_info.return_value = self.db_info
        mock_find_status.return_value = service_status

        instance = models.load_instance(
            Instance, self.context, self.db_info.id)

        self.assertEqual(
            ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT,
            instance.datastore_status.status)
        service_status.save.assert_not_called()
        mock_log.warning.assert_called_once()


def trivial_key_function(id):
    return id * id


class TestInstanceKeyCaching(trove_testtools.TestCase):

    def setUp(self):
        super(TestInstanceKeyCaching, self).setUp()

    def tearDown(self):
        super(TestInstanceKeyCaching, self).tearDown()

    def test_basic_caching(self):
        keycache = instance_encryption_key_cache(trivial_key_function, 5)
        self.assertEqual(keycache[5], 25)
        self.assertEqual(keycache[5], 25)
        self.assertEqual(keycache[25], 625)

    def test_caching(self):
        keyfn = Mock(return_value=123)
        keycache = instance_encryption_key_cache(keyfn, 5)
        self.assertEqual(keycache[5], 123)
        self.assertEqual(keyfn.call_count, 1)
        self.assertEqual(keycache[5], 123)
        self.assertEqual(keyfn.call_count, 1)
        self.assertEqual(keycache[6], 123)
        self.assertEqual(keyfn.call_count, 2)
        self.assertEqual(keycache[7], 123)
        self.assertEqual(keyfn.call_count, 3)
        self.assertEqual(keycache[8], 123)
        self.assertEqual(keyfn.call_count, 4)
        self.assertEqual(keycache[9], 123)
        self.assertEqual(keyfn.call_count, 5)
        self.assertEqual(keycache[10], 123)
        self.assertEqual(keyfn.call_count, 6)
        self.assertEqual(keycache[10], 123)
        self.assertEqual(keyfn.call_count, 6)
        self.assertEqual(keycache[5], 123)
        self.assertEqual(keyfn.call_count, 7)

    def test_caching_none(self):
        # An instance made without a key (secure RPC messaging off then)
        # never gets one later: no is an answer too.
        keyfn = Mock(return_value=None)
        keycache = instance_encryption_key_cache(keyfn, 5)
        self.assertIsNone(keycache[30])
        self.assertEqual(keyfn.call_count, 1)
        self.assertIsNone(keycache[30])
        self.assertEqual(keyfn.call_count, 1)

    def test_least_recently_used_goes(self):
        keyfn = Mock(side_effect=lambda i: i * 2)
        keycache = instance_encryption_key_cache(keyfn, 3)
        for i in (1, 2, 3):
            keycache[i]
        keycache[1]           # 2 is now the least recently used
        keycache[4]           # evicts 2
        self.assertEqual(4, keyfn.call_count)
        keycache[1]
        keycache[3]
        self.assertEqual(4, keyfn.call_count)
        self.assertEqual(4, keycache[2])
        self.assertEqual(5, keyfn.call_count)

    def test_bytes_kept_as_text(self):
        keycache = instance_encryption_key_cache(Mock(return_value=b'k'), 2)
        self.assertEqual('k', keycache['x'])

    def test_size_from_the_configuration(self):
        cfg.CONF.set_override('instance_cache_size', 2)
        self.addCleanup(cfg.CONF.clear_override, 'instance_cache_size')
        keyfn = Mock(side_effect=lambda i: i)
        keycache = instance_encryption_key_cache(keyfn)
        for i in (1, 2, 3, 1):
            keycache[i]
        # 1 was evicted by 3 and looked up again.
        self.assertEqual(4, keyfn.call_count)


class TestDetailInstance(trove_testtools.TestCase):
    def setUp(self):
        super(TestDetailInstance, self).setUp()
        self.context = trove_testtools.TroveTestContext(self)
        db_info = DBInstance(
            InstanceTasks.NONE, name="TestInstance")
        db_info.id = '1'
        db_info.datastore_version_id = None
        db_info.server_status = 'ACTIVE'
        self.instance = DetailInstance(
            self.context, db_info, InstanceServiceStatus(
                ServiceStatuses.HEALTHY))
        self.instance.context = self.context

        self.backup_running_patcher = patch.object(
            backup_models.Backup,
            'running',
            Mock(return_value=False)
        )
        self.backup_running_patcher.start()
        self.addCleanup(self.backup_running_patcher.stop)

        self.guest_client_patcher = patch(
            'trove.common.clients.create_guest_client'
        )
        self.guest_client_mock = self.guest_client_patcher.start()
        self.addCleanup(self.guest_client_patcher.stop)

    def tearDown(self):
        super(TestDetailInstance, self).tearDown()

    def test_load_guest_info_used_percent(self):
        client = Mock()
        client.get_volume_info.return_value = {
            'total_blocks': 249195, 'free_blocks': 229099,
            'avail_blocks': 211896, 'total': 0.95, 'used': 0.08
        }
        self.guest_client_mock.return_value = client

        instance = models.load_guest_info(self.instance, self.context, None)
        self.assertEqual(instance.volume_used_percent, 8.66)

    def test_load_guest_info_mgr_extra_info(self):
        client = Mock()
        client.get_volume_info.return_value = {
            'used': 0.01,
            'total': 1,
            'mgr_extra_info': {'test': 'value'}
        }
        self.guest_client_mock.return_value = client

        instance = models.load_guest_info(self.instance, self.context, None)
        self.assertEqual(instance.mgr_extra_info['test'], 'value')

    def test_load_guest_info_backwards_compat(self):
        client = Mock()
        client.get_volume_info.return_value = {
            'block_size': 4096, 'total_blocks': 249195, 'free_blocks': 229099,
            'total': 0.95, 'free': 938389504, 'used': 0.08
        }
        self.guest_client_mock.return_value = client

        instance = models.load_guest_info(self.instance, self.context, None)
        self.assertEqual(instance.volume_used, 0.08)
        self.assertEqual(instance.volume_total, 0.95)
        self.assertIsNone(instance.volume_used_percent)
        self.assertIsNone(instance.mgr_extra_info, None)

    def test_load_guest_info_skipped_while_deleting(self):
        db_info = DBInstance(InstanceTasks.DELETING, name="TestInstance")
        db_info.id = '1'
        db_info.datastore_version_id = None
        db_info.server_status = 'ACTIVE'
        instance = DetailInstance(
            self.context, db_info,
            InstanceServiceStatus(ServiceStatuses.HEALTHY))
        instance.context = self.context
        self.assertEqual(InstanceStatus.SHUTDOWN, instance.status)

        instance = models.load_guest_info(instance, self.context, None)

        self.guest_client_mock.assert_not_called()
        self.assertIsNone(instance.volume_used)
        self.assertIsNone(instance.volume_total)


class TestInstanceAddresses(trove_testtools.TestCase):
    """The addresses of an instance's user ports, IPv6 ones included, the
    IPv4 ones first.
    """

    def _addresses(self, fixed_ips, fips=()):
        port = {'id': 'port-1', 'network_id': 'net-1',
                'fixed_ips': [{'ip_address': a} for a in fixed_ips]}
        mgmt = {'id': 'port-0', 'network_id': 'mgmt',
                'fixed_ips': [{'ip_address': '192.168.254.5'}]}
        db_info = Mock()
        self.patch_conf_property('management_networks', ['mgmt'])
        with patch.object(models.clients, 'create_neutron_client'), \
                patch.object(models.neutron, 'get_instance_ports',
                             return_value=[mgmt, port]), \
                patch.object(models.neutron, 'get_port_fips',
                             return_value=[{'floating_ip_address': f}
                                           for f in fips]):
            models.load_simple_instance_addresses(Mock(), db_info)
        self.assertEqual(['port-1'], db_info.ports)
        return [(a['address'], a['type']) for a in db_info.addresses]

    def test_a_dual_stack_port(self):
        self.assertEqual(
            [('10.0.0.5', 'private'), ('fd00::5', 'private')],
            self._addresses(['fd00::5', '10.0.0.5']))

    def test_an_ipv6_only_port(self):
        self.assertEqual([('fd00::5', 'private')],
                         self._addresses(['fd00::5']))

    def test_the_floating_ip_last(self):
        self.assertEqual(
            [('10.0.0.5', 'private'), ('fd00::5', 'private'),
             ('172.24.5.10', 'public')],
            self._addresses(['10.0.0.5', 'fd00::5'], fips=['172.24.5.10']))


class ClusterMembersAtTheSameTimeTest(trove_testtools.TestCase):
    """The members of a cluster are loaded at the same time."""

    def _rows(self, db_instance, *ids):
        db_instance.find_all.return_value.all.return_value = [
            mock.Mock(id=i) for i in ids]

    @mock.patch.object(models, 'load_any_instance')
    @mock.patch.object(models, 'DBInstance')
    def test_every_member_is_under_way_before_one_is_loaded(
            self, db_instance, load):
        self._rows(db_instance, 'i1', 'i2', 'i3')
        together = threading.Barrier(3, timeout=10)

        def loaded(context, instance_id, load_server=True):
            # Passes once every member's load is under way.
            together.wait()
            return (instance_id, load_server)
        load.side_effect = loaded
        self.assertEqual(
            [('i1', False), ('i2', False), ('i3', False)],
            models.Instances.load_all_by_cluster_id('ctx', 'c1',
                                                    load_servers=False))
        db_instance.find_all.assert_called_once_with(cluster_id='c1',
                                                     deleted=False)

    @mock.patch.object(models, 'load_any_instance')
    @mock.patch.object(models, 'DBInstance')
    def test_a_member_that_is_gone_is_left_out(self, db_instance, load):
        self._rows(db_instance, 'i1', 'i2', 'i3')
        load.side_effect = self._gone_i2
        self.assertEqual(['i1', 'i3'],
                         models.Instances.load_all_by_cluster_id('ctx', 'c1'))

    @staticmethod
    def _gone_i2(context, instance_id, load_server=True):
        if instance_id == 'i2':
            raise exception.NotFound()
        return instance_id

    @mock.patch.object(models, 'load_any_instance', return_value='one')
    @mock.patch.object(models, 'DBInstance')
    def test_one_member(self, db_instance, load):
        self._rows(db_instance, 'i1')
        self.assertEqual(['one'],
                         models.Instances.load_all_by_cluster_id('ctx', 'c1'))
