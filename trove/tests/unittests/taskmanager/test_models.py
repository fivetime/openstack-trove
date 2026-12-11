#    Copyright 2012 OpenStack Foundation
#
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
import os

from tempfile import NamedTemporaryFile
from unittest import mock
from unittest.mock import call
from unittest.mock import MagicMock
from unittest.mock import Mock
from unittest.mock import patch
from unittest.mock import PropertyMock

import cinderclient.v3.client as cinderclient
import neutronclient.v2_0.client as neutronclient
import novaclient.v2.flavors
import novaclient.v2.servers

from cinderclient import exceptions as cinder_exceptions
from cinderclient.v3 import volumes as cinderclient_volumes
from novaclient import exceptions as nova_exceptions
from oslo_config import cfg
from oslo_db import exception as db_exception
from oslo_utils import units
from swiftclient.client import ClientException
from testtools.matchers import Equals
from testtools.matchers import Is

import trove.backup.models
import trove.common.context
import trove.common.template as template
import trove.db.models
import trove.guestagent.api

from trove.backup import models as backup_models
from trove.backup import state
from trove.common import exception
from trove.common.exception import GuestError
from trove.common.exception import GuestTimeout
from trove.common.exception import PollTimeOut
from trove.common.exception import TroveError
from trove.common import timeutils
from trove.common import utils
from trove.datastore import models as datastore_models
from trove.extensions.common import models as common_models
from trove.instance.models import BaseInstance
from trove.instance.models import DBInstance
from trove.instance.models import InstanceServiceStatus
from trove.instance.models import InstanceStatus
from trove.instance.service_status import ServiceStatuses
from trove.instance.tasks import InstanceTasks
from trove import rpc
from trove.taskmanager import models as taskmanager_models
from trove.tests.unittests import trove_testtools

INST_ID = 'dbinst-id-1'
VOLUME_ID = 'volume-id-1'


class FakeOptGroup(object):

    def __init__(self, tcp_ports=['3306', '3301-3307'],
                 udp_ports=[], icmp=False):
        self.tcp_ports = tcp_ports
        self.udp_ports = udp_ports
        self.icmp = icmp


class fake_Server(object):

    def __init__(self):
        self.id = None
        self.name = None
        self.image_id = None
        self.flavor_id = None
        self.files = None
        self.userdata = None
        self.meta = None
        self.block_device_mapping_v2 = None
        self.status = 'HEALTHY'
        self.key_name = None


class fake_ServerManager(object):

    def create(self, name, image_id, flavor_id, files, userdata,
               block_device_mapping_v2=None,
               availability_zone=None,
               nics=None, config_drive=False,
               scheduler_hints=None, key_name=None, meta=None,
               tags=None):
        server = fake_Server()
        server.id = "server_id"
        server.name = name
        server.image_id = image_id
        server.flavor_id = flavor_id
        server.files = files
        server.userdata = userdata
        server.block_device_mapping_v2 = block_device_mapping_v2
        server.availability_zone = availability_zone
        server.nics = nics
        server.key_name = key_name
        server.meta = meta
        server.tags = tags
        return server


class fake_nova_client(object):

    def __init__(self):
        self.servers = fake_ServerManager()


class fake_InstanceServiceStatus(object):

    _instance = None

    def __init__(self):
        self.deleted = False
        self.status = None
        pass

    def set_status(self, status):
        self.status = status
        pass

    def get_status(self):
        return self.status

    @classmethod
    def find_by(cls, **kwargs):
        if not cls._instance:
            cls._instance = fake_InstanceServiceStatus()
        return cls._instance

    def save(self):
        pass

    def delete(self):
        self.deleted = True
        pass

    def is_deleted(self):
        return self.deleted


class fake_DBInstance(object):

    _instance = None

    def __init__(self):
        self.deleted = False
        pass

    @classmethod
    def find_by(cls, **kwargs):
        if not cls._instance:
            cls._instance = fake_DBInstance()
        return cls._instance

    def set_task_status(self, status):
        self.status = status
        pass

    def get_task_status(self):
        return self.status

    def save(self):
        pass

    def delete(self):
        self.deleted = True
        pass

    def is_deleted(self):
        return self.deleted


class BaseFreshInstanceTasksTest(trove_testtools.TestCase):

    def setUp(self):
        super(BaseFreshInstanceTasksTest, self).setUp()
        mock_instance = patch('trove.instance.models.FreshInstance')
        mock_instance.start()
        self.addCleanup(mock_instance.stop)
        mock_instance.id = Mock(return_value='instance_id')
        mock_instance.tenant_id = Mock(return_value="tenant_id")
        mock_instance.hostname = Mock(return_value="hostname")
        mock_instance.name = Mock(return_value='name')
        mock_instance.nova_client = Mock(
            return_value=fake_nova_client())
        mock_datastore_v = patch(
            'trove.datastore.models.DatastoreVersion')
        mock_datastore_v.start()
        self.addCleanup(mock_datastore_v.stop)
        mock_datastore = patch(
            'trove.datastore.models.Datastore')
        mock_datastore.start()
        self.addCleanup(mock_datastore.stop)

        taskmanager_models.FreshInstanceTasks.nova_client = fake_nova_client()
        self.orig_ISS_find_by = InstanceServiceStatus.find_by
        self.orig_DBI_find_by = DBInstance.find_by
        self.userdata = "hello moto"
        self.guestconfig_content = "guest config"
        with NamedTemporaryFile(mode="w", suffix=".cloudinit",
                                delete=False) as f:
            self.cloudinit = f.name
            f.write(self.userdata)
        with NamedTemporaryFile(mode="w", delete=False) as f:
            self.guestconfig = f.name
            f.write(self.guestconfig_content)
        self.freshinstancetasks = taskmanager_models.FreshInstanceTasks(
            None, MagicMock(), None, None)
        self.freshinstancetasks.context = trove.common.context.TroveContext(
            user_id='test_user')
        # On the default guest message partition.
        self.freshinstancetasks.db_info.message_partition = None
        # Created without extended properties.
        self.freshinstancetasks.db_info.get_properties.return_value = {}
        # Neither a member nor a replica: of no frozen group.
        self.freshinstancetasks.db_info.cluster_id = None
        self.freshinstancetasks.db_info.slave_of_id = None
        # Real-looking ids: the Nova tags built from them must stay within
        # Nova's 60 characters limit.
        self.freshinstancetasks.db_info.tenant_id = (
            '0a1b2c3d4e5f60718293a4b5c6d7e8f9')
        self.freshinstancetasks.db_info.id = (
            '2a3b4c5d-6e7f-4a8b-9c0d-1e2f3a4b5c6d')

    def tearDown(self):
        super(BaseFreshInstanceTasksTest, self).tearDown()
        os.remove(self.cloudinit)
        os.remove(self.guestconfig)
        InstanceServiceStatus.find_by = self.orig_ISS_find_by
        DBInstance.find_by = self.orig_DBI_find_by


class FreshInstanceTasksTest(BaseFreshInstanceTasksTest):

    def _replication_snapshot(self, manager):
        """Ask for a replica's snapshot of a source with a backup already;
        return what the source was asked to snapshot.
        """
        master = MagicMock()
        master.backup_required_for_replication.return_value = True
        master.datastore_version.manager = manager
        master.get_replication_snapshot.return_value = {'dataset': {}}
        last = MagicMock(id='last-backup-id')
        with patch.object(taskmanager_models.BuiltInstanceTasks, 'load',
                          return_value=master), \
                patch.object(taskmanager_models.Backup,
                             'get_last_completed',
                             return_value=last) as get_last, \
                patch.object(taskmanager_models.Backup, 'get_by_id',
                             return_value=MagicMock(location='loc',
                                                    checksum='sum')), \
                patch.object(taskmanager_models.DBBackup, 'create',
                             return_value=MagicMock(id='snapshot-id')), \
                patch.object(taskmanager_models.clients, 'swift_client'), \
                patch.object(self.freshinstancetasks,
                             '_render_replica_config'):
            self.freshinstancetasks.get_replication_master_snapshot(
                self.freshinstancetasks.context, 'source-id', MagicMock())
        snapshot_info = master.get_replication_snapshot.call_args[0][0]
        return snapshot_info, get_last

    def test_secgroup_ports_of_a_single_instance_and_a_member(self):
        tcp, udp = taskmanager_models.secgroup_ports('vertica')
        self.assertEqual({5433}, {p for r in tcp for p in r})
        self.assertEqual([], udp)
        tcp, udp = taskmanager_models.secgroup_ports('vertica', 'c1')
        self.assertEqual({5433, 5434, 4803, 5554, 8443},
                         {p for r in tcp for p in r})
        self.assertEqual({4803, 4804, 5433}, {p for r in udp for p in r})
        # A PostgreSQL member: its own port, the ready port of the
        # primary and the read port of a standby; a single instance its
        # own alone.
        tcp, udp = taskmanager_models.secgroup_ports('postgresql', 'c1')
        self.assertEqual({5432, 5433, 5434}, {p for r in tcp for p in r})
        tcp, udp = taskmanager_models.secgroup_ports('postgresql')
        self.assertEqual([[5432]], [list(r) for r in tcp])
        # A Group Replication member also its group communication port
        # and the ready port the load balancer checks.
        tcp, udp = taskmanager_models.secgroup_ports('mysql', 'c1')
        self.assertEqual({3306, 33061, 3307}, {p for r in tcp for p in r})
        tcp, udp = taskmanager_models.secgroup_ports('mysql')
        self.assertEqual({3306}, {p for r in tcp for p in r})

    def test_replication_snapshot_incremental_when_supported(self):
        snapshot_info, get_last = self._replication_snapshot('mysql')
        get_last.assert_called_once()
        self.assertEqual('last-backup-id', snapshot_info['parent_id'])
        self.assertIn('parent', snapshot_info)

    def test_replication_snapshot_full_without_incremental_driver(self):
        # A Valkey or KeyDB source with a backup already: the snapshot
        # used to be incremental, and the backup container failed on it.
        for manager in ('redis', 'valkey', 'keydb'):
            snapshot_info, get_last = self._replication_snapshot(manager)
            get_last.assert_not_called()
            self.assertIsNone(snapshot_info['parent_id'], manager)
            self.assertNotIn('parent', snapshot_info, manager)

    def test_create_instance_userdata(self):
        cloudinit_location = os.path.dirname(self.cloudinit)
        datastore_manager = os.path.splitext(os.path.basename(self.
                                                              cloudinit))[0]

        cfg.CONF.set_override('cloudinit_location', cloudinit_location)

        server = self.freshinstancetasks._create_server(
            None, None, datastore_manager, None, None, None)

        self.assertEqual(server.userdata, self.userdata)

    def test_create_instance_with_keypair(self):
        cfg.CONF.set_override('nova_keypair', 'fake_keypair')

        server = self.freshinstancetasks._create_server(
            None, None, None, None, None, None)

        self.assertEqual('fake_keypair', server.key_name)

    def test_a_server_made_for_no_user_tells_none(self):
        # The repair's new server: no user's request behind it, and Nova
        # refuses a metadata value that is not a string.
        self.freshinstancetasks.context = trove.common.context.TroveContext(
            project_id='project-1', is_admin=True)
        server = self.freshinstancetasks._create_server(
            None, None, None, None, None, None)
        self.assertNotIn('trove_user_id', server.meta)
        self.assertIn('trove_instance_id', server.meta)
        self.assertFalse([t for t in server.tags
                          if t.startswith('trove_user_id')])

    def test_create_instance_prepare_cloud_config(self):
        files = {"/tmp/fake_file": "fake text"}
        user_data = self.freshinstancetasks.prepare_cloud_config(files)
        self.assertTrue(user_data.startswith('#cloud-config'))

    def test_create_instance_combine_cloudinit_userdata(self):
        cloudcfg = """
        #cloud-config
        write_files:
          - path: /etc/myconfig.conf
            content: This is the content of the file.
            owner: root:root
            encoding: b64
        """
        userdata = """
        #cloud-config
        run_command:
             - echo "hello world"
        """
        cloudinit = self.freshinstancetasks.combine_cloudinit_userdata(
            cloudcfg, userdata)
        self.assertTrue(cloudinit.startswith('#cloud-config'))
        self.assertEqual(cloudinit.count('cloud-config'), 1)

    @patch.object(DBInstance, 'get_by')
    def test_create_instance_guestconfig(self, patch_get_by):
        cfg.CONF.set_override('network_isolation', False, group='network')
        self.addCleanup(cfg.CONF.clear_override, 'network_isolation',
                        group='network')
        cfg.CONF.set_override('guest_config', self.guestconfig)
        cfg.CONF.set_override('guest_info', 'guest_info.conf')
        cfg.CONF.set_override('injected_config_location', '/etc/trove/conf.d')
        cfg.CONF.set_override('docker_insecure_registries',
                              '127.0.0.1:4000,127.0.0.1:5000')

        # execute
        files = self.freshinstancetasks.get_injected_files("test", 'test')
        # verify
        self.assertIn('/etc/trove/conf.d/guest_info.conf', files)
        self.assertIn('/etc/trove/conf.d/trove-guestagent.conf', files)
        self.assertEqual(
            self.guestconfig_content,
            files['/etc/trove/conf.d/trove-guestagent.conf'])
        deamon_json = json.loads(files.get('/etc/docker/daemon.json'))
        self.assertIn('127.0.0.1:4000', deamon_json.get('insecure-registries'))
        self.assertIn('127.0.0.1:5000', deamon_json.get('insecure-registries'))

    @patch.object(DBInstance, 'get_by')
    def test_create_instance_guestconfig_on_partition(self, patch_get_by):
        # An instance on a guest message partition gets the partition's
        # broker as its guest agent's transport_url.
        from trove.common import message_partition
        cfg.CONF.set_override('network_isolation', False, group='network')
        self.addCleanup(cfg.CONF.clear_override, 'network_isolation',
                        group='network')
        with open(self.guestconfig, 'w') as f:
            f.write("[DEFAULT]\n"
                    "transport_url = rabbit://trove:pw@default-lb/trove\n"
                    "debug = True\n")
        cfg.CONF.set_override('guest_config', self.guestconfig)
        cfg.CONF.set_override('guest_info', 'guest_info.conf')
        cfg.CONF.set_override('injected_config_location', '/etc/trove/conf.d')
        cfg.CONF.set_override('guest_message_partitions', ['p2'])
        self.addCleanup(cfg.CONF.clear_override, 'guest_message_partitions')
        message_partition._register('p2')
        group = message_partition.GROUP_PREFIX + 'p2'
        for name, value in [
                ('transport_url', 'rabbit://trove:pw@p2-0:5672/trove'),
                ('guest_transport_url', 'rabbit://trove:pw@p2-lb:5672/trove')]:
            cfg.CONF.set_override(name, value, group=group)
            self.addCleanup(cfg.CONF.clear_override, name, group=group)
        self.freshinstancetasks.db_info.message_partition = 'p2'

        files = self.freshinstancetasks.get_injected_files("test", 'test')

        conf = files['/etc/trove/conf.d/trove-guestagent.conf']
        self.assertIn('transport_url = rabbit://trove:pw@p2-lb:5672/trove',
                      conf)
        self.assertNotIn('default-lb', conf)
        self.assertIn('debug = True', conf)

    @patch.object(DBInstance, 'get_by')
    def test_create_instance_guestconfig_compat(self, patch_get_by):
        cfg.CONF.set_override('network_isolation', False, group='network')
        self.addCleanup(cfg.CONF.clear_override, 'network_isolation',
                        group='network')
        cfg.CONF.set_override('guest_config', self.guestconfig)
        cfg.CONF.set_override('guest_info', '/etc/guest_info')
        cfg.CONF.set_override('injected_config_location', '/etc')

        # execute
        files = self.freshinstancetasks.get_injected_files("test", 'test')
        # verify
        self.assertIn('/etc/guest_info', files)
        self.assertIn('/etc/trove-guestagent.conf', files)
        self.assertEqual(
            self.guestconfig_content,
            files['/etc/trove-guestagent.conf'])
        self.assertFalse(files.get('/etc/docker/daemon.json'))

    def test_create_instance_with_az_kwarg(self):
        # execute
        server = self.freshinstancetasks._create_server(
            None, None, None, None, availability_zone='nova', nics=None)
        # verify
        self.assertIsNotNone(server)

    def test_create_instance_with_az(self):
        # execute
        server = self.freshinstancetasks._create_server(
            None, None, None, None, 'nova', None)
        # verify
        self.assertIsNotNone(server)

    def test_create_instance_with_az_none(self):
        # execute
        server = self.freshinstancetasks._create_server(
            None, None, None, None, None, None)
        # verify
        self.assertIsNotNone(server)

    @patch.object(taskmanager_models.FreshInstanceTasks, 'hostname',
                  new_callable=PropertyMock,
                  return_value='fake-hostname')
    @patch.object(taskmanager_models.FreshInstanceTasks, 'name',
                  new_callable=PropertyMock,
                  return_value='fake-name')
    def test_servers_create_block_device_mapping_v2(self,
                                                    mock_hostname,
                                                    mock_name):
        # This testcase is to test create_server with config_drive=True.
        # We need set use_nova_server_config_drive True explicitly
        # because use_nova_server_config_drive becomes False since Yoga
        cfg.CONF.set_override('use_nova_server_config_drive', True)
        self.freshinstancetasks.prepare_userdata = Mock(return_value=None)
        mock_nova_client = self.freshinstancetasks.nova_client = Mock()
        mock_servers_create = mock_nova_client.servers.create
        self.freshinstancetasks._create_server('fake-flavor', 'fake-image',
                                               'mysql', None, None, None)
        meta = {'trove_project_id': self.freshinstancetasks.tenant_id,
                'trove_user_id': 'test_user',
                'trove_instance_id': self.freshinstancetasks.id}
        tags = ['trove_instance', 'trove_mysql'] + [
            f"{key}_{value}" for key, value in meta.items()
        ]
        mock_servers_create.assert_called_with(
            'fake-name', 'fake-image',
            'fake-flavor', files={},
            userdata=None,
            block_device_mapping_v2=None,
            availability_zone=None,
            nics=None,
            config_drive=True,
            scheduler_hints=None,
            key_name=None,
            meta=meta,
            tags=tags,
        )

    @patch.object(taskmanager_models.FreshInstanceTasks, 'hostname',
                  new_callable=PropertyMock,
                  return_value='fake-hostname')
    @patch.object(taskmanager_models.FreshInstanceTasks, 'name',
                  new_callable=PropertyMock,
                  return_value='fake-name')
    def test_servers_create_block_device_mapping_v2_since_yoga(
            self, mock_hostname, mock_name):

        # This testcase is for testing with config_drive=False.
        self.freshinstancetasks.prepare_userdata = Mock(
            return_value="#cloud-config\nwrite_files:\n")
        mock_nova_client = self.freshinstancetasks.nova_client = Mock()
        mock_servers_create = mock_nova_client.servers.create
        self.freshinstancetasks._create_server('fake-flavor', 'fake-image',
                                               'mysql', None, None, None)
        meta = {'trove_project_id': self.freshinstancetasks.tenant_id,
                'trove_user_id': 'test_user',
                'trove_instance_id': self.freshinstancetasks.id}
        tags = ['trove_instance', 'trove_mysql'] + [
            f"{key}_{value}" for key, value in meta.items()
        ]

        userdata = self.freshinstancetasks.prepare_userdata('mysql')
        userdata = userdata + \
            self.freshinstancetasks.prepare_cloud_config({})
        mock_servers_create.assert_called_with(
            'fake-name', 'fake-image',
            'fake-flavor', files={},
            userdata=userdata,
            block_device_mapping_v2=None,
            availability_zone=None,
            nics=None,
            config_drive=False,
            scheduler_hints=None,
            key_name=None,
            meta=meta,
            tags=tags,
        )

    @patch.object(taskmanager_models.FreshInstanceTasks, 'hostname',
                  new_callable=PropertyMock,
                  return_value='fake-hostname')
    @patch.object(taskmanager_models.FreshInstanceTasks, 'name',
                  new_callable=PropertyMock,
                  return_value='fake-name')
    def test_servers_create_federated_user_tags(self, mock_hostname,
                                                mock_name):
        # Federated users have 64 characters long ids, the resulting
        # trove_user_id_<id> tag is longer than what Nova accepts.
        user_id = 'a' * 64
        self.freshinstancetasks.context = trove.common.context.TroveContext(
            user_id=user_id)
        self.freshinstancetasks.prepare_userdata = Mock(return_value=None)
        mock_nova_client = self.freshinstancetasks.nova_client = Mock()
        mock_servers_create = mock_nova_client.servers.create
        self.freshinstancetasks._create_server('fake-flavor', 'fake-image',
                                               'mysql', None, None, None)
        kwargs = mock_servers_create.call_args.kwargs
        # The metadata keeps the user id, only the tag is left out.
        self.assertEqual(user_id, kwargs['meta']['trove_user_id'])
        self.assertEqual(
            ['trove_instance', 'trove_mysql',
             f'trove_project_id_{self.freshinstancetasks.tenant_id}',
             f'trove_instance_id_{self.freshinstancetasks.id}'],
            kwargs['tags'])
        for tag in kwargs['tags']:
            self.assertLessEqual(len(tag), 60)

    @patch.object(InstanceServiceStatus, 'find_by',
                  return_value=fake_InstanceServiceStatus.find_by())
    @patch.object(DBInstance, 'find_by',
                  return_value=fake_DBInstance.find_by())
    @patch('trove.taskmanager.models.LOG')
    def test_update_status_of_instance_failure(
            self, mock_logging, dbi_find_by_mock, iss_find_by_mock):
        self.freshinstancetasks.update_statuses_on_time_out()
        self.assertEqual(ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT,
                         fake_InstanceServiceStatus.find_by().get_status())
        self.assertEqual(InstanceTasks.BUILDING_ERROR_TIMEOUT_GA,
                         fake_DBInstance.find_by().get_task_status())

    @patch.object(BaseInstance, 'update_db')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_create_dns_entry')
    @patch.object(taskmanager_models.FreshInstanceTasks, 'get_injected_files')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_create_server')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_create_secgroup')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_build_volume_info')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_create_root_volume')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_guest_prepare')
    @patch.object(template, 'SingleInstanceConfigTemplate')
    @patch('trove.taskmanager.models.FreshInstanceTasks._create_port')
    def test_the_guest_is_told_of_the_instance_properties(
            self, mock_create_port, mock_single_instance_template,
            mock_guest_prepare, *args):
        mock_create_port.return_value = 'fake-port-id'
        mock_single_instance_template.return_value.config_contents = ''
        db_info = self.freshinstancetasks.db_info
        for kept, told in [({'sync_writes': True}, {'sync_writes': True}),
                           ({'sync_writes': False}, {}),
                           ({}, {})]:
            db_info.get_properties.return_value = kept
            self.freshinstancetasks.create_instance(
                {'id': 8, 'ram': 768, 'name': 'bigger_flavor'},
                'vertica-image-id', None, None, 'vertica', None, 2, None,
                None, None, [{'net-id': 'fake-net-id'}], None, None, None,
                'volume_type', None, {'group': 'sg-id'})
            self.assertEqual(
                told, mock_guest_prepare.call_args.kwargs['properties'])

    @patch.object(taskmanager_models.FreshInstanceTasks, 'guest')
    def test_guest_prepare_passes_the_properties(self, guest):
        self.freshinstancetasks._guest_prepare(
            768, {'device_path': '/dev/vdb', 'mount_point': '/mnt'},
            None, None, None, properties={'sync_writes': True})
        self.assertEqual({'sync_writes': True},
                         guest.prepare.call_args.kwargs['properties'])

    @patch.object(BaseInstance, 'update_db')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_create_dns_entry')
    @patch.object(taskmanager_models.FreshInstanceTasks, 'get_injected_files')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_create_server')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_create_secgroup')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_build_volume_info')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_create_root_volume')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_guest_prepare')
    @patch.object(template, 'SingleInstanceConfigTemplate')
    @patch('trove.taskmanager.models.FreshInstanceTasks._create_port')
    def test_create_instance(self,
                             mock_create_port,
                             mock_single_instance_template,
                             mock_guest_prepare,
                             mock_create_root_volume,
                             mock_build_volume_info,
                             mock_create_secgroup,
                             mock_create_server,
                             mock_get_injected_files,
                             *args):

        cfg.CONF.set_override('tcp_ports', ['3306', '3301-3307'],
                              group='mysql')

        mock_flavor = {'id': 8, 'ram': 768, 'name': 'bigger_flavor'}
        config_content = {'config_contents': 'some junk'}
        mock_single_instance_template.return_value.config_contents = (
            config_content)
        overrides = Mock()
        mock_create_secgroup.return_value = 'fake_security_group_id'
        mock_create_port.return_value = 'fake-port-id'

        self.freshinstancetasks.create_instance(
            mock_flavor, 'mysql-image-id', None,
            None, 'mysql', 'mysql-server',
            2, None, None,
            None, [{'net-id': 'fake-net-id'}], overrides,
            None, None, 'volume_type',
            None, {'group': 'sg-id'}
        )

        mock_create_secgroup.assert_called_with(
            'mysql', [], is_public=False, network_id=None)
        mock_create_port.assert_called_once_with(
            {'net-id': 'fake-net-id'},
            ['fake_security_group_id'],
            is_mgmt=False,
            is_public=False
        )
        mock_get_injected_files.assert_called_once_with(
            'mysql', None, networks=[{'port-id': 'fake-port-id'}])
        image_id = 'mysql-image-id'
        if cfg.CONF.volume_rootdisk_support:
            mock_create_root_volume.assert_called_with(
                'mysql-image-id', 10, 'volume_type', None)
            image_id = None

        mock_build_volume_info.assert_called_with(
            'mysql', availability_zone=None, volume_size=2,
            volume_type='volume_type', snapshot_id=None
        )
        mock_guest_prepare.assert_called_with(
            768, mock_build_volume_info(), 'mysql-server', None, None, None,
            config_content, None, overrides, None, None, None, ds_version=None,
            properties={}
        )
        mock_create_server.assert_called_with(
            8, image_id, 'mysql',
            mock_build_volume_info()['block_device'], None,
            [{'port-id': 'fake-port-id'}],
            mock_get_injected_files.return_value,
            {'group': 'sg-id'}
        )

    @patch.object(BaseInstance, 'update_db')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_create_dns_entry')
    @patch.object(taskmanager_models.FreshInstanceTasks, 'get_injected_files')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_create_server')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_build_volume_info')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_create_root_volume')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_guest_prepare')
    @patch.object(template, 'SingleInstanceConfigTemplate')
    @patch('trove.common.clients_admin.neutron_client_trove_admin')
    def test_create_instance_with_mgmt_port(self,
                                            mock_neutron_client,
                                            mock_single_instance_template,
                                            mock_guest_prepare,
                                            mock_create_root_volume,
                                            mock_build_volume_info,
                                            mock_create_server,
                                            mock_get_injected_files,
                                            *args):
        self.patch_conf_property('management_networks', ['fake-mgmt-uuid'])

        mock_client = MagicMock()
        mock_client.create_security_group.return_value = {
            'security_group': {'id': 'fake-sg-id'}
        }
        mock_client.create_port.side_effect = [
            {'port': {'id': 'fake-mgmt-port-id'}},
            {
                'port': {
                    'id': 'fake-user-port-id',
                    'fixed_ips': [{'subnet_id': 'fake-subnet-id'}]
                }
            }
        ]
        mock_client.list_networks.return_value = {
            'networks': [{'id': 'fake-public-net-id'}]
        }
        mock_client.list_ports.return_value = {
            'ports': [{'id': 'fake-port-id'}]
        }
        mock_client.show_port.return_value = {
            'port': {
                'mac_address': '00:00:00:00:00:0',
                'fixed_ips': []
            }
        }
        mock_neutron_client.return_value = mock_client

        mock_flavor = {'id': 8, 'ram': 768, 'name': 'bigger_flavor'}
        config_content = {'config_contents': 'some junk'}
        mock_single_instance_template.return_value.config_contents = (
            config_content)

        self.freshinstancetasks.create_instance(
            mock_flavor, 'mysql-image-id', None,
            None, 'mysql', 'mysql-server',
            2, None, None,
            None, [{'net-id': 'fake-net-uuid'}, {'net-id': 'fake-mgmt-uuid'}],
            mock.ANY,
            None, None, 'volume_type',
            None, {'group': 'sg-id'},
            access={'is_public': True, 'allowed_cidrs': ['192.168.0.1/24']}
        )

        image_id = 'mysql-image-id'
        if cfg.CONF.volume_rootdisk_support:
            mock_create_root_volume.assert_called_with(
                'mysql-image-id', 10, 'volume_type', None)
            image_id = None
        mock_build_volume_info.assert_called_with(
            'mysql', availability_zone=None, volume_size=2,
            volume_type='volume_type', snapshot_id=None
        )
        mock_guest_prepare.assert_called_with(
            768, mock_build_volume_info(), 'mysql-server', None, None, None,
            config_content, None, mock.ANY, None, None, None, ds_version=None,
            properties={})
        mock_create_server.assert_called_with(
            8, image_id, 'mysql',
            mock_build_volume_info()['block_device'], None,
            [
                {'port-id': 'fake-user-port-id'},
                {'port-id': 'fake-mgmt-port-id'}
            ],
            mock_get_injected_files.return_value, {'group': 'sg-id'}
        )
        mock_get_injected_files.assert_called_once_with(
            'mysql', None,
            networks=[
                {'port-id': 'fake-user-port-id'},
                {'port-id': 'fake-mgmt-port-id'}
            ])
        create_floatingip_param = {
            "floatingip": {
                'floating_network_id': 'fake-public-net-id',
                'port_id': 'fake-user-port-id',
                'project_id': mock.ANY
            }
        }
        mock_client.create_floatingip.assert_called_once_with(
            create_floatingip_param
        )

    @patch.object(BaseInstance, 'update_db')
    @patch.object(taskmanager_models, 'create_cinder_client')
    @patch.object(taskmanager_models.FreshInstanceTasks, 'device_path',
                  new_callable=PropertyMock,
                  return_value='fake-device-path')
    @patch.object(taskmanager_models.FreshInstanceTasks, 'volume_support',
                  new_callable=PropertyMock,
                  return_value=True)
    def test_build_volume_info(self, mock_volume_support, mock_device_path,
                               mock_create_cinderclient, mock_update_db):
        cfg.CONF.set_override('block_device_mapping', 'fake-bdm')
        cfg.CONF.set_override('mount_point', 'fake-mount-point',
                              group='mysql')
        mock_cinderclient = mock_create_cinderclient.return_value
        mock_volume = Mock(name='fake-vol', id='fake-vol-id',
                           size=2, status='available')
        mock_cinderclient.volumes.create.return_value = mock_volume
        mock_cinderclient.volumes.get.return_value = mock_volume
        volume_info = self.freshinstancetasks._build_volume_info(
            'mysql', volume_size=2, volume_type='volume_type')
        expected = {
            'block_device': [{
                'uuid': 'fake-vol-id',
                'source_type': 'volume',
                'destination_type': 'volume',
                'device_name': 'fake-bdm',
                'volume_size': 2,
                'delete_on_termination': True}],
            'device_path': 'fake-device-path',
            'mount_point': 'fake-mount-point'
        }
        self.assertEqual(expected, volume_info)

        cfg.CONF.set_override('data_volume_delete_on_termination', False)
        volume_info = self.freshinstancetasks._build_volume_info(
            'mysql', volume_size=2, volume_type='volume_type')
        self.assertFalse(
            volume_info['block_device'][0]['delete_on_termination'])

    @patch.object(BaseInstance, 'update_db')
    @patch.object(taskmanager_models.FreshInstanceTasks, '_create_volume')
    @patch.object(taskmanager_models.FreshInstanceTasks, 'device_path',
                  new_callable=PropertyMock,
                  return_value='fake-device-path')
    @patch.object(taskmanager_models.FreshInstanceTasks, 'volume_support',
                  new_callable=PropertyMock,
                  return_value=False)
    def test_build_volume_info_without_volume(self, mock_volume_support,
                                              mock_device_path,
                                              mock_create_volume,
                                              mock_update_db):
        cfg.CONF.set_override('mount_point', 'fake-mount-point',
                              group='mysql')
        volume_info = self.freshinstancetasks._build_volume_info('mysql')
        self.assertFalse(mock_create_volume.called)
        expected = {
            'block_device': None,
            'device_path': 'fake-device-path',
            'mount_point': 'fake-mount-point'
        }
        self.assertEqual(expected, volume_info)

    @patch.object(trove.guestagent.api.API, 'attach_replication_slave')
    @patch.object(rpc, 'get_client')
    @patch.object(DBInstance, 'get_by')
    def test_attach_replication_slave(self, mock_get_by, mock_get_client,
                                      mock_attach_replication_slave):
        mock_flavor = {'id': 8, 'ram': 768, 'name': 'bigger_flavor'}
        snapshot = {'replication_strategy': 'MysqlGTIDReplication',
                    'master': {'id': 'master-id'}}
        config_content = {'config_contents': 'some junk'}
        replica_config = MagicMock()
        replica_config.config_contents = config_content
        with patch.object(taskmanager_models.FreshInstanceTasks,
                          '_render_replica_config',
                          return_value=replica_config):
            self.freshinstancetasks.attach_replication_slave(snapshot,
                                                             mock_flavor)
        mock_attach_replication_slave.assert_called_with(snapshot,
                                                         config_content)

    @patch.object(BaseInstance, 'update_db')
    @patch.object(rpc, 'get_client')
    @patch.object(taskmanager_models.FreshInstanceTasks,
                  '_render_replica_config')
    @patch.object(trove.guestagent.api.API, 'attach_replication_slave',
                  side_effect=GuestError)
    @patch('trove.taskmanager.models.LOG')
    @patch.object(DBInstance, 'get_by')
    def test_error_attach_replication_slave(self, *args):
        mock_flavor = {'id': 8, 'ram': 768, 'name': 'bigger_flavor'}
        snapshot = {'replication_strategy': 'MysqlGTIDReplication',
                    'master': {'id': 'master-id'}}
        self.assertRaisesRegex(
            TroveError, 'Error attaching instance',
            self.freshinstancetasks.attach_replication_slave,
            snapshot, mock_flavor)


class SecurityGroupRulesTest(BaseFreshInstanceTasksTest):
    """The rules of an instance's security group without allowed CIDRs:
    the database is reachable over IPv4 and IPv6 by default.
    """

    def _rules(self, allowed_cidrs=None, is_public=False):
        client = Mock()
        client.list_subnets.return_value = {'subnets': [
            {'cidr': '10.0.0.0/24'}, {'cidr': '2001:db8:1::/64'}]}
        self.freshinstancetasks._neutron_client = client
        with patch.object(taskmanager_models.neutron,
                          'create_security_group',
                          return_value='sg-1'), \
                patch.object(taskmanager_models.neutron,
                             'create_security_group_rule') as rule:
            self.freshinstancetasks._create_secgroup(
                'mysql', allowed_cidrs or [], is_public=is_public,
                network_id='user-net')
        return [call[0][4] for call in rule.call_args_list]

    def test_ipv4_and_ipv6_by_default(self):
        self.assertEqual([['0.0.0.0/0', '::/0']] * 2, self._rules())

    def test_no_ipv6_rule_when_its_cidr_is_empty(self):
        cfg.CONF.set_override('trove_security_group_rule_cidr_v6', '')
        self.assertEqual([['0.0.0.0/0']] * 2, self._rules())

    def test_the_allowed_cidrs_alone(self):
        self.assertEqual([['10.0.0.0/8']] * 2, self._rules(['10.0.0.0/8']))

    def test_public_only_private_gets_its_ipv6_subnets(self):
        cfg.CONF.set_override(
            'trove_security_group_rule_cidr_v6_public_only', True)
        self.assertEqual([['0.0.0.0/0', '2001:db8:1::/64']] * 2,
                         self._rules())

    def test_public_only_public_gets_the_ipv6_cidr(self):
        cfg.CONF.set_override(
            'trove_security_group_rule_cidr_v6_public_only', True)
        self.assertEqual([['0.0.0.0/0', '::/0']] * 2,
                         self._rules(is_public=True))


class ResizeVolumeTest(trove_testtools.TestCase):

    def setUp(self):
        super(ResizeVolumeTest, self).setUp()
        self.utils_poll_until_patch = patch.object(utils, 'poll_until')
        self.utils_poll_until_mock = self.utils_poll_until_patch.start()
        self.addCleanup(self.utils_poll_until_patch.stop)
        self.timeutils_isotime_patch = patch.object(timeutils, 'isotime')
        self.timeutils_isotime_mock = self.timeutils_isotime_patch.start()
        self.addCleanup(self.timeutils_isotime_patch.stop)
        self.instance = Mock()
        self.old_vol_size = 1
        self.new_vol_size = 2
        self.action = taskmanager_models.ResizeVolumeAction(self.instance,
                                                            self.old_vol_size,
                                                            self.new_vol_size)

        class FakeGroup(object):

            def __init__(self):
                self.mount_point = 'var/lib/mysql'
                self.device_path = '/dev/vdb'

        self.taskmanager_models_CONF = patch.object(taskmanager_models, 'CONF')
        self.mock_conf = self.taskmanager_models_CONF.start()
        self.mock_conf.get = Mock(return_value=FakeGroup())
        self.addCleanup(self.taskmanager_models_CONF.stop)

    def tearDown(self):
        super(ResizeVolumeTest, self).tearDown()

    @patch('trove.taskmanager.models.LOG')
    def test_resize_volume_unmount_exception(self, mock_logging):
        self.instance.guest.unmount_volume = Mock(
            side_effect=GuestError("test exception"))
        self.assertRaises(GuestError,
                          self.action._unmount_volume,
                          recover_func=self.action._recover_restart)
        self.assertEqual(1, self.instance.restart.call_count)
        self.instance.guest.unmount_volume.side_effect = None
        self.instance.reset_mock()

    @patch('trove.taskmanager.models.LOG')
    def test_resize_volume_detach_exception(self, mock_logging):
        self.instance.nova_client.volumes.delete_server_volume = Mock(
            side_effect=nova_exceptions.ClientException("test exception"))
        self.assertRaises(nova_exceptions.ClientException,
                          self.action._detach_volume,
                          recover_func=self.action._recover_mount_restart)
        self.assertEqual(1, self.instance.guest.mount_volume.call_count)
        self.assertEqual(1, self.instance.restart.call_count)
        self.instance.nova_client.volumes.delete_server_volume.side_effect = (
            None)
        self.instance.reset_mock()

    @patch('trove.taskmanager.models.LOG')
    def test_resize_volume_extend_exception(self, mock_logging):
        self.instance.volume_client.volumes.extend = Mock(
            side_effect=cinder_exceptions.ClientException("test exception"))
        self.assertRaises(cinder_exceptions.ClientException,
                          self.action._extend,
                          recover_func=self.action._recover_full)
        attach_count = (
            self.instance.nova_client.volumes.create_server_volume.call_count)
        self.assertEqual(1, attach_count)
        self.assertEqual(1, self.instance.guest.mount_volume.call_count)
        self.assertEqual(1, self.instance.restart.call_count)
        self.instance.volume_client.volumes.extend.side_effect = None
        self.instance.reset_mock()

    def test_resize_volume_verify_extend_no_volume(self):
        self.instance.volume_client.volumes.get = Mock(
            return_value=None)
        self.assertRaises(exception.TroveError,
                          self.action._verify_extend)
        self.instance.reset_mock()

    @patch('trove.taskmanager.models.LOG')
    def test_resize_volume_poll_timeout(self, mock_logging):
        utils.poll_until = Mock(side_effect=PollTimeOut)
        self.assertRaises(PollTimeOut, self.action._verify_extend)
        self.assertEqual(2, self.instance.volume_client.volumes.get.call_count)
        utils.poll_until.side_effect = None
        self.instance.reset_mock()

    def test_resize_volume_active_server_succeeds(self, *args):
        server = Mock(status=InstanceStatus.ACTIVE)
        self.instance.attach_mock(server, 'server')
        self.instance.guest.resize_fs.return_value = {
            'device_size': 2 * units.Gi}
        self.instance.guest.get_volume_info.return_value = {
            'total_blocks': 500000, 'block_size': 4096}
        self.instance.fault = None

        self.action.execute()

        extend_count = self.instance.volume_client.volumes.extend.call_count
        self.assertEqual(1, extend_count)
        self.instance.reset_mock()

    def test_resize_volume_server_error_fails(self):
        server = Mock(status=InstanceStatus.ERROR)
        self.instance.attach_mock(server, 'server')

        self.assertRaises(TroveError, self.action.execute)
        self.instance.reset_mock()


class ResizeVolumeFaultTest(trove_testtools.TestCase):
    """A resize that does not reach the filesystem leaves a fault, and a
    resize to the same size retries the filesystem step.
    """

    def setUp(self):
        super(ResizeVolumeFaultTest, self).setUp()
        self.patch_conf_property('online_volume_resize', True)
        poll_until = patch.object(utils, 'poll_until')
        poll_until.start()
        self.addCleanup(poll_until.stop)
        find_status = patch.object(taskmanager_models.InstanceServiceStatus,
                                   'find_by')
        self.find_status = find_status.start()
        self.addCleanup(find_status.stop)
        save_fault = patch.object(taskmanager_models.inst_models,
                                  'save_instance_fault')
        self.save_fault = save_fault.start()
        self.addCleanup(save_fault.stop)

        self.instance = Mock()
        self.instance.id = 'instance-1'
        self.instance.datastore_version.manager = 'mysql'
        self.instance.server.status = InstanceStatus.ACTIVE
        self.instance.fault = None
        self.instance.volume_client.volumes.get.return_value = Mock(
            size=2, status='in-use')
        self.guest = self.instance.guest
        self.guest.resize_fs.return_value = {'device_size': 2 * units.Gi}
        # ext4 on 2 GiB keeps about 97% of it after its metadata.
        self.guest.get_volume_info.return_value = {
            'total_blocks': 508000, 'block_size': 4096}

    def _resize(self, old_size=1, new_size=2):
        action = taskmanager_models.ResizeVolumeAction(
            self.instance, old_size, new_size)
        action.execute()

    def _fails(self):
        error = self.assertRaises(taskmanager_models.ResizeVolumeFailed,
                                  self._resize)
        self.assertEqual(1, self.save_fault.call_count)
        instance_id, message, _details = self.save_fault.call_args[0]
        self.assertEqual('instance-1', instance_id)
        # The task's error notification saves the error's message as the
        # fault as well (persist_instance_fault): it must be the same.
        self.assertEqual(message, str(error))
        return message

    def test_a_filesystem_that_fails_to_grow_leaves_a_fault(self):
        self.guest.resize_fs.side_effect = GuestError('resize2fs failed')

        self.assertEqual(
            'Volume resize to 2G failed: the filesystem was not grown; '
            'resize to 2G again to retry', self._fails())
        self.find_status.return_value.set_status.assert_called_once_with(
            ServiceStatuses.FAILED)
        self.instance.reset_task_status.assert_called_once_with()

    def test_a_device_the_guest_still_sees_small_leaves_a_fault(self):
        self.guest.resize_fs.return_value = {'device_size': units.Gi}

        self.assertEqual(
            'Volume resize to 2G failed: the instance still sees the volume '
            'at its old size; resize to 2G again once it sees the new one',
            self._fails())

    def test_a_filesystem_smaller_than_its_device_leaves_a_fault(self):
        # The device grew but the filesystem stayed at 1 GiB.
        self.guest.get_volume_info.return_value = {
            'total_blocks': 254000, 'block_size': 4096}

        self.assertIn('the filesystem was not grown', self._fails())

    def test_a_guest_that_does_not_answer_the_device_size(self):
        self.guest.resize_fs.return_value = None
        self.guest.get_volume_info.return_value = {
            'total_blocks': 254000, 'block_size': 4096}

        self.assertIn('the filesystem was not grown', self._fails())

    def test_a_volume_that_never_finished_extending_leaves_a_fault(self):
        utils.poll_until.side_effect = PollTimeOut
        self.instance.volume_client.volumes.get.return_value = Mock(
            size=1, status='extending')

        self.assertEqual(
            'Volume resize to 2G failed: the volume did not finish '
            'extending', self._fails())
        self.guest.resize_fs.assert_not_called()

    def test_an_error_that_left_no_fault_is_raised_as_it_is(self):
        self.instance.volume_client.volumes.extend.side_effect = (
            cinder_exceptions.ClientException(413, 'quota'))
        utils.poll_until.side_effect = PollTimeOut
        self.instance.volume_client.volumes.get.return_value = Mock(
            size=1, status='available')

        self.assertRaises(PollTimeOut, self._resize)
        self.save_fault.assert_not_called()

    def test_a_resize_that_succeeds_clears_its_own_fault(self):
        fault = Mock(message='Volume resize to 2G failed: the filesystem '
                             'was not grown; resize to 2G again to retry')
        self.instance.fault = fault

        self._resize()

        self.instance.set_instance_fault_deleted.assert_called_once_with()
        self.save_fault.assert_not_called()

    def test_a_resize_that_succeeds_keeps_another_fault(self):
        fault = Mock(message='Backup failed')
        self.instance.fault = fault

        self._resize()

        self.instance.set_instance_fault_deleted.assert_not_called()

    def test_the_same_size_only_grows_the_filesystem(self):
        self._resize(old_size=2, new_size=2)

        self.instance.volume_client.volumes.extend.assert_not_called()
        self.guest.resize_fs.assert_called_once_with(
            device_path=mock.ANY, mount_point=mock.ANY, online=True)
        self.save_fault.assert_not_called()

    def test_the_same_size_offline_does_not_detach_the_volume(self):
        self.patch_conf_property('online_volume_resize', False)

        self._resize(old_size=2, new_size=2)

        self.instance.nova_client.volumes.delete_server_volume.\
            assert_not_called()
        self.instance.volume_client.volumes.extend.assert_not_called()
        self.guest.resize_fs.assert_called_once_with(
            device_path=mock.ANY, mount_point=mock.ANY, online=False)
        self.instance.restart.assert_called_once_with()


class RepairServerTest(trove_testtools.TestCase):
    """The repair of a quiet instance's server: rebuilt by Nova when in
    ERROR, made again on the data volume and the ports when gone.
    """

    def setUp(self):
        super(RepairServerTest, self).setUp()
        self.instance = Mock()
        self.instance.id = 'instance-1'
        self.instance.db_info.task_status = InstanceTasks.BUILDING
        self.instance.flavor_id = 'flavor-1'
        self.instance.volume_support = True
        self.instance.volume_id = 'volume-1'
        self.instance.datastore.name = 'mysql'
        self.instance.datastore_version.name = '8.4'
        self.instance.datastore_version.manager = 'mysql'
        self.instance.server_group = None
        self.instance.volume_client.volumes.get.return_value = Mock(
            id='volume-1', size=5, status='available',
            availability_zone='nova')
        self.instance.neutron_client.list_ports.return_value = {'ports': [
            {'id': 'mgmt-port', 'network_id': 'mgmt-net', 'device_id': ''},
            {'id': 'user-port', 'network_id': 'user-net', 'device_id': ''}]}
        self.instance.get_injected_files.return_value = {'f': 'c'}
        # Patched, not overridden: a test of the instance models sets the
        # attribute itself, which hides any override for the run.
        self.patch_conf_property('management_networks', ['mgmt-net'])
        cfg.CONF.set_override('block_device_mapping', 'vdb')
        cfg.CONF.set_override('data_volume_delete_on_termination', False)
        cfg.CONF.set_override('enable_volume_az', False)
        cfg.CONF.set_override('volume_rootdisk_support', False)

    def _recreate(self):
        action = taskmanager_models.RecreateServerAction(
            self.instance, 'image-1')
        with patch.object(taskmanager_models.FreshInstanceTasks,
                          '_create_server',
                          return_value=Mock(id='server-2')) as create:
            action._initiate_nova_action()
        return action, create

    def test_a_new_server_on_the_data_volume_and_the_ports(self):
        action, create = self._recreate()
        args, kwargs = create.call_args
        self.assertEqual((self.instance, 'flavor-1', 'image-1', 'mysql',
                          [{'uuid': 'volume-1', 'source_type': 'volume',
                            'destination_type': 'volume',
                            'device_name': 'vdb', 'volume_size': 5,
                            'delete_on_termination': False}],
                          None,
                          [{'port-id': 'user-port'},
                           {'port-id': 'mgmt-port'}]), args)
        self.assertEqual({'f': 'c'}, kwargs['files'])
        self.assertIsNone(kwargs['scheduler_hints'])
        self.instance.get_injected_files.assert_called_once_with(
            'mysql', '8.4',
            networks=[{'port-id': 'user-port'}, {'port-id': 'mgmt-port'}])
        self.instance.update_db.assert_called_once_with(
            compute_instance_id='server-2')
        self.assertEqual(['ACTIVE'], action.wait_status)

    def test_the_server_group_and_the_zone_of_the_volume(self):
        self.instance.server_group = Mock(id='group-1')
        cfg.CONF.set_override('enable_volume_az', True)
        _action, create = self._recreate()
        self.assertEqual('nova', create.call_args.args[5])
        self.assertEqual({'group': 'group-1'},
                         create.call_args.kwargs['scheduler_hints'])

    def test_no_new_server_while_a_port_is_bound(self):
        self.instance.neutron_client.list_ports.return_value = {'ports': [
            {'id': 'user-port', 'network_id': 'user-net',
             'device_id': 'server-1'}]}
        self.assertRaises(exception.TroveError, self._recreate)

    def test_no_new_server_on_a_volume_in_use(self):
        self.instance.volume_client.volumes.get.return_value.status = \
            'in-use'
        self.assertRaises(exception.TroveError, self._recreate)

    def test_no_new_server_without_a_data_volume(self):
        self.instance.volume_support = False
        self.assertRaises(exception.TroveError, self._recreate)

    def test_the_quiet_guest_is_not_asked_to_stop(self):
        action = taskmanager_models.RepairRebuildAction(
            self.instance, 'image-1')
        with patch.object(action, '_perform_nova_action') as perform:
            action.execute()
        perform.assert_called_once_with()
        self.instance.guest.stop_db.assert_not_called()
        self.instance.reset_task_status.assert_called_once_with()

    def test_the_rebuild_does_not_unmount_through_the_guest(self):
        action = taskmanager_models.RepairRebuildAction(
            self.instance, 'image-1')
        self.instance.prepare_userdata.return_value = None
        self.instance.prepare_cloud_config.return_value = '#cloud-config'
        action._initiate_nova_action()
        self.instance.guest.unmount_volume.assert_not_called()
        self.assertEqual('image-1',
                         self.instance.server.rebuild.call_args.args[0])

    def test_the_image_of_the_datastore_version(self):
        image_id = taskmanager_models.BuiltInstanceTasks.repair_image_id
        task = Mock()
        task.datastore_version.image_id = 'image-1'
        self.assertEqual('image-1',
                         image_id(task))
        task.datastore_version.image_id = None
        task.datastore_version.image_tags = ['trove']
        with patch.object(taskmanager_models, 'create_glance_client'), \
                patch.object(taskmanager_models.common_glance,
                             'get_image_id', return_value='image-2') as get:
            self.assertEqual('image-2',
                             image_id(task))
        self.assertEqual(['trove'], get.call_args.args[2])


class RebuildActionTest(trove_testtools.TestCase):

    def test_execute_unmounts_volume(self):
        instance = Mock()
        instance.db_info.task_status = InstanceTasks.NONE
        action = taskmanager_models.RebuildAction(instance, 'image-id')

        with (
            patch.object(action, '_unmount_volume') as unmount_volume,
            patch.object(action, '_wait_for_nova_action'),
            patch.object(action, '_assert_nova_action_was_successful'),
            patch.object(action, '_assert_processes_are_ok'),
            patch.object(action, '_record_action_success'),
        ):
            action.execute()

        unmount_volume.assert_called_once_with()

    def _rebuild_server(self, cloudinit):
        instance = Mock()
        instance.datastore_version.manager = 'vertica'
        instance.get_injected_files.return_value = {
            '/etc/trove/conf.d/guest_info.conf': 'guest_info'}
        instance.prepare_userdata.return_value = cloudinit
        # The real ones: combining with no cloudinit failed every rebuild.
        instance.prepare_cloud_config = (
            lambda files: BaseInstance.prepare_cloud_config(instance, files))
        instance.combine_cloudinit_userdata = (
            BaseInstance.combine_cloudinit_userdata)
        action = taskmanager_models.RebuildAction(instance, 'image-id')
        with patch.object(action, '_unmount_volume'):
            action._initiate_nova_action()
        instance.prepare_userdata.assert_called_once_with('vertica')
        return instance.server.rebuild.call_args

    def test_a_rebuild_without_a_cloudinit_has_the_injected_files(self):
        call = self._rebuild_server(None)
        self.assertEqual('image-id', call[0][0])
        userdata = call[1]['userdata']
        self.assertTrue(userdata.startswith('#cloud-config'))
        self.assertIn('/etc/trove/conf.d/guest_info.conf', userdata)

    def test_a_rebuild_with_a_cloudinit_combines_them(self):
        call = self._rebuild_server('#cloud-config\nruncmd:\n- echo hi\n')
        userdata = call[1]['userdata']
        self.assertIn('/etc/trove/conf.d/guest_info.conf', userdata)
        self.assertIn('echo hi', userdata)

    def test_the_guest_is_told_the_properties_on_a_rebuild(self):
        instance = Mock()
        instance.configuration = None
        instance.slaves = []
        instance.slave_of_id = None
        instance.db_info.get_properties.return_value = {'sync_writes': True}
        action = taskmanager_models.RebuildAction(instance, 'image-id')
        with patch.object(action, '_assert_guest_is_ok'), \
                patch.object(action, 'wait_for_healthy'):
            action._assert_processes_are_ok()
        self.assertEqual({'sync_writes': True},
                         instance.guest.rebuild.call_args.kwargs['properties'])


class ResizeActionWaitTest(trove_testtools.TestCase):
    """The waits of a resize, migrate or rebuild for the guest's status."""

    @staticmethod
    def _poll(retriever, condition=lambda value: value, **kwargs):
        # poll_until with no sleep: at most ten tries.
        for _ in range(10):
            value = retriever()
            if condition(value):
                return value
        raise PollTimeOut()

    def _action(self, statuses):
        instance = Mock()
        instance.id = 'inst-1'
        # The status reads, in order: an exception is raised, a status is
        # what datastore_status_matches then compares with.
        reads = iter(statuses)
        current = {}

        def refresh():
            current['status'] = next(reads)
            if isinstance(current['status'], Exception):
                raise current['status']
        instance._refresh_datastore_status.side_effect = refresh
        instance.datastore_status_matches.side_effect = (
            lambda status: current['status'] == status)
        return taskmanager_models.ResizeActionBase(instance)

    @patch.object(taskmanager_models, 'LOG')
    def test_a_moment_without_the_database_does_not_end_the_wait(
            self, mock_log):
        action = self._action([
            db_exception.DBConnectionError('Lookup timed out'),
            ServiceStatuses.RUNNING, ServiceStatuses.HEALTHY])
        with patch.object(utils, 'poll_until', side_effect=self._poll):
            action.wait_for_healthy()
        self.assertEqual(3, action.instance._refresh_datastore_status
                         .call_count)
        self.assertIn('trying again', mock_log.warning.call_args[0][0])

    def test_the_wait_still_ends_at_its_timeout(self):
        action = self._action(
            [db_exception.DBConnectionError('gone')] * 10)
        with patch.object(utils, 'poll_until', side_effect=self._poll):
            self.assertRaises(PollTimeOut, action.wait_for_healthy)

    def test_the_awake_check_tolerates_the_database_too(self):
        action = self._action([
            db_exception.DBConnectionError('gone'), ServiceStatuses.PAUSED,
            ServiceStatuses.RUNNING])
        with patch.object(utils, 'poll_until', side_effect=self._poll):
            action._assert_guest_is_ok()
        self.assertEqual(3, action.instance._refresh_datastore_status
                         .call_count)

    @patch.object(taskmanager_models, 'LOG')
    def test_a_failed_rebuild_is_logged_as_a_rebuild(self, mock_log):
        instance = Mock()
        instance.server_status_matches.return_value = False
        action = taskmanager_models.RebuildAction(instance, 'image-id')
        with patch.object(action, '_initiate_nova_action',
                          side_effect=TroveError('no')):
            self.assertRaises(TroveError, action._perform_nova_action)
        self.assertIn('Failed to rebuild instance',
                      mock_log.exception.call_args[0][0])
        action = taskmanager_models.MigrateAction(instance)
        with patch.object(action, '_initiate_nova_action',
                          side_effect=TroveError('no')):
            self.assertRaises(TroveError, action._perform_nova_action)
        self.assertIn('Failed to migrate instance',
                      mock_log.exception.call_args[0][0])

    def test_migrate_calls_nova_as_the_client_of_today_expects(self):
        # python-novaclient's Server.migrate takes host= (API 2.56 and
        # later) and nothing before that; force_host= is long gone.
        class FakeServer(object):
            def __init__(self):
                self.calls = []

            def migrate(self, host=None):
                self.calls.append(host)

        instance = Mock()
        instance.server = FakeServer()
        taskmanager_models.MigrateAction(instance)._initiate_nova_action()
        taskmanager_models.MigrateAction(
            instance, 'host-2')._initiate_nova_action()
        self.assertEqual([None, 'host-2'], instance.server.calls)


class BuiltInstanceTasksTest(trove_testtools.TestCase):

    def get_inst_service_status(self, status_id, statuses):
        answers = []
        for i, status in enumerate(statuses):
            inst_svc_status = InstanceServiceStatus(status,
                                                    id="%s-%s" % (status_id,
                                                                  i))
            inst_svc_status.save = MagicMock(return_value=None)
            answers.append(inst_svc_status)
        return answers

    def _stub_volume_client(self):
        self.instance_task._volume_client = MagicMock(spec=cinderclient.Client)
        stub_volume_mgr = MagicMock(spec=cinderclient.volumes.VolumeManager)
        self.instance_task.volume_client.volumes = stub_volume_mgr
        stub_volume_mgr.extend = MagicMock(return_value=None)
        stub_new_volume = cinderclient.volumes.Volume(
            stub_volume_mgr, {'status': 'available', 'size': 2}, True)
        stub_volume_mgr.get = MagicMock(return_value=stub_new_volume)
        stub_volume_mgr.attach = MagicMock(return_value=None)

    def _stub_neutron_client(self):
        stub_neutron_client = self.instance_task._neutron_client = MagicMock(
            spec=neutronclient.Client)
        stub_neutron_client.list_floatingips = MagicMock(
            return_value={'floatingips': [{
                'floating_ip_address': '192.168.10.1',
                'id': 'fake-floatingip-id'}]})
        stub_neutron_client.list_ports = MagicMock(
            return_value={'ports': [{
                'fixed_ips': [{'ip_address': '10.0.0.1'},
                              {'ip_address': 'fd4a:7bef:d1ed:1::1'}],
                'id': 'fake-port-id'}]})

    def _poll_until_no_delay(self, *args, **kwargs):
        kwargs['initial_delay'] = 0
        return self.real_poll_until(*args, **kwargs)

    def setUp(self):
        super(BuiltInstanceTasksTest, self).setUp()
        self.new_flavor = {'id': 8, 'ram': 768, 'name': 'bigger_flavor'}
        stub_nova_server = MagicMock(id='fake_id')
        self.rpc_patches = patch.multiple(
            rpc, get_notifier=MagicMock(), get_client=MagicMock())
        self.rpc_mocks = self.rpc_patches.start()
        self.addCleanup(self.rpc_patches.stop)
        db_instance = DBInstance(InstanceTasks.NONE,
                                 id=INST_ID,
                                 name='resize-inst-name',
                                 datastore_version_id='1',
                                 datastore_id='id-1',
                                 flavor_id='6',
                                 manager='mysql',
                                 created=timeutils.utcnow(),
                                 updated=timeutils.utcnow(),
                                 compute_instance_id='computeinst-id-1',
                                 tenant_id='testresize-tenant-id',
                                 volume_size='1',
                                 volume_id=VOLUME_ID)

        # this is used during the final check of whether the resize successful
        db_instance.server_status = 'HEALTHY'
        self.db_instance = db_instance
        datastore_version = MagicMock(
            spec=datastore_models.DatastoreVersion)
        datastore_version.id = '1'
        datastore_version.name = '5.7'
        datastore_version.version = '5.7'
        datastore_version.datastore_id = 'id-1'
        datastore_version.manager = 'mysql'
        datastore_version.datastore_name = 'mysql'
        self.dm_dv_load_by_uuid_patch = patch.object(
            datastore_models.DatastoreVersion, 'load_by_uuid', MagicMock(
                return_value=datastore_version))
        self.dm_dv_load_by_uuid_mock = self.dm_dv_load_by_uuid_patch.start()
        self.addCleanup(self.dm_dv_load_by_uuid_patch.stop)
        self.dm_ds_load_patch = patch.object(
            datastore_models.Datastore, 'load', MagicMock(
                return_value=datastore_models.Datastore(db_instance)))
        self.dm_ds_load_mock = self.dm_ds_load_patch.start()
        self.addCleanup(self.dm_ds_load_patch.stop)

        self.instance_task = taskmanager_models.BuiltInstanceTasks(
            trove.common.context.TroveContext(),
            db_instance,
            stub_nova_server,
            InstanceServiceStatus(ServiceStatuses.RUNNING,
                                  id='inst-stat-id-0'))

        self.instance_task._guest = MagicMock(spec=trove.guestagent.api.API)
        self.instance_task._nova_client = MagicMock(
            spec=novaclient.client)
        self.stub_server_mgr = MagicMock(
            spec=novaclient.v2.servers.ServerManager)
        self.stub_running_server = MagicMock(
            spec=novaclient.v2.servers.Server)
        self.stub_running_server.status = 'HEALTHY'
        self.stub_running_server.flavor = {'id': 6, 'ram': 512}
        self.stub_verifying_server = MagicMock(
            spec=novaclient.v2.servers.Server)
        self.stub_verifying_server.id = 'fake_id'
        self.stub_verifying_server.status = 'VERIFY_RESIZE'
        self.stub_verifying_server.flavor = {'id': 8, 'ram': 768}
        self.stub_server_mgr.get = MagicMock(
            return_value=self.stub_verifying_server)
        self.instance_task._nova_client.servers = self.stub_server_mgr
        stub_flavor_manager = MagicMock(
            spec=novaclient.v2.flavors.FlavorManager)
        self.instance_task._nova_client.flavors = stub_flavor_manager

        nova_flavor = novaclient.v2.flavors.Flavor(stub_flavor_manager,
                                                   self.new_flavor,
                                                   True)
        stub_flavor_manager.get = MagicMock(return_value=nova_flavor)

        self.instance_task._volume_client = MagicMock(spec=cinderclient)
        self.instance_task._volume_client.volumes = Mock(
            spec=cinderclient_volumes.VolumeManager)

        answers = (status for status in
                   self.get_inst_service_status('inst_stat-id',
                                                [ServiceStatuses.SHUTDOWN,
                                                 ServiceStatuses.RUNNING,
                                                 ServiceStatuses.RUNNING,
                                                 ServiceStatuses.RUNNING]))

        def side_effect_func(*args, **kwargs):
            if 'instance_id' in kwargs:
                return next(answers)
            elif ('id' in kwargs and 'deleted' in kwargs
                  and not kwargs['deleted']):
                return db_instance
            else:
                return MagicMock()

        self.dbm_dbmb_patch = patch.object(
            trove.db.models.DatabaseModelBase, 'find_by',
            MagicMock(side_effect=side_effect_func))
        self.dbm_dbmb_mock = self.dbm_dbmb_patch.start()
        self.addCleanup(self.dbm_dbmb_patch.stop)

        self.template_patch = patch.object(
            template, 'SingleInstanceConfigTemplate',
            MagicMock(spec=template.SingleInstanceConfigTemplate))
        self.template_mock = self.template_patch.start()
        self.addCleanup(self.template_patch.stop)
        db_instance.save = MagicMock(return_value=None)
        self.tbmb_running_patch = patch.object(
            trove.backup.models.Backup, 'running',
            MagicMock(return_value=None))
        self.tbmb_running_mock = self.tbmb_running_patch.start()
        self.addCleanup(self.tbmb_running_patch.stop)

        if 'volume' in self._testMethodName:
            self._stub_volume_client()

        if ('floating_ips' in self._testMethodName or
                'public_ips' in self._testMethodName):
            self._stub_neutron_client()

        self.real_poll_until = utils.poll_until

    def tearDown(self):
        super(BuiltInstanceTasksTest, self).tearDown()

    @patch.object(taskmanager_models.clients, 'swift_client')
    def test_create_backup_default_storage_driver(self, mock_swift_client):
        # A backup_info without 'storage_driver' must default to swift so
        # that swift_url is injected before the request reaches the guest.
        mock_swift_client.return_value = MagicMock(
            url='http://swift/v1/AUTH_project')
        backup_info = {'id': 'backup-id-1'}
        self.instance_task.create_backup(backup_info)
        self.instance_task._guest.create_backup.assert_called_once_with(
            backup_info)
        sent_info = self.instance_task._guest.create_backup.call_args[0][0]
        self.assertEqual('http://swift/v1/AUTH_project',
                         sent_info['swift_url'])

    @patch.object(taskmanager_models.clients, 'swift_client')
    def test_create_backup_swift_storage_driver(self, mock_swift_client):
        mock_swift_client.return_value = MagicMock(
            url='http://swift/v1/AUTH_project')
        backup_info = {'id': 'backup-id-1', 'storage_driver': 'swift'}
        self.instance_task.create_backup(backup_info)
        self.instance_task._guest.create_backup.assert_called_once_with(
            backup_info)
        sent_info = self.instance_task._guest.create_backup.call_args[0][0]
        self.assertEqual('http://swift/v1/AUTH_project',
                         sent_info['swift_url'])

    @patch.object(taskmanager_models.clients, 'swift_client')
    @patch.object(taskmanager_models, 'SnapshotTasks')
    def test_create_backup_cinder_storage_driver(self, mock_snapshot_tasks,
                                                 mock_swift_client):
        backup_info = {'id': 'backup-id-1', 'storage_driver': 'cinder'}
        self.instance_task.create_backup(backup_info)
        mock_snapshot_tasks.return_value._create_snapshot\
            .assert_called_once_with()
        self.instance_task._guest.create_backup.assert_not_called()
        mock_swift_client.assert_not_called()

    @patch('trove.common.utils.poll_until')
    def test_resize_flavor(self, mock_poll_until):
        mock_poll_until.side_effect = self._poll_until_no_delay
        orig_server = self.instance_task.server
        self.instance_task.resize_flavor({'id': 1, 'ram': 512},
                                         self.new_flavor)
        # verify
        self.assertIsNot(self.instance_task.server, orig_server)
        self.assertEqual(1, self.instance_task._guest.stop_db.call_count)
        orig_server.resize.assert_any_call(self.new_flavor['id'])
        self.assertThat(self.db_instance.task_status, Is(InstanceTasks.NONE))
        self.assertEqual(2, self.stub_server_mgr.get.call_count)
        self.assertThat(self.db_instance.flavor_id, Is(self.new_flavor['id']))

    @patch('trove.common.utils.poll_until')
    @patch('trove.taskmanager.models.LOG')
    def test_resize_flavor_resize_failure(self, mock_logging, mock_poll_until):
        mock_poll_until.side_effect = self._poll_until_no_delay

        orig_server = self.instance_task.server
        self.stub_verifying_server.status = 'ERROR'
        with patch.object(self.instance_task._nova_client.servers, 'get',
                          return_value=self.stub_verifying_server):
            # execute
            self.assertRaises(TroveError, self.instance_task.resize_flavor,
                              {'id': 1, 'ram': 512}, self.new_flavor)
            # verify
            self.assertTrue(self.stub_server_mgr.get.called)
            self.assertIs(self.instance_task.server,
                          self.stub_verifying_server)
            self.assertEqual(1, self.instance_task._guest.stop_db.call_count)
            orig_server.resize.assert_any_call(self.new_flavor['id'])
            self.assertThat(self.db_instance.task_status,
                            Is(InstanceTasks.NONE))
            self.assertThat(self.db_instance.flavor_id, Is('6'))

    @patch.object(utils, 'poll_until')
    def test_reboot(self, mock_poll):
        self.instance_task.server.reboot = Mock()

        self.instance_task.reboot()

        self.instance_task._guest.stop_db.assert_any_call()
        self.instance_task.server.reboot.assert_any_call()
        self.instance_task._guest.restart.assert_any_call()

    @patch.object(taskmanager_models, 'LOG')
    def test_restart_guest_timeout_sets_service_status(self, mock_log):
        timeout = GuestTimeout()
        self.instance_task._guest.restart.side_effect = timeout
        service_status = InstanceServiceStatus(ServiceStatuses.RESTARTING)
        service_status.save = Mock()

        with (
            patch.object(InstanceServiceStatus, 'find_by',
                         return_value=service_status),
            patch.object(self.instance_task, 'reset_task_status')
            as mock_reset_task_status,
        ):
            error = self.assertRaises(
                GuestTimeout, self.instance_task.restart)

        self.assertIs(timeout, error)
        self.assertEqual(
            ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT,
            service_status.status)
        service_status.save.assert_called_once_with()
        mock_reset_task_status.assert_called_once_with()
        mock_log.error.assert_called_once_with(
            "Timed out restarting datastore on instance %s.",
            self.instance_task.id)

    @patch.object(taskmanager_models, 'LOG')
    def test_restart_guest_timeout_preserves_upgrading_status(
            self, mock_log):
        self.instance_task._guest.restart.side_effect = GuestTimeout()
        service_status = InstanceServiceStatus(ServiceStatuses.UPGRADING)
        service_status.save = Mock()

        with (
            patch.object(InstanceServiceStatus, 'find_by',
                         return_value=service_status),
            patch.object(self.instance_task, 'reset_task_status'),
        ):
            self.assertRaises(GuestTimeout, self.instance_task.restart)

        self.assertEqual(ServiceStatuses.UPGRADING, service_status.status)
        service_status.save.assert_not_called()
        mock_log.error.assert_called_once_with(
            "Timed out restarting datastore on instance %s.",
            self.instance_task.id)

    @patch.object(BaseInstance, 'update_db')
    def test_detach_replica(self, mock_update_db):
        with patch.object(self.instance_task, 'reset_task_status') as tr_mock:
            self.instance_task.detach_replica(Mock(), True)
            self.instance_task._guest.detach_replica.assert_called_with(True)
            mock_update_db.assert_called_with(slave_of_id=None)
            tr_mock.assert_not_called()

        with patch.object(self.instance_task, 'reset_task_status') as tr_mock:
            self.instance_task.detach_replica(Mock(), False)
            self.instance_task._guest.detach_replica.assert_called_with(False)
            mock_update_db.assert_called_with(slave_of_id=None)
            tr_mock.assert_called_once_with()

    @patch.object(BaseInstance, 'update_db')
    @patch('trove.taskmanager.models.LOG')
    def test_error_detach_replica(self, mock_logging, mock_update_db):
        with patch.object(self.instance_task, 'reset_task_status') as tr_mock:
            with patch.object(self.instance_task._guest, 'detach_replica',
                              side_effect=GuestError):
                self.assertRaises(
                    GuestError, self.instance_task.detach_replica,
                    Mock(), True)
                mock_update_db.assert_not_called()
                tr_mock.assert_not_called()

        with patch.object(self.instance_task, 'reset_task_status') as tr_mock:
            with patch.object(self.instance_task._guest, 'detach_replica',
                              side_effect=GuestError):
                self.assertRaises(
                    GuestError, self.instance_task.detach_replica,
                    Mock(), False)
                mock_update_db.assert_not_called()
                tr_mock.assert_called_once_with()

    @patch.object(BaseInstance, 'update_db')
    def test_make_read_only(self, mock_update_db):
        read_only = MagicMock()
        self.instance_task.make_read_only(read_only)
        self.instance_task._guest.make_read_only.assert_called_with(read_only)

    @patch.object(BaseInstance, 'update_db')
    def test_attach_replica(self, mock_update_db):
        master = MagicMock()
        replica_context = trove_testtools.TroveTestContext(self)
        mock_guest = MagicMock()
        mock_guest.get_replica_context = Mock(return_value=replica_context)
        type(master).guest = PropertyMock(return_value=mock_guest)

        config_content = {'config_contents': 'some junk'}
        replica_config = MagicMock()
        replica_config.config_contents = config_content

        with patch.object(taskmanager_models.BuiltInstanceTasks,
                          '_render_replica_config',
                          return_value=replica_config):
            self.instance_task.attach_replica(master)
        self.instance_task._guest.attach_replica.assert_called_with(
            replica_context, config_content, restart=False)
        mock_update_db.assert_called_with(slave_of_id=master.id)

    @patch('trove.taskmanager.models.LOG')
    def test_error_attach_replica(self, mock_logging):
        with patch.object(self.instance_task._guest, 'attach_replica',
                          side_effect=GuestError):
            self.assertRaises(GuestError, self.instance_task.attach_replica,
                              Mock())

    @patch.object(BaseInstance, 'update_db')
    def test_enable_as_master(self, mock_update_db):
        test_func = self.instance_task._guest.enable_as_master
        config_content = {'config_contents': 'some junk'}
        replica_source_config = MagicMock()
        replica_source_config.config_contents = config_content
        with patch.object(self.instance_task, '_render_replica_source_config',
                          return_value=replica_source_config):
            self.instance_task.enable_as_master()
        mock_update_db.assert_called_with(slave_of_id=None)
        test_func.assert_called_with(config_content)

    def test_get_last_txn(self):
        self.instance_task.get_last_txn()
        self.instance_task._guest.get_last_txn.assert_any_call()

    def test_get_latest_txn_id(self):
        self.instance_task.get_latest_txn_id()
        self.instance_task._guest.get_latest_txn_id.assert_any_call()

    def test_wait_for_txn(self):
        self.instance_task.wait_for_txn(None)
        self.instance_task._guest.wait_for_txn.assert_not_called()
        txn = Mock()
        self.instance_task.wait_for_txn(txn)
        self.instance_task._guest.wait_for_txn.assert_called_with(txn)

    def test_cleanup_source_on_replica_detach(self):
        test_func = self.instance_task._guest.cleanup_source_on_replica_detach
        replica_info = Mock()
        self.instance_task.cleanup_source_on_replica_detach(replica_info)
        test_func.assert_called_with(replica_info)

    def test_demote_replication_master(self):
        self.instance_task.demote_replication_master()
        self.instance_task._guest.demote_replication_master.assert_any_call()

    @patch('trove.taskmanager.models.BuiltInstanceTasks.set_service_status')
    @patch('trove.taskmanager.models.BuiltInstanceTasks.is_service_healthy')
    @patch('trove.taskmanager.models.BuiltInstanceTasks.reset_task_status')
    def test_upgrade(self, mock_resetstatus, mock_check, mock_setstatus):
        dsv = MagicMock()
        attrs = {'name': 'new_name', 'version': 'new_version'}
        dsv.configure_mock(**attrs)
        mock_check.return_value = True
        self.instance_task._guest.pre_upgrade.return_value = {}

        self.instance_task.upgrade(dsv)

        self.instance_task._guest.upgrade.assert_called_once_with(
            {'datastore_version': 'new_version'})

    @patch('trove.instance.models.save_instance_fault')
    @patch('trove.taskmanager.models.BuiltInstanceTasks.update_db')
    @patch('trove.taskmanager.models.BuiltInstanceTasks.set_service_status')
    @patch('trove.taskmanager.models.BuiltInstanceTasks.is_service_healthy')
    def test_failed_upgrade_says_so(self, mock_check, mock_setstatus,
                                    mock_update_db, mock_fault):
        """A failed upgrade leaves a fault and raises, so that the error
        notification goes out in place of the end one.
        """
        dsv = MagicMock()
        dsv.configure_mock(name='12.3', version='12.3')
        mock_check.side_effect = TroveError('Database service error')
        self.instance_task._guest.pre_upgrade.return_value = {}

        self.assertRaises(TroveError, self.instance_task.upgrade, dsv)

        mock_update_db.assert_called_once_with(
            task_status=InstanceTasks.BUILDING_ERROR_SERVER)
        self.assertEqual(self.instance_task.id, mock_fault.call_args[0][0])
        self.assertIn('Upgrade to 12.3 failed: Database service error',
                      mock_fault.call_args[0][1])

    @patch('trove.instance.models.save_instance_fault')
    @patch('trove.taskmanager.models.BuiltInstanceTasks.update_db')
    @patch('trove.taskmanager.models.BuiltInstanceTasks.set_service_status')
    @patch('trove.taskmanager.models.BuiltInstanceTasks.is_service_healthy')
    def test_upgrade_refused_by_the_guest(self, mock_check, mock_setstatus,
                                          mock_update_db, mock_fault):
        """The guest's answer comes before any wait for a healthy
        database: a guest that refuses, its database still running, is
        not taken for an upgrade done.
        """
        dsv = MagicMock()
        dsv.configure_mock(name='12.3', version='12.3')
        self.instance_task._guest.pre_upgrade.return_value = {}
        self.instance_task._guest.upgrade.side_effect = GuestError(
            original_message='Major version upgrade is not allowed')

        self.assertRaises(GuestError, self.instance_task.upgrade, dsv)

        mock_check.assert_not_called()
        mock_update_db.assert_called_once_with(
            task_status=InstanceTasks.BUILDING_ERROR_SERVER)
        self.assertIn('Major version upgrade is not allowed',
                      mock_fault.call_args[0][1])

    def test_fix_device_path(self):
        self.assertEqual("/dev/vdb", self.instance_task.
                         _fix_device_path("vdb"))
        self.assertEqual("/dev/dev", self.instance_task.
                         _fix_device_path("dev"))
        self.assertEqual("/dev/vdb/dev", self.instance_task.
                         _fix_device_path("vdb/dev"))


class BuiltInstanceTasksAccessTest(trove_testtools.TestCase):

    def setUp(self):
        super(BuiltInstanceTasksAccessTest, self).setUp()
        self.instance_task = MagicMock()
        self.instance_task.id = INST_ID
        self.instance_task.tenant_id = 'tenant-id'
        self.instance_task.datastore.name = 'mysql'
        self.instance_task.datastore_version.manager = 'mysql'
        self.instance_task.cluster_id = None
        self.instance_task.neutron_client.list_ports.return_value = {
            'ports': [{
                'id': 'port-id',
                'network_id': 'user-network-id'
            }]
        }
        self.instance_task.neutron_client.list_security_groups.return_value = {
            'security_groups': [{'id': 'security-group-id'}]
        }
        self.ensure_port_access = self._patch_neutron('ensure_port_access')
        self.clear_rules = self._patch_neutron(
            'clear_ingress_security_group_rules')
        self.create_rule = self._patch_neutron('create_security_group_rule')

    def _patch_neutron(self, method):
        patcher = patch.object(taskmanager_models.neutron, method)
        mocked_method = patcher.start()
        self.addCleanup(patcher.stop)
        return mocked_method

    def _update_access(self, access):
        taskmanager_models.BuiltInstanceTasks.update_access(
            self.instance_task, access)

    def test_update_access_preserves_allowed_cidrs(self):
        allowed_cidrs = ['192.0.2.0/24']
        self.instance_task.access = {
            'is_public': False,
            'allowed_cidrs': allowed_cidrs
        }

        self._update_access({'is_public': True})

        self.ensure_port_access.assert_called_once_with(
            self.instance_task.neutron_client,
            'port-id', True, self.instance_task.tenant_id)
        self.clear_rules.assert_not_called()
        self.create_rule.assert_not_called()
        self.instance_task.update_db.assert_called_once_with(
            task_status=InstanceTasks.NONE,
            access={
                'is_public': True,
                'allowed_cidrs': allowed_cidrs
            })

    def test_update_access_renews_default_rules_on_is_public(self):
        cfg.CONF.set_override(
            'trove_security_group_rule_cidr_v6_public_only', True)
        self.instance_task.access = {'is_public': False, 'allowed_cidrs': []}
        self.instance_task.neutron_client.list_subnets.return_value = {
            'subnets': [{'cidr': '2001:db8:1::/64'}]}

        self._update_access({'is_public': True})

        self.clear_rules.assert_called_once_with(
            self.instance_task.neutron_client, 'security-group-id')
        self.create_rule.assert_has_calls([
            call(self.instance_task.neutron_client, 'security-group-id',
                 'tcp', cfg.CONF.get('mysql').tcp_ports,
                 ['0.0.0.0/0', '::/0'])])

        self.clear_rules.reset_mock()
        self.create_rule.reset_mock()
        self.instance_task.access = {'is_public': True, 'allowed_cidrs': []}
        self._update_access({'is_public': False})
        self.create_rule.assert_has_calls([
            call(self.instance_task.neutron_client, 'security-group-id',
                 'tcp', cfg.CONF.get('mysql').tcp_ports,
                 ['0.0.0.0/0', '2001:db8:1::/64'])])
        self.instance_task.neutron_client.list_subnets.assert_called_with(
            network_id='user-network-id')

    def test_update_access_keeps_rules_on_is_public_by_default(self):
        self.instance_task.access = {'is_public': False, 'allowed_cidrs': []}
        self._update_access({'is_public': True})
        self.clear_rules.assert_not_called()
        self.create_rule.assert_not_called()

    def test_update_access_preserves_is_public(self):
        new_allowed_cidrs = ['198.51.100.0/24']
        self.instance_task.access = {
            'is_public': True,
            'allowed_cidrs': ['192.0.2.0/24']
        }

        self._update_access({'allowed_cidrs': new_allowed_cidrs})

        self.ensure_port_access.assert_not_called()
        self.clear_rules.assert_called_once_with(
            self.instance_task.neutron_client, 'security-group-id')
        self.create_rule.assert_has_calls([
            call(self.instance_task.neutron_client, 'security-group-id',
                 'tcp', cfg.CONF.get('mysql').tcp_ports, new_allowed_cidrs),
            call(self.instance_task.neutron_client, 'security-group-id',
                 'udp', cfg.CONF.get('mysql').udp_ports, new_allowed_cidrs)
        ])
        self.instance_task.update_db.assert_called_once_with(
            task_status=InstanceTasks.NONE,
            access={
                'is_public': True,
                'allowed_cidrs': new_allowed_cidrs
            })

    def test_update_access_applies_explicit_false_and_empty_list(self):
        self.instance_task.access = {
            'is_public': True,
            'allowed_cidrs': ['192.0.2.0/24']
        }

        self._update_access({
            'is_public': False,
            'allowed_cidrs': []
        })

        self.ensure_port_access.assert_called_once_with(
            self.instance_task.neutron_client,
            'port-id', False, self.instance_task.tenant_id)
        self.clear_rules.assert_called_once_with(
            self.instance_task.neutron_client, 'security-group-id')
        self.create_rule.assert_not_called()
        self.instance_task.update_db.assert_called_once_with(
            task_status=InstanceTasks.NONE,
            access={
                'is_public': False,
                'allowed_cidrs': []
            })

    def test_update_access_without_current_access(self):
        self.instance_task.access = None

        self._update_access({'is_public': True})

        self.ensure_port_access.assert_called_once_with(
            self.instance_task.neutron_client,
            'port-id', True, self.instance_task.tenant_id)
        self.clear_rules.assert_not_called()
        self.create_rule.assert_not_called()
        self.instance_task.update_db.assert_called_once_with(
            task_status=InstanceTasks.NONE,
            access={
                'is_public': True,
                'allowed_cidrs': []
            })


class BackupTasksTest(trove_testtools.TestCase):

    def setUp(self):
        super(BackupTasksTest, self).setUp()
        self.backup = backup_models.DBBackup()
        self.backup.id = 'backup_id'
        self.backup.name = 'backup_test',
        self.backup.description = 'test desc'
        self.backup.location = 'http://xxx/z_CLOUD/container/12e48.xbstream.gz'
        self.backup.instance_id = 'instance id'
        self.backup.created = 'yesterday'
        self.backup.updated = 'today'
        self.backup.size = 2.0
        self.backup.state = state.BackupState.NEW
        self.backup.storage_driver = 'backup'
        self.bm_backup_patches = patch.multiple(
            backup_models.Backup,
            delete=MagicMock(return_value=None),
            get_by_id=MagicMock(return_value=self.backup))
        self.bm_backup_mocks = self.bm_backup_patches.start()
        self.addCleanup(self.bm_backup_patches.stop)
        self.bm_DBBackup_patch = patch.object(
            backup_models.DBBackup, 'save',
            MagicMock(return_value=self.backup))
        self.bm_DBBackup_mock = self.bm_DBBackup_patch.start()
        self.addCleanup(self.bm_DBBackup_patch.stop)
        self.backup.delete = MagicMock(return_value=None)

    def tearDown(self):
        super(BackupTasksTest, self).tearDown()

    def test_delete_backup_nolocation(self):
        self.backup.location = ''
        taskmanager_models.BackupTasks.delete_backup('dummy context',
                                                     self.backup.id)

        self.assertTrue(self.backup.deleted)

    @patch('trove.common.clients.create_swift_client')
    def test_delete_backup_fail_delete_manifest(self, mock_swift_client):
        client_mock = MagicMock()
        client_mock.head_object.return_value = {}
        client_mock.delete_object.side_effect = ClientException("foo")
        mock_swift_client.return_value = client_mock

        self.assertRaises(
            TroveError,
            taskmanager_models.BackupTasks.delete_backup,
            'dummy context', self.backup.id
        )
        self.assertFalse(backup_models.Backup.delete.called)
        self.assertEqual(
            state.BackupState.DELETE_FAILED,
            self.backup.state,
            "backup should be in DELETE_FAILED status"
        )

    @patch('trove.common.clients.create_swift_client')
    def test_delete_backup_delete_swift(self, mock_swift_client):
        client_mock = MagicMock()
        mock_swift_client.return_value = client_mock

        taskmanager_models.BackupTasks.delete_backup(mock.ANY, self.backup.id)

        client_mock.head_object.assert_called_once_with('container',
                                                        '12e48.xbstream.gz')
        client_mock.delete_object.assert_called_once_with('container',
                                                          '12e48.xbstream.gz')

    def test_delete_backup_restored(self):
        self.backup.state = state.BackupState.RESTORED
        taskmanager_models.BackupTasks.delete_backup(mock.ANY, self.backup.id)

        self.assertTrue(self.backup.deleted)

    def test_parse_manifest(self):
        manifest = 'container/prefix'
        cont, prefix = taskmanager_models.BackupTasks._parse_manifest(manifest)
        self.assertEqual('container', cont)
        self.assertEqual('prefix', prefix)

    def test_parse_manifest_bad(self):
        manifest = 'bad_prefix'
        cont, prefix = taskmanager_models.BackupTasks._parse_manifest(manifest)
        self.assertIsNone(cont)
        self.assertIsNone(prefix)

    def test_parse_manifest_long(self):
        manifest = 'container/long/path/to/prefix'
        cont, prefix = taskmanager_models.BackupTasks._parse_manifest(manifest)
        self.assertEqual('container', cont)
        self.assertEqual('long/path/to/prefix', prefix)

    def test_parse_manifest_short(self):
        manifest = 'container/'
        cont, prefix = taskmanager_models.BackupTasks._parse_manifest(manifest)
        self.assertEqual('container', cont)
        self.assertEqual('', prefix)


class NotifyMixinTest(trove_testtools.TestCase):

    def test_get_service_id(self):
        id_map = {
            'mysql': '123',
            'percona': 'abc'
        }
        mixin = taskmanager_models.NotifyMixin()
        self.assertThat(mixin._get_service_id('mysql', id_map), Equals('123'))

    @patch('trove.taskmanager.models.LOG')
    def test_get_service_id_unknown(self, mock_logging):
        id_map = {
            'mysql': '123',
            'percona': 'abc'
        }
        transformer = taskmanager_models.NotifyMixin()
        self.assertThat(transformer._get_service_id('m0ng0', id_map),
                        Equals('unknown-service-id-error'))


class RootReportTest(trove_testtools.TestCase):

    def setUp(self):
        super(RootReportTest, self).setUp()

    def tearDown(self):
        super(RootReportTest, self).tearDown()

    def test_report_root_first_time(self):
        context = Mock()
        context.user_id = utils.generate_uuid()
        report = common_models.RootHistory.create(
            context, utils.generate_uuid())
        self.assertIsNotNone(report)

    def test_report_root_double_create(self):
        context = Mock()
        context.user_id = utils.generate_uuid()
        id = utils.generate_uuid()
        history = common_models.RootHistory(id, context.user_id).save()
        with patch.object(common_models.RootHistory, 'load',
                          Mock(return_value=history)):
            report = common_models.RootHistory.create(context, id)
            self.assertTrue(common_models.RootHistory.load.called)
            self.assertEqual(history.user, report.user)
            self.assertEqual(history.id, report.id)

    def test_report_root_delete(self):
        context = Mock()
        context.user_id = utils.generate_uuid()
        report = common_models.RootHistory.create(
            context, utils.generate_uuid())
        report.delete()
        self.assertIsNotNone(report.deleted_at)


class ClusterRootTest(trove_testtools.TestCase):

    @patch.object(common_models.RootHistory, "create")
    @patch.object(common_models.Root, "create")
    def test_cluster_root_create(self, root_create, root_history_create):
        context = Mock()
        context.user_id = utils.generate_uuid()
        id = utils.generate_uuid()
        password = "rootpassword"
        cluster_instances = [utils.generate_uuid(), utils.generate_uuid()]
        common_models.ClusterRoot.create(context, id, password,
                                         cluster_instances)
        root_create.assert_called_with(context, id, password,
                                       cluster_instances_list=None)
        self.assertEqual(2, root_history_create.call_count)
        calls = [
            call(context, cluster_instances[0]),
            call(context, cluster_instances[1])
        ]
        root_history_create.assert_has_calls(calls)
