# Copyright 2023 BizflyCloud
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
from unittest import mock

from trove.common import cfg
from trove.common import exception
from trove.guestagent.datastore.mariadb import service
from trove.guestagent.datastore.mysql import service as mysql_service
from trove.guestagent.datastore import service as base_service
from trove.guestagent.utils import docker as docker_util
from trove.instance import service_status
from trove.tests.unittests import trove_testtools


CONF = cfg.CONF


class TestBaseDbStatus(trove_testtools.TestCase):
    @mock.patch.object(docker_util, "get_container_health")
    @mock.patch.object(docker_util, "get_container_status")
    def test_exited_container_is_shutdown(
            self, mock_get_container_status, mock_get_container_health):
        mock_get_container_status.return_value = "exited"
        mock_get_container_health.return_value = "healthy"

        status = base_service.BaseDbStatus(mock.MagicMock())

        self.assertEqual(
            service_status.ServiceStatuses.SHUTDOWN,
            status.get_actual_db_status())
        mock_get_container_health.assert_not_called()


class TestService(trove_testtools.TestCase):
    def setUp(self):
        super(TestService, self).setUp()
        _docker_client = mock.MagicMock()
        status = mock.MagicMock()
        self.app = service.MariaDBApp(_docker_client, status)
        self.mysql_app = mysql_service.MySqlApp(_docker_client, status)

    def test_get_backup_image_not_defined(self):
        self.patch_datastore_manager('mariadb')
        self.assertRaises(exception.TroveError, self.app.get_backup_image)

    @mock.patch.object(docker_util, 'get_image_registry')
    def test_get_backup_image_with_tag(self, mock_get_image_registry):
        mock_registry_object = mock.Mock()
        mock_registry_object.image_name = "example.domain/repo/mariadb:tag"
        mock_get_image_registry.return_value = mock_registry_object
        self.patch_datastore_manager('mariadb')
        CONF.set_override('backup_docker_image',
                          'example.domain/repo/mariadb:tag', 'mariadb')
        image = self.app.get_backup_image()
        self.assertEqual(CONF.mariadb.backup_docker_image, image)

    @mock.patch.object(docker_util, 'get_image_registry')
    def test_get_backup_image_without_tag(self, mock_get_image_registry):
        mock_registry_object = mock.Mock()
        mock_registry_object.image_name = "example.domain/repo/mariadb:10.4"
        mock_get_image_registry.return_value = mock_registry_object
        self.patch_datastore_manager('mariadb')
        CONF.set_override('backup_docker_image',
                          'example.domain/repo/mariadb', 'mariadb')
        self.patch_conf_property('datastore_version', '10.4')
        image = self.app.get_backup_image()
        _img = f'{CONF.mariadb.backup_docker_image}:{CONF.datastore_version}'
        self.assertEqual(_img, image)

    def test_mysql_backup_image_with_tag(self):
        self.patch_datastore_manager('mysql')
        CONF.set_override('backup_docker_image',
                          'example.domain/repo/mysql:1.1.0', 'mysql')
        self.patch_conf_property('datastore_version', '5.7')
        image = self.mysql_app.get_backup_image()
        self.assertEqual(image, "example.domain/repo/mysql5.7:1.1.0")

    @mock.patch.object(docker_util, 'get_image_registry')
    def test_mysql_backup_image_without_tag(self, mock_get_image_registry):
        mock_registry_object = mock.Mock()
        mock_registry_object.image_name = "example.domain/repo/mysql:5.7"
        mock_get_image_registry.return_value = mock_registry_object
        self.patch_datastore_manager('mysql')
        CONF.set_override('backup_docker_image',
                          'example.domain/repo/mysql', 'mysql')
        self.patch_conf_property('datastore_version', '5.7')
        image = self.mysql_app.get_backup_image()
        self.assertEqual(image, "example.domain/repo/mysql:5.7")

    def test_mysql_backup_image_with_tag_and_tool_image(self):
        # The image without the tools serves every version as it is.
        self.patch_datastore_manager('mysql')
        CONF.set_override('backup_docker_image',
                          'example.domain/repo/db-backup:1.1.0', 'mysql')
        CONF.set_override('backup_tool_image',
                          'example.domain/repo/percona-xtrabackup', 'mysql')
        self.patch_conf_property('datastore_version', '8.4')
        self.mysql_app.docker_client.images.get_registry_data.return_value \
            .image_name = 'example.domain/repo/db-backup:1.1.0'
        image = self.mysql_app.get_backup_image()
        self.assertEqual('example.domain/repo/db-backup:1.1.0', image)

    def test_no_backup_tool_image(self):
        self.patch_datastore_manager('mariadb')
        self.assertIsNone(self.app.get_backup_tool_image())
        volumes = {'/var/lib/mysql': {'bind': '/var/lib/mysql',
                                      'mode': 'rw'}}
        self.assertEqual(('', volumes), self.app.backup_tool_params(volumes))

    def test_no_backup_tool_image_option(self):
        # Datastores whose backups are files have no such option.
        self.patch_datastore_manager('redis')
        self.assertIsNone(self.app.get_backup_tool_image())

    @mock.patch.object(docker_util, 'get_image_registry')
    def test_backup_tool_image_of_the_major_version(
            self, mock_get_image_registry):
        found = mock.Mock(image_name='example.domain/repo/mariadb:11')
        mock_get_image_registry.side_effect = [None, found]
        self.patch_datastore_manager('mariadb')
        CONF.set_override('backup_tool_image',
                          'example.domain/repo/mariadb', 'mariadb')
        self.patch_conf_property('datastore_version', '11.8')

        self.assertEqual('example.domain/repo/mariadb:11',
                         self.app.get_backup_tool_image())
        self.assertEqual(
            [mock.call(self.app.docker_client,
                       'example.domain/repo/mariadb:11.8'),
             mock.call(self.app.docker_client,
                       'example.domain/repo/mariadb:11')],
            mock_get_image_registry.call_args_list)

    @mock.patch.object(docker_util, 'ensure_image')
    @mock.patch.object(docker_util, 'get_image_registry')
    def test_backup_tool_params(self, mock_get_image_registry,
                                mock_ensure_image):
        mock_get_image_registry.return_value = mock.Mock(
            image_name='example.domain/repo/mariadb:11.8')
        self.patch_datastore_manager('mariadb')
        CONF.set_override('backup_tool_image',
                          'example.domain/repo/mariadb', 'mariadb')
        self.patch_conf_property('datastore_version', '11.8')
        volumes = {
            '/etc/mysql': {'bind': '/etc/mysql', 'mode': 'ro'},
            '/var/lib/mysql': {'bind': '/var/lib/mysql', 'mode': 'rw'},
        }

        args, backup_volumes = self.app.backup_tool_params(volumes)

        self.assertEqual(
            '--tool-image=example.domain/repo/mariadb:11.8 '
            '--tool-volume=/etc/mysql:/etc/mysql:ro '
            '--tool-volume=/var/lib/mysql:/var/lib/mysql:rw', args)
        self.assertEqual(
            {'bind': '/var/run/docker.sock', 'mode': 'rw'},
            backup_volumes.pop('/var/run/docker.sock'))
        self.assertEqual(volumes, backup_volumes)
        mock_ensure_image.assert_called_once_with(
            self.app.docker_client, 'example.domain/repo/mariadb:11.8')

    def test_image_has_tag(self):
        fake_values = [
            "example.domain:5000/repo/image_name:tag",
            "example.domain:5000/repo/image-name:tag_tag",
            "example.domain:5000/repo/image_name:tag-tag",
            "example.domain:5000/repo/image-name",
            "example.domain:5000/repo/image_name",
            "example.domain/repo/image-name",
            "example.domain/repo/image-name:tag"]
        self.assertTrue(
            base_service.BaseDbApp._image_has_tag(fake_values[0]))
        self.assertTrue(
            base_service.BaseDbApp._image_has_tag(fake_values[1]))
        self.assertTrue(
            base_service.BaseDbApp._image_has_tag(fake_values[2]))
        self.assertFalse(
            base_service.BaseDbApp._image_has_tag(fake_values[3]))
        self.assertFalse(
            base_service.BaseDbApp._image_has_tag(fake_values[4]))
        self.assertFalse(
            base_service.BaseDbApp._image_has_tag(fake_values[5]))
        self.assertTrue(
            base_service.BaseDbApp._image_has_tag(fake_values[6]))
