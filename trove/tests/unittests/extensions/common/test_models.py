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

from unittest import mock

from trove.common.db.mysql import models as mysql_models
from trove.extensions.common import models
from trove.tests.unittests import trove_testtools


class TestUsersOfADatastore(trove_testtools.TestCase):

    def _users(self, manager):
        guest_users = [
            mysql_models.MySQLUser(name, password='p', host=host).serialize()
            for name, host in (('appuser', '%'), ('healthcheck', '::1'))]
        client = mock.Mock()
        client.list_users.return_value = (guest_users, None)
        instance = mock.Mock()
        instance.datastore_version.manager = manager
        context = mock.Mock(limit=None, marker=None)
        with mock.patch.object(models, 'load_and_verify',
                               return_value=instance), \
                mock.patch.object(models, 'create_guest_client',
                                  return_value=client):
            users, _marker = models.Users.load(context, 'instance-1')
        return [user.name for user in users]

    def test_the_datastores_reserved_names_are_left_out(self):
        # A guest made before the name was reserved lists it still.
        self.assertEqual(['appuser'], self._users('mariadb'))

    def test_a_name_another_datastore_reserves_is_listed(self):
        self.assertEqual(['appuser', 'healthcheck'], self._users('mysql'))
