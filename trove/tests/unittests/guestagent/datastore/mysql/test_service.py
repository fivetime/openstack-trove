# Copyright 2026 OpenStack Foundation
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
from unittest import mock

from trove.common import cfg
from trove.configuration import models as config_models
from trove.guestagent.datastore.mysql import service
from trove.guestagent.datastore.mysql_common import service as common_service
from trove.tests.unittests import trove_testtools

CONF = cfg.CONF


class NativePasswordTest(trove_testtools.TestCase):
    """The option of the mysql_native_password plugin, as the server reads it.

    MySQL 8.4 does not start with "mysql_native_password = true", and no
    other version starts with the option at all.
    """

    def setUp(self):
        super(NativePasswordTest, self).setUp()
        self.addCleanup(mock.patch.stopall)
        mock.patch.object(common_service.BaseMySqlApp, '__init__',
                          return_value=None).start()
        self.written = mock.patch.object(
            common_service.BaseMySqlApp, 'update_overrides').start()
        self.set = mock.patch.object(
            common_service.BaseMySqlApp, 'apply_overrides').start()
        self.app = service.MySqlApp(None, None)

    def _version(self, version):
        self.patch_conf_property('datastore_version', version)

    def _written(self, overrides):
        self.app.update_overrides(overrides)
        return self.written.call_args[0][0]

    def test_it_is_written_on_and_off_for_8_4(self):
        self._version('8.4.3')
        for asked, written in ((True, 'ON'), ('true', 'ON'), ('ON', 'ON'),
                               (1, 'ON'), ('on', 'ON'), (False, 'OFF'),
                               ('OFF', 'OFF'), ('false', 'OFF'), (0, 'OFF'),
                               ('FORCE', 'OFF'), ('', 'OFF')):
            self.assertEqual(
                {'mysql_native_password': written, 'max_connections': 10},
                self._written({'mysql_native_password': asked,
                               'max_connections': 10}), asked)

    def test_a_version_given_as_8_4_takes_it(self):
        self._version('8.4')
        self.assertEqual({'mysql_native_password': 'ON'},
                         self._written({'mysql_native_password': True}))

    def test_no_other_version_is_given_it(self):
        for version in ('5.7.44', '8.0.36', '8.3.0', '9.0.1', '9.4'):
            self._version(version)
            self.assertEqual(
                {'max_connections': 10},
                self._written({'mysql_native_password': True,
                               'max_connections': 10}), version)

    def test_what_was_asked_is_left_as_it_was(self):
        self._version('8.4.3')
        asked = {'mysql_native_password': True}
        self._written(asked)
        self.assertEqual({'mysql_native_password': True}, asked)

    def test_other_overrides_are_written_as_they_are(self):
        self._version('8.4.3')
        asked = {'max_connections': 10, 'performance_schema': True}
        self.assertIs(asked, self._written(asked))
        self.assertIsNone(self._written(None))

    def test_it_is_not_set_in_the_running_server(self):
        self._version('8.4.3')
        self.app.apply_overrides({'mysql_native_password': True,
                                  'max_connections': 10})
        self.set.assert_called_once_with({'max_connections': 10})

    def test_it_is_a_parameter_that_needs_a_restart(self):
        # A string: a guest agent older than this writes the value as it
        # is given, and "ON" is what the server reads; a boolean would be
        # written "True", with which the server does not start.
        path = config_models.default_configuration_parameters_file(
            'mysql', '8.4.3')
        self.assertEqual('validation-rules.json', os.path.basename(path))
        with open(path) as f:
            rules = {p['name']: p
                     for p in json.load(f)['configuration-parameters']}
        self.assertEqual(
            {'name': 'mysql_native_password', 'restart_required': True,
             'type': 'string'}, rules['mysql_native_password'])
