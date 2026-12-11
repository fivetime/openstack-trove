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
from unittest import mock

from trove.guestagent.datastore.mysql_common import service
from trove.tests.unittests import trove_testtools


class Admin(service.BaseMySqlAdmin):
    def __init__(self):
        super(Admin, self).__init__(mock.Mock(), mock.Mock())


class ListDatabasesTest(trove_testtools.TestCase):
    """The databases of a server, whatever their collation.

    A database made with SQL has the default collation of the server, which
    for MariaDB 11.5 and later is utf8mb4_uca1400_ai_ci: the listing failed
    with "not a valid collation", for every database of the instance.
    """

    def setUp(self):
        super(ListDatabasesTest, self).setUp()
        self.addCleanup(mock.patch.stopall)
        self.rows = mock.MagicMock()
        client = mock.MagicMock()
        client.execute.return_value = self.rows
        client_cls = mock.patch.object(service.mysql_util,
                                       'SqlClient').start()
        client_cls.return_value.__enter__.return_value = client
        self.admin = Admin()

    def _rows(self, *rows):
        self.rows.__iter__.return_value = iter(rows)
        self.rows.rowcount = len(rows)

    def test_a_collation_trove_does_not_know(self):
        self._rows(('appdb', 'utf8mb3', 'utf8mb3_general_ci'),
                   ('made_with_sql', 'utf8mb4', 'utf8mb4_uca1400_ai_ci'),
                   ('other', 'some_new_charset', 'some_new_collation'))
        databases = self.admin.list_databases()[0]
        self.assertEqual(
            [('appdb', 'utf8mb3', 'utf8mb3_general_ci'),
             ('made_with_sql', 'utf8mb4', 'utf8mb4_uca1400_ai_ci'),
             ('other', 'some_new_charset', 'some_new_collation')],
            [(d['_name'], d['_character_set'], d['_collate'])
             for d in databases])

    def test_a_page_of_them(self):
        self._rows(('a', 'utf8mb4', 'utf8mb4_uca1400_ai_ci'),
                   ('b', 'utf8mb4', 'utf8mb4_uca1400_ai_ci'),
                   ('c', 'utf8mb4', 'utf8mb4_uca1400_ai_ci'))
        databases, marker = self.admin.list_databases(limit=2)
        self.assertEqual(['a', 'b'], [d['_name'] for d in databases])
        self.assertEqual('b', marker)
