# Copyright 2014 SUSE Linux GmbH.
# All Rights Reserved.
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
#

from unittest.mock import Mock
from unittest.mock import patch

from testtools import ExpectedException
from trove.common import exception
from trove.common import utils
from trove.tests.unittests import trove_testtools
from trove.tests.util import utils as test_utils
import webob


class TestUtils(trove_testtools.TestCase):

    def setUp(self):
        super(TestUtils, self).setUp()
        self.orig_utils_execute = utils.execute
        self.orig_utils_log_error = utils.LOG.error

    def tearDown(self):
        super(TestUtils, self).tearDown()
        utils.execute = self.orig_utils_execute
        utils.LOG.error = self.orig_utils_log_error

    def test_throws_process_execution_error(self):
        utils.execute = Mock(
            side_effect=exception.ProcessExecutionError(
                description='test-desc', exit_code=42, stderr='err',
                stdout='out', cmd='test'))

        with ExpectedException(
                exception.ProcessExecutionError,
                "test-desc\nCommand: test\nExit code: 42\n"
                "Stdout: 'out'\nStderr: 'err'"):
            utils.execute_with_timeout('/usr/bin/foo')

    def test_log_error_when_log_output_on_error_is_true(self):
        utils.execute = Mock(
            side_effect=exception.ProcessExecutionError(
                description='test-desc', exit_code=42, stderr='err',
                stdout='out', cmd='test'))
        utils.LOG.error = Mock()

        with ExpectedException(
                exception.ProcessExecutionError,
                "test-desc\nCommand: test\nExit code: 42\n"
                "Stdout: 'out'\nStderr: 'err'"):
            utils.execute_with_timeout(
                '/usr/bin/foo', log_output_on_error=True)

        utils.LOG.error.assert_called_with(
            "Command '%(cmd)s' failed. %(description)s Exit code: "
            "%(exit_code)s\nstderr: %(stderr)s\nstdout: %(stdout)s",
            {'description': 'test-desc', 'stderr': 'err', 'exit_code': 42,
             'stdout': 'out', 'cmd': 'test'})

    def test_unpack_singleton(self):
        self.assertEqual([1, 2, 3], utils.unpack_singleton([1, 2, 3]))
        self.assertEqual(0, utils.unpack_singleton([0]))
        self.assertEqual('test', utils.unpack_singleton('test'))
        self.assertEqual('test', utils.unpack_singleton(['test']))
        self.assertEqual([], utils.unpack_singleton([]))
        self.assertIsNone(utils.unpack_singleton(None))
        self.assertEqual([None, None], utils.unpack_singleton([None, None]))
        self.assertEqual('test', utils.unpack_singleton([['test']]))
        self.assertEqual([1, 2, 3], utils.unpack_singleton([[1, 2, 3]]))
        self.assertEqual(1, utils.unpack_singleton([[[1]]]))
        self.assertEqual([[1], [2]], utils.unpack_singleton([[1], [2]]))
        self.assertEqual(['a', 'b'], utils.unpack_singleton(['a', 'b']))

    def test_pagination_limit(self):
        self.assertEqual(5, utils.pagination_limit(5, 9))
        self.assertEqual(5, utils.pagination_limit(9, 5))

    def test_format_output(self):
        data = [
            ['', ''],
            ['Single line', 'Single line'],
            ['Long line no breaks ' * 10, 'Long line no breaks ' * 10],
            ['Long line. Has breaks ' * 5,
             'Long line.\nHas breaks ' * 2 + 'Long line. Has breaks ' * 3],
            ['Long line with semi: ' * 4,
             'Long line with semi:\n    ' +
             'Long line with semi: ' * 3],
            ['Long line with brack (' * 4,
             'Long line with brack\n(' +
             'Long line with brack (' * 3],
        ]
        for index, datum in enumerate(data):
            self.assertEqual(datum[1], utils.format_output(datum[0]),
                             "Error formatting line %d of data" % index)

    def test_to_gb(self):
        result = utils.to_gb(123456789)
        self.assertEqual(0.11, result)

    def test_to_gb_small(self):
        result = utils.to_gb(2)
        self.assertEqual(0.01, result)

    def test_to_gb_zero(self):
        result = utils.to_gb(0)
        self.assertEqual(0.0, result)

    def test_to_mb(self):
        result = utils.to_mb(123456789)
        self.assertEqual(117.74, result)

    def test_to_mb_small(self):
        result = utils.to_mb(2)
        self.assertEqual(0.01, result)

    def test_to_mb_zero(self):
        result = utils.to_mb(0)
        self.assertEqual(0.0, result)

    @patch('trove.common.utils.LOG')
    def test_retry_decorator(self, _):

        class TestEx1(Exception):
            pass

        class TestEx2(Exception):
            pass

        class TestEx3(Exception):
            pass

        class TestExecutor(object):

            def _test_foo(self, arg):
                return arg

            @test_utils.retry(TestEx1, retries=5, delay_fun=lambda n: 0.2)
            def test_foo_1(self, arg):
                return self._test_foo(arg)

            @test_utils.retry((TestEx1, TestEx2), delay_fun=lambda n: 0.2)
            def test_foo_2(self, arg):
                return self._test_foo(arg)

        def assert_retry(fun, side_effect, exp_call_num, exp_exception):
            with patch.object(te, '_test_foo', side_effect=side_effect) as f:
                mock_arg = Mock()
                if exp_exception:
                    self.assertRaises(exp_exception, fun, mock_arg)
                else:
                    fun(mock_arg)

                f.assert_called_with(mock_arg)
                self.assertEqual(exp_call_num, f.call_count)

        te = TestExecutor()
        assert_retry(te.test_foo_1, [TestEx1, None], 2, None)
        assert_retry(te.test_foo_1, TestEx3, 1, TestEx3)
        assert_retry(te.test_foo_1, TestEx1, 5, TestEx1)
        assert_retry(te.test_foo_1, [TestEx1, TestEx3], 2, TestEx3)
        assert_retry(te.test_foo_2, [TestEx1, TestEx2, None], 3, None)
        assert_retry(te.test_foo_2, TestEx3, 1, TestEx3)
        assert_retry(te.test_foo_2, TestEx2, 3, TestEx2)
        assert_retry(te.test_foo_2, [TestEx1, TestEx3, TestEx2], 2, TestEx3)

    def test_req_to_text(self):
        req = webob.Request.blank('/')
        expected = 'GET / HTTP/1.0\r\nHost: localhost:80'
        self.assertEqual(expected, utils.req_to_text(req))

        # add a header containing unicode characters
        req.headers.update({
            'X-Auth-Project-Id': '\u6d4b\u8bd5'})
        expected = ('GET / HTTP/1.0\r\nHost: localhost:80\r\n'
                    'X-Auth-Project-Id: \u6d4b\u8bd5')
        self.assertEqual(expected, utils.req_to_text(req))

    def test_log_request_info(self):
        self.patch_conf_property('debug', False)
        req = webob.Request.blank(
            '/instances?token=secret-query', method='POST',
            headers={'X-Tenant-Name': 'demo', 'X-Tenant-Id': 'tenant-id',
                     'X-User-Name': 'user', 'X-Auth-Token': 'secret-token'},
            body=b'{"password": "secret-password"}')
        logger = Mock()

        utils.log_request(logger, req)

        fmt, *args = logger.info.call_args.args
        self.assertEqual(
            'POST /instances X-Tenant-Name: demo X-Tenant-Id: tenant-id '
            'X-User-Name: user', fmt % tuple(args))
        logger.debug.assert_not_called()

    def test_log_request_debug_masks_secrets(self):
        self.patch_conf_property('debug', True)
        req = webob.Request.blank(
            '/instances?token=secret-query', method='POST',
            headers={'X-Auth-Token': 'secret-auth',
                     'X-Service-Token': 'secret-service',
                     'Authorization': 'Bearer secret-bearer'},
            body=b'{"name": "demo", "password": "secret-password"}')
        headers = dict(req.headers)
        logger = Mock()

        utils.log_request(logger, req)

        fmt, *args = logger.info.call_args.args
        self.assertEqual(
            'POST /instances X-Tenant-Name: None X-Tenant-Id: None '
            'X-User-Name: None', fmt % tuple(args))
        fmt, *args = logger.debug.call_args.args
        message = fmt % tuple(args)
        self.assertNotIn('secret-', message)
        self.assertIn('POST /instances', message)
        self.assertIn('"name": "demo"', message)
        self.assertEqual(headers, dict(req.headers))
        self.assertEqual(
            b'{"name": "demo", "password": "secret-password"}', req.body)

    def test_validate_command(self):
        string1 = "hello_world"
        string2 = "hello world"
        string3 = "hello@world_123"
        string4 = "example.com/databse/mysql:5.7"
        string5 = 'test --db-user="$(touch /rce_successful.txt)"'
        self.assertIsNone(utils.validate_command(string1))
        self.assertRaises(exception.InvalidValue,
                          utils.validate_command,
                          string2)
        self.assertIsNone(utils.validate_command(string3))
        self.assertIsNone(utils.validate_command(string4))
        self.assertRaises(exception.InvalidValue,
                          utils.validate_command,
                          string5)

    def test_validate_locality_rejects_invalid_value(self):
        self.assertRaisesRegex(
            exception.BadRequest,
            "Invalid locality 'invalid-locality'",
            utils.validate_locality,
            'invalid-locality')

    def test_filter_nova_tags(self):
        short = 'trove_instance_id_%s' % ('b' * 36)
        too_long = 'trove_user_id_%s' % ('a' * 64)
        exactly_60 = 'x' * 60
        self.assertEqual(
            ['trove_instance', short, exactly_60],
            utils.filter_nova_tags(
                ['trove_instance', short, too_long, exactly_60]))


class TestCheckUpgradeVersion(trove_testtools.TestCase):
    """What an upgrade in place may be asked for."""

    def test_inside_one_major_version(self):
        for manager, old, new in (('mysql', '8.0', '8.0.40'),
                                  ('mysql', '8.4.1', '8.4.3'),
                                  ('mysql', '8.4', '8.4'),
                                  ('percona', '8.0', '8.4'),
                                  ('pxc', '8.0', '8.4'),
                                  ('postgresql', '17.1', '17.2'),
                                  ('mariadb', '11.4', '11.8')):
            utils.check_upgrade_version(manager, old, new)

    def test_another_major_version_is_refused(self):
        for manager, old, new in (('mysql', '8.4', '9.0'),
                                  ('mysql', '5.7.40', '8.0'),
                                  ('percona', '8.4', '9.0'),
                                  ('pxc', '5.7', '8.0'),
                                  ('postgresql', '17.1', '18.1'),
                                  ('postgresql', '18', '17')):
            self.assertRaises(exception.BadRequest,
                              utils.check_upgrade_version, manager, old, new)

    def test_mariadb_goes_up_to_another_major_version(self):
        for old, new in (('11.4', '12.3'), ('11.8', '12.3'),
                         ('10.11', '11.4'), ('12.3', '12.3')):
            utils.check_upgrade_version('mariadb', old, new)

    def test_mariadb_does_not_go_back(self):
        for old, new in (('12.3', '11.8'), ('11.8', '11.4'),
                         ('11.4.3', '11.4.2')):
            self.assertRaises(exception.BadRequest,
                              utils.check_upgrade_version, 'mariadb', old,
                              new)

    def test_redis_and_its_forks_go_up_only(self):
        for manager in ('redis', 'valkey', 'keydb'):
            utils.check_upgrade_version(manager, '7.2', '8.0')
            self.assertRaises(exception.BadRequest,
                              utils.check_upgrade_version, manager, '8.0',
                              '7.2')

    def test_the_others_have_no_upgrade(self):
        for manager in ('mongodb', 'cassandra', 'couchdb', 'couchbase',
                        'vertica', 'db2', 'test'):
            self.assertRaises(exception.BadRequest,
                              utils.check_upgrade_version, manager, '7.0',
                              '7.0.1')

    def test_what_is_not_a_version_is_left_alone(self):
        for old in (None, 'latest'):
            utils.check_upgrade_version('mysql', old, '8.4')


class TestCheckUpgradeTarget(trove_testtools.TestCase):
    """The version an instance may be upgraded to: the same manager on the
    same guest image.
    """

    @staticmethod
    def _version(name, version, manager='mariadb', image_id=None,
                 image_tags='trove-incus,fivetime'):
        return Mock(spec=['name', 'version', 'manager', 'image_id',
                          'image_tags'], name=name, version=version,
                    manager=manager, image_id=image_id,
                    image_tags=image_tags)

    def _named(self, *args, **kwargs):
        v = self._version(*args, **kwargs)
        v.name = args[0]
        return v

    def test_the_same_images(self):
        utils.check_upgrade_target(
            self._named('11.4-incus', '11.4'),
            self._named('12.3-incus', '12.3',
                        image_tags='fivetime,trove-incus'))

    def test_another_platform_is_refused(self):
        for target in (self._named('12.3-kata', '12.3',
                                   image_tags='trove-kata,fivetime'),
                       self._named('12.3', '12.3',
                                   image_tags='trove,fivetime'),
                       self._named('12.3-incus', '12.3', image_id='an-id')):
            self.assertRaisesRegex(
                exception.BadRequest, 'another guest image',
                utils.check_upgrade_target,
                self._named('11.4-incus', '11.4'), target)

    def test_another_manager_is_refused(self):
        self.assertRaisesRegex(
            exception.BadRequest, 'another manager',
            utils.check_upgrade_target,
            self._named('8.4-incus', '8.4', manager='mysql'),
            self._named('8.4-gr', '8.4', manager='group_replication'))

    def test_the_version_rule_still_holds(self):
        self.assertRaises(
            exception.BadRequest, utils.check_upgrade_target,
            self._named('12.3-incus', '12.3'),
            self._named('11.8-incus', '11.8'))


class TestSupportsIncrementalBackup(trove_testtools.TestCase):

    def test_by_backup_strategy(self):
        for manager in ('mysql', 'mariadb', 'percona', 'pxc', 'postgresql'):
            self.assertTrue(utils.supports_incremental_backup(manager),
                            manager)
        for manager in ('redis', 'valkey', 'keydb', 'mongodb', 'cassandra',
                        'couchdb', 'couchbase', 'vertica', 'db2',
                        'no-such-datastore'):
            self.assertFalse(utils.supports_incremental_backup(manager),
                             manager)

    def test_matches_the_backup_image(self):
        # The list must name exactly the strategies backup/main.py has an
        # incremental driver for.
        import ast
        import os
        main = os.path.join(os.path.dirname(utils.__file__), '..', '..',
                            'backup', 'main.py')
        tree = ast.parse(open(main).read())
        mapping = next(
            node.value for node in ast.walk(tree)
            if isinstance(node, ast.Assign) and
            getattr(node.targets[0], 'id', None) == 'driver_mapping')
        keys = {k.value for k in mapping.keys}
        self.assertEqual(
            {k[:-len('_inc')] for k in keys if k.endswith('_inc')},
            set(utils.INCREMENTAL_BACKUP_STRATEGIES))
