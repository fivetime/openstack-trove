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

import contextlib
from unittest import mock

from novaclient import exceptions as nova_exceptions
from novaclient.v2 import services
from oslo_utils import timeutils

from trove.common.strategies.cluster.experimental.common import host_down
from trove.common.strategies.cluster.experimental.common import repair
from trove.taskmanager import instance_repair
from trove.tests.unittests.taskmanager import test_health
from trove.tests.unittests.taskmanager import test_instance_repair
from trove.tests.unittests.taskmanager import test_repair

SERVER = test_repair.SERVER
HOST = 'kvm-worker3.cloud.local'
# The drill of 2026-12-18 on production: the power cut at 08:30:00, the host
# forced down at 08:34:00. The server was ACTIVE in Nova all along.
FENCED = '2026-12-18T08:34:00.000000'
NOW = '2026-12-18T08:37:00'


def _compute(state='down', forced_down=True, updated_at=FENCED,
             status='disabled', disabled_reason=None):
    return services.Service(mock.Mock(), {
        'id': 'cd4b7685-f1c4-41e0-8231-ffee3fc86a20',
        'binary': 'nova-compute', 'host': HOST, 'zone': 'nova',
        'status': status, 'state': state, 'forced_down': forced_down,
        'updated_at': updated_at, 'disabled_reason': disabled_reason})


def _evacuated(at):
    return test_repair._action('evacuate', at, test_repair.TROVE_USER,
                               'req-%s' % at)


def _time(value):
    return timeutils.normalize_time(timeutils.parse_isotime(value))


class OffHost(object):
    """Nova's answers of a host that is off, for the repairs' tests."""

    def host_off(self):
        self.now = _time(NOW)
        self.nova.servers.get.return_value = test_repair._server('ACTIVE')
        self.nova.services.list.return_value = [_compute()]
        self.nova.instance_action.list.return_value = [test_repair.CREATE]

    def events(self):
        return [(c.args[1], c.args[2]['action'])
                for c in self.notifier.info.call_args_list
                if '.repair.' in c.args[1]]

    @contextlib.contextmanager
    def waits(self):
        """The lines an alert reads, as they are logged."""
        lines = []

        def line(message, *args):
            if message.startswith('Not evacuated: '):
                lines.append(message % args[0])
        with mock.patch.object(host_down, 'LOG') as log:
            log.warning.side_effect = line
            log.info.side_effect = line
            yield lines


class TestDecide(test_repair.RepairTestBase, OffHost):

    def setUp(self):
        super(TestDecide, self).setUp()
        self.host_off()

    def _decide(self, status='ACTIVE', allowed=True):
        return host_down.decide(self.nova, test_repair._server(status), {},
                                self.now, allowed)

    def test_a_server_nova_shows_active_is_evacuated(self):
        for status in ('ACTIVE', 'ERROR', 'HARD_REBOOT'):
            self.assertTrue(self._decide(status).evacuate, status)

    def test_a_host_that_is_up_is_not_its_matter(self):
        self.nova.services.list.return_value = [_compute('up', False)]
        self.assertIsNone(self._decide())

    def test_what_nova_does_not_tell_is_not_judged(self):
        self.nova.services.list.side_effect = RuntimeError('503')
        self.assertIsNone(self._decide())
        self.nova.services.list.side_effect = None
        self.nova.services.list.return_value = []
        self.assertIsNone(self._decide())

    def test_a_host_only_down_may_still_run_the_server(self):
        self.nova.services.list.return_value = [_compute(forced_down=False)]
        decision = self._decide()
        self.assertFalse(decision.evacuate)
        self.assertFalse(decision.under_way)
        self.assertIn('may still run', decision.reason)
        self.assertEqual(('host_not_proven_off', HOST),
                         (decision.code, decision.host))

    def test_forced_down_by_mistake_while_it_still_reports(self):
        self.nova.services.list.return_value = [
            _compute(updated_at='2026-12-18T08:36:40.000000')]
        decision = self._decide()
        self.assertFalse(decision.evacuate)
        self.assertIn('reported less than', decision.reason)
        self.assertEqual(60, decision.again_in)
        # Nor when Nova does not tell when it reported.
        self.nova.services.list.return_value = [_compute(updated_at=None)]
        self.assertFalse(self._decide().evacuate)

    def test_silent_for_long_enough(self):
        self.now = _time('2026-12-18T08:35:59')
        decision = self._decide()
        self.assertFalse(decision.evacuate)
        self.assertEqual(2, decision.again_in)
        self.now = _time('2026-12-18T08:36:00')
        self.assertTrue(self._decide().evacuate)

    def test_disabled_for_another_reason_than_the_outage(self):
        # A fenced host that is back is still forced down while its
        # nova-compute starts the servers left to it, before it reports:
        # the reason its service is disabled for tells.
        self.patch_conf_property('repair_evacuate_disabled_reasons',
                                 ['^Masakari detected host failed'])
        for reason in ('nova-quarantine', 'nova-quarantine after Masakari',
                       'new disks', '', None):
            self.nova.services.list.return_value = [
                _compute(disabled_reason=reason)]
            decision = self._decide()
            self.assertFalse(decision.evacuate, reason)
            self.assertFalse(decision.under_way, reason)
            self.assertIn('disabled for another reason', decision.reason)
        self.nova.services.list.return_value = [
            _compute(disabled_reason='Masakari detected host failed.')]
        self.assertTrue(self._decide().evacuate)
        # Fenced, and nobody has disabled it.
        self.nova.services.list.return_value = [_compute(status='enabled')]
        self.assertTrue(self._decide().evacuate)

    def test_the_host_is_read_again_before_the_evacuation(self):
        # Kept for the rest of a look, and back since it was read.
        hosts = {}
        host_down.look_up(self.nova, HOST, hosts)
        self.assertTrue(hosts[HOST].off(self.now))
        for back in (_compute(updated_at='2026-12-18T08:36:59.000000'),
                     _compute('up', False)):
            self.nova.services.list.return_value = [back]
            decision = host_down.decide(
                self.nova, test_repair._server('ACTIVE'), dict(hosts),
                self.now, True)
            self.assertFalse(decision.evacuate)
            self.assertIn('is not off any more', decision.reason)
        self.nova.services.list.side_effect = RuntimeError('503')
        self.assertFalse(host_down.decide(
            self.nova, test_repair._server('ACTIVE'), dict(hosts), self.now,
            True).evacuate)

    def test_disabled_for_any_reason_by_default(self):
        self.nova.services.list.return_value = [
            _compute(disabled_reason='new disks')]
        self.assertTrue(self._decide().evacuate)

    def test_not_allowed(self):
        self.assertFalse(self._decide(allowed=False).evacuate)

    def test_stopped_on_purpose_stays(self):
        self.nova.instance_action.list.return_value = [
            test_repair.ADMIN_STOP, test_repair.CREATE]
        self.assertFalse(self._decide('SHUTOFF').evacuate)
        # Shut off by Nova before the host went: it is started on its new
        # host by the start of the repair.
        self.nova.instance_action.list.return_value = [
            test_repair.NOVA_STOP, test_repair.CREATE]
        self.assertTrue(self._decide('SHUTOFF').evacuate)

    def test_other_statuses_are_left(self):
        for status in ('BUILD', 'PAUSED', 'MIGRATING', 'SHELVED'):
            self.assertFalse(self._decide(status).evacuate, status)
        self.assertTrue(self._decide('REBUILD').under_way)

    def test_tried_again_then_given_up(self):
        first = _evacuated('2026-12-18T08:37:00.000000')
        self.nova.instance_action.list.return_value = [first]
        self.now = _time('2026-12-18T08:40:00')
        decision = self._decide('ERROR')
        self.assertFalse(decision.evacuate)
        self.assertTrue(decision.under_way)
        self.now = _time('2026-12-18T08:48:00')
        self.assertTrue(self._decide('ERROR').evacuate)
        self.nova.instance_action.list.return_value = [
            _evacuated('2026-12-18T08:48:00.000000'), first]
        self.now = _time('2026-12-18T08:59:00')
        decision = self._decide('ERROR')
        self.assertFalse(decision.evacuate)
        self.assertTrue(decision.given_up)

    def test_an_evacuation_from_another_outage_does_not_count(self):
        self.nova.instance_action.list.return_value = [
            _evacuated('2026-11-01T05:40:18.000000'),
            _evacuated('2026-11-01T06:40:18.000000')]
        self.assertTrue(self._decide().evacuate)


class TestMember(test_repair.ReplaceTestBase, OffHost):

    def setUp(self):
        super(TestMember, self).setUp()
        self.nova.servers.get.side_effect = None
        self.host_off()
        self.patch_conf_property('cluster_repair_evacuate', True)

    def _look(self, cluster):
        return self.repair.check_now(mock.Mock(), cluster, manager='valkey')

    def test_evacuated_and_its_end_told(self):
        cluster, members = self._lost_cluster()
        self.assertEqual(60, self._look(cluster))
        self.nova.servers.evacuate.assert_called_once_with(SERVER)
        self.nova.servers.start.assert_not_called()
        self.assertIsNone(self._state(cluster))
        # On its new host, not heard from yet: followed.
        self.nova.servers.get.return_value = test_repair._server(
            'ACTIVE', host='kvm-worker5.cloud.local')
        self.nova.services.list.return_value = [_compute('up', False)]
        self.assertEqual(60, self._look(cluster))
        with test_repair.InstanceServiceStatus.query() as query:
            query.filter_by(instance_id=members[0].id).update(
                {'updated_at': timeutils.utcnow()})
        self._look(cluster)
        self.assertEqual([(repair.EVENT_START, 'evacuate'),
                          (repair.EVENT_END, 'evacuate')], self.events())
        self.nova.servers.evacuate.assert_called_once_with(SERVER)

    def test_waited_for_and_told_once(self):
        self.nova.services.list.return_value = [_compute(forced_down=False)]
        cluster, _members = self._lost_cluster()
        for _look in range(3):
            self.assertEqual(60, self._look(cluster))
        self.nova.servers.evacuate.assert_not_called()
        self.assertEqual([(repair.EVENT_WAITING, 'evacuate')], self.events())

    def test_waited_for_is_logged_again_while_it_lasts(self):
        self.nova.services.list.return_value = [_compute(forced_down=False)]
        cluster, _members = self._lost_cluster()
        with self.waits() as lines, \
                mock.patch.object(host_down, 'time') as clock:
            for at, logged in ((1000, 1), (1599, 1), (1600, 2), (1660, 2),
                               (2200, 3)):
                clock.monotonic.return_value = at
                self._look(cluster)
                self.assertEqual(logged, len(lines), at)
        member = _members[0]
        self.assertEqual(
            'Not evacuated: code=host_not_proven_off host=%s server=%s '
            'cluster=%s : Instance %r: ' % (
                HOST, member.id, cluster.id, member.name),
            lines[0][:lines[0].index('the compute')])
        # The notification is sent once all the same.
        self.assertEqual([(repair.EVENT_WAITING, 'evacuate')], self.events())

    def test_the_end_of_the_wait_is_logged(self):
        self.nova.services.list.return_value = [_compute(forced_down=False)]
        cluster, _members = self._lost_cluster()
        self._look(cluster)
        self.host_off()
        with self.waits() as lines:
            self._look(cluster)
            self._look(cluster)
        self.nova.servers.evacuate.assert_called_with(SERVER)
        self.assertEqual(1, len(lines), lines)
        self.assertIn('code=no_longer_waiting host=%s server=%s cluster=%s '
                      % (HOST, _members[0].id, cluster.id), lines[0])

    def test_off_by_default_and_by_the_cluster(self):
        cluster, _members = self._lost_cluster()
        self.patch_conf_property('cluster_repair_evacuate', False)
        self._look(cluster)
        self.patch_conf_property('cluster_repair_evacuate', True)
        with mock.patch.object(repair, '_wanted', return_value=repair.OFF):
            self._look(cluster)
        self.nova.servers.evacuate.assert_not_called()

    def test_the_other_task_manager_was_first(self):
        self.nova.servers.evacuate.side_effect = nova_exceptions.Conflict(409)
        cluster, _members = self._lost_cluster()
        self._look(cluster)
        self.assertEqual([], self.events())

    def test_a_refusal_is_told_once(self):
        self.nova.servers.evacuate.side_effect = [
            nova_exceptions.BadRequest(400, request_id='req-1'),
            nova_exceptions.BadRequest(400, request_id='req-2')]
        cluster, _members = self._lost_cluster()
        self._look(cluster)
        self._look(cluster)
        self.assertEqual([(repair.EVENT_ERROR, 'evacuate')], self.events())

    def test_replaced_once_given_up(self):
        self.nova.servers.get.side_effect = (
            lambda server_id: test_repair._peer_server(server_id)
            if server_id != SERVER else test_repair._server('ERROR'))
        self.nova.instance_action.list.return_value = [
            _evacuated('2026-12-18T08:48:00.000000'),
            _evacuated('2026-12-18T08:37:00.000000')]
        self.now = _time('2026-12-18T08:59:00')
        cluster, members = self._lost_cluster()
        self._look(cluster)
        self.nova.servers.evacuate.assert_not_called()
        self.assertEqual(members[0].id, self._state(cluster)['lost'])

    def test_a_server_gone_with_a_host_that_is_off_is_lost(self):
        self.nova.servers.get.side_effect = (
            lambda server_id: test_repair._peer_server(server_id)
            if server_id != SERVER else self._gone())
        self.nova.services.list.return_value = [_compute(forced_down=False)]
        cluster, members = self._lost_cluster()
        self._look(cluster)
        self.assertIsNone(self._state(cluster))
        self.nova.services.list.return_value = [_compute()]
        self._look(cluster)
        self.assertEqual(members[0].id, self._state(cluster)['lost'])


class TestInstance(test_health.HealthTestBase, OffHost):

    _instance = test_instance_repair.InstanceRepairTest._instance

    def setUp(self):
        super(TestInstance, self).setUp()
        test_instance_repair.InstanceRepairTest.prepare(self)
        self.patch_conf_property('instance_repair_evacuate', True)

    def test_evacuated_and_its_end_told(self):
        self.host_off()
        instance = self._instance()
        self.repair.check_now(mock.Mock())
        self.nova.servers.evacuate.assert_called_once_with(SERVER)
        self.nova.servers.start.assert_not_called()
        self.now = _time('2026-12-18T08:37:30')
        self.mine.discard(instance.id)
        with test_instance_repair.InstanceServiceStatus.query() as query:
            query.filter_by(instance_id=instance.id).update(
                {'updated_at': self.now})
        self.repair.check_now(mock.Mock())
        self.assertEqual([(instance_repair.EVENT_START, 'evacuate'),
                          (instance_repair.EVENT_END, 'evacuate')],
                         self.events())

    def test_in_error_on_a_host_that_is_off_is_not_rebuilt_there(self):
        self.patch_conf_property('instance_repair_rebuild', True)
        self.host_off()
        self.nova.servers.get.return_value = test_repair._server('ERROR')
        self._instance()
        self.repair.check_now(mock.Mock())
        self.nova.servers.evacuate.assert_called_once_with(SERVER)

    def test_waited_for_and_told_once(self):
        self.host_off()
        self.nova.services.list.return_value = [_compute(forced_down=False)]
        self._instance()
        self.repair.check_now(mock.Mock())
        self.repair.check_now(mock.Mock())
        self.nova.servers.evacuate.assert_not_called()
        self.assertEqual([(instance_repair.EVENT_WAITING, 'evacuate')],
                         self.events())

    def test_waited_for_is_logged_again_while_it_lasts(self):
        self.host_off()
        self.nova.services.list.return_value = [_compute(forced_down=False)]
        self._instance()
        with self.waits() as lines, \
                mock.patch.object(host_down, 'time') as clock:
            for at, logged in ((1000, 1), (1300, 1), (1600, 2), (1900, 2)):
                clock.monotonic.return_value = at
                self.repair.check_now(mock.Mock())
                self.assertEqual(logged, len(lines), at)
        self.assertIn(' cluster=- : Instance ', lines[0])
        self.assertEqual([(instance_repair.EVENT_WAITING, 'evacuate')],
                         self.events())

    def test_nova_not_answering_does_not_end_the_wait(self):
        self.host_off()
        down = [_compute(forced_down=False)]
        self.nova.services.list.return_value = down
        self._instance()
        with self.waits() as lines:
            self.repair.check_now(mock.Mock())
            self.nova.services.list.side_effect = RuntimeError('503')
            self.repair.check_now(mock.Mock())
            self.nova.services.list.side_effect = None
            self.repair.check_now(mock.Mock())
            self.assertEqual(1, len(lines), lines)
            # Its host is up again.
            self.nova.services.list.return_value = [_compute('up', False)]
            self.repair.check_now(mock.Mock())
        self.assertEqual(2, len(lines), lines)
        self.assertIn('code=no_longer_waiting ', lines[1])
        self.assertEqual([(instance_repair.EVENT_WAITING, 'evacuate')],
                         self.events())

    def test_an_evacuation_nova_refuses_has_its_code(self):
        self.host_off()
        self.nova.servers.evacuate.side_effect = RuntimeError('no\nhost')
        self._instance()
        with self.waits() as lines:
            self.repair.check_now(mock.Mock())
        self.assertEqual(1, len(lines), lines)
        self.assertIn('code=evacuation_failed host=%s ' % HOST,
                      lines[0])
        self.assertNotIn('\n', lines[0])
        self.assertEqual([(instance_repair.EVENT_ERROR, 'evacuate')],
                         self.events())

    def test_not_evacuated_when_off(self):
        self.patch_conf_property('instance_repair_evacuate', False)
        self.host_off()
        self._instance()
        self.repair.check_now(mock.Mock())
        self.nova.servers.evacuate.assert_not_called()

    def test_given_up_is_told_as_an_error(self):
        self.host_off()
        self.nova.instance_action.list.return_value = [
            _evacuated('2026-12-18T08:48:00.000000'),
            _evacuated('2026-12-18T08:37:00.000000')]
        self.now = _time('2026-12-18T08:59:00')
        self._instance()
        self.repair.check_now(mock.Mock())
        self.assertEqual([(instance_repair.EVENT_ERROR, 'evacuate')],
                         self.events())
