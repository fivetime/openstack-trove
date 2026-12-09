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

import copy
import datetime
from unittest import mock

from neutronclient.common import exceptions as neutron_exceptions
import webob.exc

from trove.cluster.models import DBCluster
from trove.cluster import service as cluster_service
from trove.cluster.tasks import ClusterTasks
from trove.common import cfg
from trove.common.context import TroveContext
from trove.common import exception
from trove.common import freeze
from trove.common import notification
from trove.common.strategies.cluster.experimental.common import replace
from trove.common import timeutils
from trove.common import utils
from trove.common import wsgi
from trove.extensions.common import service as extension_service
from trove.extensions.mgmt.clusters import service as mgmt_cluster_service
from trove.extensions.mgmt.instances import service as mgmt_service
from trove.instance.models import DBInstance
from trove.instance.models import DBInstanceFault
from trove.instance import service as instance_service
from trove.instance.tasks import InstanceTasks
from trove.tests.unittests import trove_testtools
from trove.tests.unittests.util import util

CONF = cfg.CONF
MGMT_NET = 'net-mgmt'
USER_NET = 'net-user'


class FakeNeutron(object):
    """Ports, security groups and their rules, kept as Neutron keeps
    them as far as a freeze goes; every change of a port is noted.
    """

    def __init__(self):
        self.ports = {}
        self.groups = {}
        self.rules = {}
        self.updates = []
        self.fail_on = None
        self.before_update = None

    def add_instance(self, instance_id, groups=None):
        """A user port and a management port, named as Trove names them;
        the user port's id.
        """
        own = self.create_security_group(body={'security_group': {
            'name': 'trove_sg-%s' % instance_id}})['security_group']['id']
        for net, port_groups in ((USER_NET, groups or [own]),
                                 (MGMT_NET, ['sg-mgmt'])):
            port_id = 'port-%s-%s' % (net, instance_id)
            self.ports[port_id] = {
                'id': port_id, 'name': 'trove-%s' % instance_id,
                'network_id': net, 'security_groups': list(port_groups),
                'port_security_enabled': True}
        return 'port-%s-%s' % (USER_NET, instance_id)

    def user_groups(self, instance_id):
        return self.ports['port-%s-%s' % (USER_NET, instance_id)][
            'security_groups']

    def list_ports(self, name=None):
        return {'ports': [copy.deepcopy(port)
                          for port in self.ports.values()
                          if name is None or port['name'] == name]}

    def update_port(self, port_id, body=None):
        if self.before_update:
            self.before_update(port_id, body)
        if self.fail_on == port_id:
            raise neutron_exceptions.ServiceUnavailable()
        changes = body['port']
        for group in changes.get('security_groups', []):
            if group not in self.groups and group != 'sg-mgmt':
                raise neutron_exceptions.NotFound()
        self.ports[port_id].update(copy.deepcopy(changes))
        self.updates.append((port_id, list(changes['security_groups'])))

    def create_security_group(self, body=None):
        sg_id = 'sg-%s' % utils.generate_uuid()[:8]
        self.groups[sg_id] = dict(body['security_group'], id=sg_id)
        # As Neutron does: all out, and here what a deployment's default
        # rules may add.
        for index, (direction, cidr) in enumerate(
                (('egress', None), ('ingress', '0.0.0.0/0'))):
            self.rules['%s-default-%d' % (sg_id, index)] = {
                'id': '%s-default-%d' % (sg_id, index),
                'security_group_id': sg_id, 'direction': direction,
                'ethertype': 'IPv4', 'protocol': None,
                'remote_group_id': None, 'remote_ip_prefix': cidr}
        return {'security_group': self.groups[sg_id]}

    def show_security_group(self, sg_id):
        if sg_id not in self.groups:
            raise neutron_exceptions.NotFound()
        return {'security_group': self.groups[sg_id]}

    def list_security_groups(self, name=None):
        return {'security_groups': [group for group in self.groups.values()
                                    if group['name'] == name]}

    def delete_security_group(self, sg_id):
        if sg_id not in self.groups:
            raise neutron_exceptions.NotFound()
        if any(sg_id in port['security_groups']
               for port in self.ports.values()):
            raise neutron_exceptions.Conflict()
        del self.groups[sg_id]

    def list_security_group_rules(self, security_group_id=None):
        return {'security_group_rules': [
            rule for rule in self.rules.values()
            if rule['security_group_id'] == security_group_id]}

    def create_security_group_rule(self, body):
        rule = dict(body['security_group_rule'])
        rule.setdefault('protocol', None)
        rule.setdefault('remote_ip_prefix', None)
        rule['id'] = 'rule-%s' % utils.generate_uuid()[:8]
        self.rules[rule['id']] = rule

    def delete_security_group_rule(self, rule_id):
        del self.rules[rule_id]

    def ingress(self, sg_id):
        return sorted((rule['ethertype'], rule['remote_group_id'],
                       rule['remote_ip_prefix'], rule['protocol'])
                      for rule in self.rules.values()
                      if rule['security_group_id'] == sg_id and
                      rule['direction'] == 'ingress')


class FreezeTestBase(trove_testtools.TestCase):
    """On the real tables, against a Neutron that keeps what it is told."""

    def setUp(self):
        super(FreezeTestBase, self).setUp()
        try:
            util.init_db()
        except exception.BadRequest:
            pass
        self.patch_conf_property('management_networks', [MGMT_NET])
        self.tenant = utils.generate_uuid()
        self.neutron = FakeNeutron()
        self.admin = TroveContext(project_id='admin-project', is_admin=True)
        self.owner = TroveContext(project_id=self.tenant, is_admin=False)
        self.notifier = mock.patch.object(
            notification.rpc, 'get_notifier').start().return_value
        self.addCleanup(mock.patch.stopall)
        self.made = []
        self.addCleanup(self._clean)

    def _clean(self):
        for row in reversed(self.made):
            try:
                row.delete()
            except Exception:
                pass
        for model in (freeze.DBFrozenInstance, freeze.DBFreeze):
            with model.query() as query:
                query.delete(synchronize_session=False)

    def _instance(self, slave_of_id=None, cluster_id=None,
                  task=InstanceTasks.NONE):
        instance = DBInstance(task, id=utils.generate_uuid(), name='i',
                              tenant_id=self.tenant, cluster_id=cluster_id,
                              slave_of_id=slave_of_id,
                              datastore_version_id='v1',
                              created=timeutils.utcnow())
        instance.save()
        self.made.append(instance)
        self.neutron.add_instance(instance.id)
        return instance

    def _cluster(self, n=3, task=ClusterTasks.NONE):
        cluster = DBCluster(task, id=utils.generate_uuid(), name='c',
                            tenant_id=self.tenant,
                            datastore_version_id='v1',
                            created=timeutils.utcnow())
        cluster.save()
        self.made.append(cluster)
        return cluster, [self._instance(cluster_id=cluster.id)
                         for _ in range(n)]

    def _freeze(self, group_type, target_id, reason='expired'):
        found, work = freeze.request_freeze(self.admin, group_type,
                                            target_id, reason, self.neutron)
        if work:
            freeze.apply(self.admin, found.id, self.neutron)
        return freeze.DBFreeze.get_by(id=found.id)

    def _unfreeze(self, group_type, target_id):
        found, work = freeze.request_unfreeze(self.admin, group_type,
                                              target_id)
        if work:
            freeze.apply(self.admin, found.id, self.neutron)

    def _events(self):
        return [call.args[1] for call in self.notifier.info.call_args_list]


class TestFreeze(FreezeTestBase):

    def test_an_instance_is_frozen(self):
        instance = self._instance()
        before = list(self.neutron.user_groups(instance.id))
        found, work = freeze.request_freeze(
            self.admin, freeze.INSTANCE, instance.id, 'expired',
            self.neutron)
        self.assertTrue(work)
        # Frozen for its owner from the request on.
        self.assertEqual(freeze.FREEZING, found.state)
        self.assertRaises(exception.Frozen, freeze.refuse_owner,
                          self.owner, instance.id)
        # Nothing was changed yet.
        self.assertEqual(before, self.neutron.user_groups(instance.id))

        freeze.apply(self.admin, found.id, self.neutron)

        found = freeze.DBFreeze.get_by(id=found.id)
        self.assertEqual(freeze.FROZEN, found.state)
        self.assertEqual((freeze.INSTANCE, instance.id, self.tenant,
                          'expired'),
                         (found.group_type, found.group_id, found.tenant_id,
                          found.reason))
        sg_id = found.security_group_id
        self.assertEqual('trove-frozen-%s' % instance.id,
                         self.neutron.groups[sg_id]['name'])
        self.assertEqual([sg_id], self.neutron.user_groups(instance.id))
        # The management port keeps its own.
        self.assertEqual(
            ['sg-mgmt'],
            self.neutron.ports['port-%s-%s' % (MGMT_NET, instance.id)][
                'security_groups'])
        # What the port had is kept for the unfreeze.
        row = freeze.DBFrozenInstance.get_by(id=instance.id)
        self.assertEqual(
            {'port-%s-%s' % (USER_NET, instance.id): before},
            row.get_ports())
        self.assertEqual(['dbaas.instance_freeze.end'], self._events())
        payload = self.notifier.info.call_args.args[2]
        self.assertEqual((instance.id, [instance.id], 'expired',
                          self.tenant),
                         (payload['instance_id'], payload['instance_ids'],
                          payload['reason'], payload['tenant_id']))

    def test_the_security_group_lets_in_its_members_only(self):
        instance = self._instance()
        found = self._freeze(freeze.INSTANCE, instance.id)
        sg_id = found.security_group_id
        # The ingress rule the deployment gave the new group is gone.
        self.assertEqual([('IPv4', sg_id, None, None),
                          ('IPv6', sg_id, None, None)],
                         self.neutron.ingress(sg_id))
        # Looked at again, nothing is added.
        freeze.ensure_security_group(self.neutron, found)
        self.assertEqual(2, len(self.neutron.ingress(sg_id)))

    def test_every_port_joins_the_group_before_any_leaves_its_own(self):
        cluster, members = self._cluster()
        found = self._freeze(freeze.CLUSTER, cluster.id)
        sg_id = found.security_group_id
        updates = self.neutron.updates
        self.assertEqual(6, len(updates))
        # First pass: each port has its own and the group's.
        for port_id, groups in updates[:3]:
            self.assertEqual(2, len(groups))
            self.assertEqual(sg_id, groups[-1])
        # Second pass: the group's alone.
        self.assertEqual([[sg_id]] * 3, [g for _, g in updates[3:]])
        self.assertEqual({port for port, _ in updates[:3]},
                         {port for port, _ in updates[3:]})
        self.assertEqual(['dbaas.cluster_freeze.end'], self._events())
        payload = self.notifier.info.call_args.args[2]
        self.assertEqual(cluster.id, payload['cluster_id'])
        self.assertEqual(sorted(m.id for m in members),
                         payload['instance_ids'])
        self.assertNotIn('instance_id', payload)

    def test_a_replica_freezes_its_source_and_the_other_replicas(self):
        source = self._instance()
        replicas = [self._instance(slave_of_id=source.id) for _ in range(2)]
        found = self._freeze(freeze.INSTANCE, replicas[0].id)
        self.assertEqual(source.id, found.group_id)
        for instance in [source] + replicas:
            self.assertEqual([found.security_group_id],
                             self.neutron.user_groups(instance.id))
            self.assertEqual(found.id, freeze.of_instance(instance.id).id)
        # The event names the instance asked, and all that are frozen.
        payload = self.notifier.info.call_args.args[2]
        self.assertEqual(sorted(i.id for i in [source] + replicas),
                         payload['instance_ids'])

    def test_a_member_is_frozen_with_its_cluster_only(self):
        cluster, members = self._cluster()
        err = self.assertRaises(
            exception.BadRequest, freeze.request_freeze, self.admin,
            freeze.INSTANCE, members[0].id, None, self.neutron)
        self.assertIn(cluster.id, str(err))
        self.assertRaises(
            exception.BadRequest, freeze.request_unfreeze, self.admin,
            freeze.INSTANCE, members[0].id)

    def test_not_while_a_task_is_under_way(self):
        busy = self._instance(task=InstanceTasks.RESIZING)
        self.assertRaises(
            exception.FreezeConflict, freeze.request_freeze, self.admin,
            freeze.INSTANCE, busy.id, None, self.neutron)
        cluster, _ = self._cluster(task=ClusterTasks.GROWING_CLUSTER)
        self.assertRaises(
            exception.FreezeConflict, freeze.request_freeze, self.admin,
            freeze.CLUSTER, cluster.id, None, self.neutron)
        self.assertEqual([], freeze.DBFreeze.find_all().all())
        # An instance whose task failed can be frozen.
        failed = self._instance(task=InstanceTasks.BUILDING_ERROR_SERVER)
        self._freeze(freeze.INSTANCE, failed.id)
        self.assertIsNotNone(freeze.of_instance(failed.id))

    def test_not_with_port_security_off(self):
        instance = self._instance()
        port = 'port-%s-%s' % (USER_NET, instance.id)
        self.neutron.ports[port]['port_security_enabled'] = False
        err = self.assertRaises(
            exception.FreezeConflict, freeze.request_freeze, self.admin,
            freeze.INSTANCE, instance.id, None, self.neutron)
        self.assertIn(port, str(err))
        self.assertIsNone(freeze.of_instance(instance.id))

    def test_missing_ones_are_not_found(self):
        self.assertRaises(
            exception.ModelNotFoundError, freeze.request_freeze, self.admin,
            freeze.INSTANCE, 'none', None, self.neutron)
        self.assertRaises(
            exception.ClusterNotFound, freeze.request_freeze, self.admin,
            freeze.CLUSTER, 'none', None, self.neutron)

    def test_frozen_twice_is_frozen_once(self):
        instance = self._instance()
        first = self._freeze(freeze.INSTANCE, instance.id)
        updates = len(self.neutron.updates)
        found, work = freeze.request_freeze(
            self.admin, freeze.INSTANCE, instance.id, 'arrears',
            self.neutron)
        self.assertFalse(work)
        self.assertEqual(first.id, found.id)
        self.assertEqual(updates, len(self.neutron.updates))

    def test_a_failure_leaves_it_frozen_and_asked_again_it_ends(self):
        cluster, members = self._cluster()
        before = {m.id: list(self.neutron.user_groups(m.id))
                  for m in members}
        self.neutron.fail_on = 'port-%s-%s' % (USER_NET, members[1].id)
        found, _ = freeze.request_freeze(
            self.admin, freeze.CLUSTER, cluster.id, 'expired', self.neutron)
        freeze.apply(self.admin, found.id, self.neutron)

        self.assertEqual(freeze.FREEZING,
                         freeze.DBFreeze.get_by(id=found.id).state)
        self.assertEqual(['dbaas.cluster_freeze.error'], self._events())
        self.assertIn('message', self.notifier.info.call_args.args[2])
        fault = DBInstanceFault.find_by(instance_id=members[0].id)
        self.assertIn('not frozen', fault.message)
        self.assertRaises(exception.Frozen, freeze.refuse_owner,
                          self.owner, cluster.id)

        # The same call again.
        self.neutron.fail_on = None
        self.notifier.info.reset_mock()
        found, work = freeze.request_freeze(
            self.admin, freeze.CLUSTER, cluster.id, 'expired', self.neutron)
        self.assertTrue(work)
        freeze.apply(self.admin, found.id, self.neutron)
        found = freeze.DBFreeze.get_by(id=found.id)
        self.assertEqual(freeze.FROZEN, found.state)
        self.assertEqual(['dbaas.cluster_freeze.end'], self._events())
        for member in members:
            self.assertEqual([found.security_group_id],
                             self.neutron.user_groups(member.id))
            # What each port had before the first try, not what the first
            # try left on it.
            self.assertEqual(
                [before[member.id]],
                list(freeze.DBFrozenInstance.get_by(
                    id=member.id).get_ports().values()))

    def test_a_freeze_no_longer_wanted_stops_before_the_second_pass(self):
        cluster, members = self._cluster()
        found, _ = freeze.request_freeze(
            self.admin, freeze.CLUSTER, cluster.id, None, self.neutron)

        def unfreeze_meanwhile(port_id, body):
            self.neutron.before_update = None
            freeze.request_unfreeze(self.admin, freeze.CLUSTER, cluster.id)

        self.neutron.before_update = unfreeze_meanwhile
        freeze.apply(self.admin, found.id, self.neutron)
        # No port lost its own security group, nothing was told.
        self.assertEqual(3, len(self.neutron.updates))
        self.assertEqual(freeze.UNFREEZING,
                         freeze.DBFreeze.get_by(id=found.id).state)
        self.assertEqual([], self._events())
        # The unfreeze then gives every port what it had.
        freeze.apply(self.admin, found.id, self.neutron)
        for member in members:
            groups = self.neutron.user_groups(member.id)
            self.assertEqual(1, len(groups))
            self.assertEqual('trove_sg-%s' % member.id,
                             self.neutron.groups[groups[0]]['name'])
        self.assertEqual(['dbaas.cluster_unfreeze.end'], self._events())


class TestUnfreeze(FreezeTestBase):

    def test_every_port_gets_its_own_back_before_any_leaves_the_group(self):
        cluster, members = self._cluster()
        before = {m.id: list(self.neutron.user_groups(m.id))
                  for m in members}
        found = self._freeze(freeze.CLUSTER, cluster.id)
        sg_id = found.security_group_id
        del self.neutron.updates[:]
        self.notifier.info.reset_mock()

        self._unfreeze(freeze.CLUSTER, cluster.id)

        updates = self.neutron.updates
        self.assertEqual(6, len(updates))
        for _, groups in updates[:3]:
            self.assertEqual(2, len(groups))
            self.assertIn(sg_id, groups)
        for _, groups in updates[3:]:
            self.assertNotIn(sg_id, groups)
        for member in members:
            self.assertEqual(before[member.id],
                             self.neutron.user_groups(member.id))
        # Nothing is left.
        self.assertNotIn(sg_id, self.neutron.groups)
        self.assertIsNone(freeze.DBFreeze.get_by(id=found.id))
        self.assertEqual(
            [], freeze.DBFrozenInstance.find_all(freeze_id=found.id).all())
        self.assertIsNone(freeze.refuse_owner(self.owner, cluster.id))
        self.assertEqual(['dbaas.cluster_unfreeze.end'], self._events())
        payload = self.notifier.info.call_args.args[2]
        self.assertEqual(sorted(m.id for m in members),
                         payload['instance_ids'])

    def test_what_is_not_frozen_is_left_alone(self):
        instance = self._instance()
        self.assertEqual((None, False), freeze.request_unfreeze(
            self.admin, freeze.INSTANCE, instance.id))
        self.assertEqual([], self.neutron.updates)

    def test_asked_of_any_of_the_group(self):
        source = self._instance()
        replica = self._instance(slave_of_id=source.id)
        self._freeze(freeze.INSTANCE, source.id)
        self._unfreeze(freeze.INSTANCE, replica.id)
        self.assertIsNone(freeze.of_instance(source.id))
        self.assertIsNone(freeze.of_instance(replica.id))

    def test_a_failure_leaves_it_frozen_and_asked_again_it_ends(self):
        source = self._instance()
        replica = self._instance(slave_of_id=source.id)
        before = list(self.neutron.user_groups(replica.id))
        found = self._freeze(freeze.INSTANCE, source.id)
        self.notifier.info.reset_mock()
        self.neutron.fail_on = 'port-%s-%s' % (USER_NET, replica.id)

        self._unfreeze(freeze.INSTANCE, source.id)
        self.assertEqual(freeze.UNFREEZING,
                         freeze.DBFreeze.get_by(id=found.id).state)
        self.assertEqual(['dbaas.instance_unfreeze.error'], self._events())
        self.assertRaises(exception.Frozen, freeze.refuse_owner,
                          self.owner, replica.id)

        self.neutron.fail_on = None
        self._unfreeze(freeze.INSTANCE, source.id)
        self.assertIsNone(freeze.DBFreeze.get_by(id=found.id))
        self.assertEqual(before, self.neutron.user_groups(replica.id))

    def test_a_port_never_recorded_gets_the_instance_s_own_group(self):
        instance = self._instance()
        own = list(self.neutron.user_groups(instance.id))
        found = self._freeze(freeze.INSTANCE, instance.id)
        row = freeze.DBFrozenInstance.get_by(id=instance.id)
        row.set_ports({})
        row.save()
        self._unfreeze(freeze.INSTANCE, instance.id)
        self.assertEqual(own, self.neutron.user_groups(instance.id))
        self.assertIsNone(freeze.DBFreeze.get_by(id=found.id))

    def test_asked_of_one_that_joined_and_is_not_recorded_yet(self):
        source = self._instance()
        found = self._freeze(freeze.INSTANCE, source.id)
        replica = self._instance(slave_of_id=source.id)
        # Frozen again by the newcomer: the same freeze, which takes it.
        again, work = freeze.request_freeze(
            self.admin, freeze.INSTANCE, replica.id, None, self.neutron)
        self.assertEqual((found.id, True), (again.id, work))
        own = list(self.neutron.user_groups(replica.id))
        self.notifier.info.reset_mock()
        freeze.apply(self.admin, found.id, self.neutron)
        self.assertEqual([found.security_group_id],
                         self.neutron.user_groups(replica.id))
        self.assertEqual(['dbaas.instance_freeze.end'], self._events())
        self.assertEqual(
            sorted([source.id, replica.id]),
            self.notifier.info.call_args.args[2]['instance_ids'])
        self.notifier.info.reset_mock()
        self._unfreeze(freeze.INSTANCE, replica.id)
        self.assertIsNone(freeze.DBFreeze.get_by(id=found.id))
        self.assertEqual(own, self.neutron.user_groups(replica.id))
        self.assertEqual(['dbaas.instance_unfreeze.end'], self._events())

    def test_frozen_again_while_it_is_unfrozen(self):
        instance = self._instance()
        found = self._freeze(freeze.INSTANCE, instance.id)
        freeze.request_unfreeze(self.admin, freeze.INSTANCE, instance.id)
        again, work = freeze.request_freeze(
            self.admin, freeze.INSTANCE, instance.id, None, self.neutron)
        self.assertTrue(work)
        self.assertEqual((found.id, freeze.FREEZING),
                         (again.id, again.state))
        freeze.apply(self.admin, again.id, self.neutron)
        self.assertEqual(freeze.FROZEN,
                         freeze.DBFreeze.get_by(id=found.id).state)


class TestReconcile(FreezeTestBase):

    def test_a_port_its_owner_changed_is_put_right(self):
        instance = self._instance()
        before = list(self.neutron.user_groups(instance.id))
        found = self._freeze(freeze.INSTANCE, instance.id)
        port = 'port-%s-%s' % (USER_NET, instance.id)
        # The port is the owner's: a security group of the owner's that
        # lets everything in, and port security off on another try.
        theirs = self.neutron.create_security_group(body={
            'security_group': {'name': 'open'}})['security_group']['id']
        self.neutron.ports[port]['security_groups'] = [theirs]
        self.notifier.info.reset_mock()

        freeze.reconcile(self.admin, self.neutron)
        self.assertEqual([found.security_group_id],
                         self.neutron.user_groups(instance.id))
        # What the unfreeze gives back is what the port had at first.
        self.assertEqual({port: before}, freeze.DBFrozenInstance.get_by(
            id=instance.id).get_ports())
        self.assertEqual([], self._events())

        self.neutron.ports[port].update(security_groups=[],
                                        port_security_enabled=False)
        freeze.reconcile(self.admin, self.neutron)
        self.assertEqual([found.security_group_id],
                         self.neutron.user_groups(instance.id))
        self.assertTrue(self.neutron.ports[port]['port_security_enabled'])

        # Nothing to do: nothing done.
        del self.neutron.updates[:]
        freeze.reconcile(self.admin, self.neutron)
        self.assertEqual([], self.neutron.updates)

    def _aged(self, found, seconds):
        with freeze.DBFreeze.query() as query:
            query.filter_by(id=found.id).update(
                {'updated': timeutils.utcnow() -
                 datetime.timedelta(seconds=seconds)})

    def test_what_stopped_half_way_is_carried_on(self):
        instance = self._instance()
        found, _ = freeze.request_freeze(
            self.admin, freeze.INSTANCE, instance.id, 'expired',
            self.neutron)
        # Just asked: the task manager that was told is at it.
        freeze.reconcile(self.admin, self.neutron)
        self.assertEqual([], self.neutron.updates)
        self._aged(found, CONF.freeze_retry_after + 10)
        freeze.reconcile(self.admin, self.neutron)
        self.assertEqual(freeze.FROZEN,
                         freeze.DBFreeze.get_by(id=found.id).state)
        self.assertEqual(['dbaas.instance_freeze.end'], self._events())
        payload = self.notifier.info.call_args.args[2]
        self.assertEqual(('taskmanager', self.tenant, instance.id),
                         (payload['server_type'], payload['tenant_id'],
                          payload['instance_id']))

        self.notifier.info.reset_mock()
        freeze.request_unfreeze(self.admin, freeze.INSTANCE, instance.id)
        self._aged(found, CONF.freeze_retry_after + 10)
        freeze.reconcile(self.admin, self.neutron)
        self.assertIsNone(freeze.DBFreeze.get_by(id=found.id))
        self.assertEqual(['dbaas.instance_unfreeze.end'], self._events())

    def test_a_freeze_whose_instances_are_gone_is_removed(self):
        instance = self._instance()
        found = self._freeze(freeze.INSTANCE, instance.id)
        # Deleted without the freeze being told (the delete failed there).
        del self.neutron.ports['port-%s-%s' % (USER_NET, instance.id)]
        instance.deleted = True
        instance.save()
        freeze.reconcile(self.admin, self.neutron)
        self.assertIsNone(freeze.DBFreeze.get_by(id=found.id))
        self.assertIsNone(freeze.DBFrozenInstance.get_by(id=instance.id))
        self.assertNotIn(found.security_group_id, self.neutron.groups)

    def test_one_freeze_that_fails_does_not_stop_the_look(self):
        first = self._instance()
        second = self._instance()
        self._freeze(freeze.INSTANCE, first.id)
        found = self._freeze(freeze.INSTANCE, second.id)
        for instance in (first, second):
            self.neutron.ports['port-%s-%s' % (USER_NET, instance.id)][
                'security_groups'] = []
        self.neutron.fail_on = 'port-%s-%s' % (USER_NET, first.id)
        freeze.reconcile(self.admin, self.neutron)
        self.assertEqual([found.security_group_id],
                         self.neutron.user_groups(second.id))


class TestMembersComeAndGo(FreezeTestBase):

    def test_a_deleted_replica_leaves_the_others_frozen(self):
        source = self._instance()
        replica = self._instance(slave_of_id=source.id)
        found = self._freeze(freeze.INSTANCE, source.id)
        del self.neutron.ports['port-%s-%s' % (USER_NET, replica.id)]
        replica.deleted = True
        replica.save()
        freeze.forget_instance(self.neutron, replica.id)
        self.assertIsNone(freeze.of_instance(replica.id))
        self.assertEqual(found.id, freeze.of_instance(source.id).id)
        self.assertIn(found.security_group_id, self.neutron.groups)

    def test_the_last_one_deleted_takes_the_freeze_with_it(self):
        cluster, members = self._cluster()
        found = self._freeze(freeze.CLUSTER, cluster.id)
        cluster.deleted = True
        cluster.save()
        for member in members:
            self.assertIn(found.security_group_id, self.neutron.groups)
            del self.neutron.ports['port-%s-%s' % (USER_NET, member.id)]
            member.deleted = True
            member.save()
            freeze.forget_instance(self.neutron, member.id)
        self.assertNotIn(found.security_group_id, self.neutron.groups)
        self.assertIsNone(freeze.DBFreeze.get_by(id=found.id))
        # One that was never frozen.
        freeze.forget_instance(self.neutron, self._instance().id)

    def test_an_instance_that_joins_a_frozen_group_is_frozen(self):
        source = self._instance()
        found = self._freeze(freeze.INSTANCE, source.id)
        replica = self._instance(slave_of_id=source.id)
        groups, made = freeze.security_groups_for_new_port(
            self.neutron, replica, ['sg-own'])
        self.assertEqual([found.security_group_id], groups)
        made('port-new')
        self.assertEqual(found.id, freeze.of_instance(replica.id).id)
        self.assertEqual({'port-new': ['sg-own']},
                         freeze.DBFrozenInstance.get_by(
                             id=replica.id).get_ports())

        cluster, members = self._cluster()
        found = self._freeze(freeze.CLUSTER, cluster.id)
        added = self._instance(cluster_id=cluster.id)
        groups, made = freeze.security_groups_for_new_port(
            self.neutron, added, ['sg-own'])
        self.assertEqual([found.security_group_id], groups)

    def test_an_instance_that_joins_no_frozen_group_is_not(self):
        source = self._instance()
        replica = self._instance(slave_of_id=source.id)
        for instance in (source, replica):
            groups, made = freeze.security_groups_for_new_port(
                self.neutron, instance, ['sg-own'])
            self.assertEqual(['sg-own'], groups)
            made('port-new')
            self.assertIsNone(freeze.of_instance(instance.id))
        # Nor one whose group is being unfrozen.
        self._freeze(freeze.INSTANCE, source.id)
        freeze.request_unfreeze(self.admin, freeze.INSTANCE, source.id)
        later = self._instance(slave_of_id=source.id)
        groups, _ = freeze.security_groups_for_new_port(
            self.neutron, later, ['sg-own'])
        self.assertEqual(['sg-own'], groups)

    def test_a_replica_made_while_frozen_is_unfrozen_with_the_group(self):
        source = self._instance()
        self._freeze(freeze.INSTANCE, source.id)
        replica = self._instance(slave_of_id=source.id)
        own = list(self.neutron.user_groups(replica.id))
        # The periodic look finds the member the freeze did not know.
        freeze.reconcile(self.admin, self.neutron)
        self.assertIsNotNone(freeze.of_instance(replica.id))
        self._unfreeze(freeze.INSTANCE, source.id)
        self.assertEqual(own, self.neutron.user_groups(replica.id))

    def test_a_lost_member_of_a_frozen_cluster_is_not_replaced(self):
        cluster, members = self._cluster()
        self._freeze(freeze.CLUSTER, cluster.id)
        notify = mock.Mock()
        plugin = mock.Mock()
        replacement = replace.MemberReplacement(
            notify, plugins=lambda m: plugin)
        for _ in range(2):
            self.assertEqual(replace.FOLLOW_EVERY * 4, replacement.begin(
                mock.Mock(), cluster, 'valkey', members, members[0],
                'its server is gone'))
        plugin.can_replace.assert_not_called()
        # Told once.
        self.assertEqual(1, notify.call_count)
        self.assertEqual('trove.cluster.repair.error',
                         notify.call_args[0][0])
        self.assertIn('frozen', notify.call_args[0][4])
        # Unfrozen, the replacement goes its way.
        self._unfreeze(freeze.CLUSTER, cluster.id)
        plugin.can_replace.return_value = (False, 'not now')
        replacement.begin(mock.Mock(), cluster, 'valkey', members,
                          members[0], 'its server is gone')
        plugin.can_replace.assert_called_once()


class TestTheOwnerIsRefused(FreezeTestBase):

    def _request(self, method, context=None):
        request = mock.Mock(method=method)
        request.environ = {wsgi.CONTEXT_KEY: context or self.owner}
        return request

    def test_the_owner_not_the_administrator_nor_another_tenant(self):
        cluster, members = self._cluster()
        self._freeze(freeze.CLUSTER, cluster.id)
        err = self.assertRaises(exception.Frozen, freeze.refuse_owner,
                                self.owner, cluster.id)
        self.assertEqual('Cluster %s is frozen.' % cluster.id, str(err))
        err = self.assertRaises(exception.Frozen, freeze.refuse_owner,
                                self.owner, members[0].id)
        self.assertEqual('Instance %s is frozen.' % members[0].id, str(err))
        self.assertIsNone(freeze.refuse_owner(self.admin, cluster.id))
        # Another tenant's request ends as without the freeze.
        other = TroveContext(project_id='other', is_admin=False)
        self.assertIsNone(freeze.refuse_owner(other, cluster.id))

    def test_it_is_a_conflict(self):
        inverted = wsgi.Resource(
            instance_service.InstanceController(), None, None,
            wsgi.Controller.exception_map).model_exception_map
        self.assertIs(webob.exc.HTTPConflict, inverted[exception.Frozen])
        self.assertIs(webob.exc.HTTPConflict,
                      inverted[exception.FreezeConflict])

    def test_an_instance_is_read_and_deleted_not_changed(self):
        instance = self._instance()
        self._freeze(freeze.INSTANCE, instance.id)
        controller = instance_service.InstanceController()
        args = {'id': instance.id, 'tenant_id': self.tenant}
        for action, method in (('show', 'GET'), ('backups', 'GET'),
                               ('delete', 'DELETE')):
            controller.refuse_frozen(action, self._request(method), args)
        for action, method in (('action', 'POST'), ('update', 'PUT'),
                               ('edit', 'PATCH'), ('module_apply', 'POST'),
                               ('guest_log_action', 'POST'),
                               ('module_remove', 'DELETE')):
            self.assertRaises(exception.Frozen, controller.refuse_frozen,
                              action, self._request(method), args)
        # The administrator changes it.
        controller.refuse_frozen(
            'action', self._request('POST', self.admin), args)
        # Creating takes no id.
        controller.refuse_frozen('create', self._request('POST'),
                                 {'tenant_id': self.tenant, 'body': {}})

    def test_its_users_databases_and_root_are_read_not_changed(self):
        instance = self._instance()
        self._freeze(freeze.INSTANCE, instance.id)
        args = {'instance_id': instance.id, 'tenant_id': self.tenant}
        for controller in (extension_service.UserController(),
                           extension_service.SchemaController(),
                           extension_service.UserAccessController(),
                           extension_service.RootController()):
            controller.refuse_frozen('index', self._request('GET'), args)
            for action, method in (('create', 'POST'), ('delete', 'DELETE'),
                                   ('update', 'PUT')):
                self.assertRaises(
                    exception.Frozen, controller.refuse_frozen, action,
                    self._request(method), args)

    def test_a_cluster_is_read_and_deleted_not_changed(self):
        cluster, members = self._cluster()
        self._freeze(freeze.CLUSTER, cluster.id)
        controller = cluster_service.ClusterController()
        args = {'id': cluster.id, 'tenant_id': self.tenant}
        controller.refuse_frozen('show', self._request('GET'), args)
        controller.refuse_frozen('delete', self._request('DELETE'), args)
        controller.refuse_frozen(
            'action', self._request('POST'),
            dict(args, body={'reset-status': {'force_delete': True}}))
        for body in ({'grow': []}, {'shrink': []}, {'restart': {}},
                     {'upgrade': {}}, {'reset-status': {}}):
            self.assertRaises(
                exception.Frozen, controller.refuse_frozen, 'action',
                self._request('POST'), dict(args, body=body))
        # The root of a cluster is asked by the cluster's id.
        self.assertRaises(
            exception.Frozen,
            extension_service.RootController().refuse_frozen, 'create',
            self._request('POST'),
            {'instance_id': cluster.id, 'tenant_id': self.tenant})
        # A member, through the instances' API.
        self.assertRaises(
            exception.Frozen,
            instance_service.InstanceController().refuse_frozen, 'action',
            self._request('POST'),
            {'id': members[0].id, 'tenant_id': self.tenant})

    def test_the_management_api_is_not_refused(self):
        instance = self._instance()
        self._freeze(freeze.INSTANCE, instance.id)
        for controller in (mgmt_service.MgmtInstanceController(),
                           mgmt_cluster_service.MgmtClusterController()):
            controller.refuse_frozen(
                'action', self._request('POST'),
                {'id': instance.id, 'tenant_id': self.tenant})


class TestWhatIsShown(FreezeTestBase):

    def test_frozen_since_when_and_why(self):
        instance = self._instance()
        self.assertEqual(
            {'frozen': False, 'frozen_at': None, 'frozen_reason': None},
            freeze.view(freeze.of_instance(instance.id)))
        found = self._freeze(freeze.INSTANCE, instance.id, 'arrears')
        shown = freeze.view(freeze.of_instance(instance.id))
        self.assertEqual((True, 'arrears'),
                         (shown['frozen'], shown['frozen_reason']))
        self.assertEqual(timeutils.isotime(found.created),
                         shown['frozen_at'])

    def test_the_status_is_frozen_unless_a_task_shows(self):
        instance = self._instance()
        self.assertEqual('ACTIVE',
                         freeze.shown_status(None, instance, 'ACTIVE'))
        found = self._freeze(freeze.INSTANCE, instance.id)
        for status in ('ACTIVE', 'HEALTHY', 'SHUTDOWN', 'ERROR'):
            self.assertEqual(
                'FROZEN', freeze.shown_status(found, instance, status))
        instance.task_status = InstanceTasks.DELETING
        self.assertEqual(
            'SHUTDOWN', freeze.shown_status(found, instance, 'SHUTDOWN'))

    def test_the_freezes_of_a_list_at_once(self):
        frozen = self._instance()
        other = self._instance()
        found = self._freeze(freeze.INSTANCE, frozen.id)
        self.assertEqual(
            {frozen.id: found.id},
            {key: value.id for key, value in freeze.of_instances(
                [frozen.id, other.id]).items()})
        self.assertEqual({}, freeze.of_instances([]))
        cluster, _ = self._cluster()
        idle, _ = self._cluster()
        found = self._freeze(freeze.CLUSTER, cluster.id)
        self.assertEqual(
            {cluster.id: found.id},
            {key: value.id for key, value in freeze.of_clusters(
                [cluster.id, idle.id]).items()})
        # What a list gave a view is used, found or not.
        target = mock.Mock(id=frozen.id, frozen_by=None)
        self.assertIsNone(freeze.cached(target, freeze.of_instance))
        self.assertIsNotNone(freeze.cached(frozen, freeze.of_instance))


class TestTheManagementAction(FreezeTestBase):

    def setUp(self):
        super(TestTheManagementAction, self).setUp()
        mock.patch.object(mgmt_service.clients, 'create_neutron_client',
                          return_value=self.neutron).start()
        # The real API of the task manager, less its RPC client: what a
        # cast does to the notification is part of what is told.
        self.rpc_client = mock.Mock()

        def init(api, context):
            api.context = context
            api.client = self.rpc_client

        mock.patch.object(mgmt_service.task_api.API, '__init__',
                          init).start()
        self.cast = self.rpc_client.prepare.return_value.cast
        self.request = mock.Mock(remote_addr='192.0.2.1', host='trove')
        self.request.environ = {wsgi.CONTEXT_KEY: self.admin}

    def test_an_instance_is_frozen_then_unfrozen(self):
        instance = self._instance()
        controller = mgmt_service.MgmtInstanceController()
        result = controller.action(
            self.request, {'freeze': {'reason': 'expired'}}, 'admin-project',
            instance.id)
        self.assertEqual(202, result.status)
        found = freeze.of_instance(instance.id)
        self.cast.assert_called_once_with(self.admin, 'apply_freeze',
                                          freeze_id=found.id)
        self.assertEqual(['dbaas.instance_freeze.start'], self._events())
        payload = self.notifier.info.call_args.args[2]
        self.assertEqual((instance.id, self.tenant, 'expired'),
                         (payload['instance_id'], payload['tenant_id'],
                          payload['reason']))
        # What the task manager gets with the cast ends the same event.
        received = TroveContext.from_dict(self.admin.to_dict())
        self.assertEqual(self.admin.request_id,
                         received.notification.request_id)
        freeze.apply(received, found.id, self.neutron)
        self.assertEqual('dbaas.instance_freeze.end', self._events()[-1])

        # Asked again: nothing to do, told as done.
        self.notifier.info.reset_mock()
        self.cast.reset_mock()
        result = controller.action(
            self.request, {'freeze': {}}, 'admin-project', instance.id)
        self.assertEqual(202, result.status)
        self.cast.assert_not_called()
        self.assertEqual(['dbaas.instance_freeze.start',
                          'dbaas.instance_freeze.end'], self._events())

        self.notifier.info.reset_mock()
        result = controller.action(
            self.request, {'unfreeze': {}}, 'admin-project', instance.id)
        self.assertEqual(202, result.status)
        self.cast.assert_called_once_with(self.admin, 'apply_freeze',
                                          freeze_id=found.id)
        self.assertEqual(['dbaas.instance_unfreeze.start'], self._events())

    def test_a_cluster_is_frozen(self):
        cluster, members = self._cluster()
        controller = mgmt_cluster_service.MgmtClusterController()
        result = controller.action(
            self.request, {'freeze': {'reason': 'arrears'}},
            'admin-project', cluster.id)
        self.assertEqual(202, result.status)
        self.cast.assert_called_once_with(
            self.admin, 'apply_freeze',
            freeze_id=freeze.of_cluster(cluster.id).id)
        self.assertEqual(['dbaas.cluster_freeze.start'], self._events())
        self.assertEqual(cluster.id,
                         self.notifier.info.call_args.args[2]['cluster_id'])
        # Not frozen: nothing to unfreeze, told as done.
        idle, _ = self._cluster()
        self.notifier.info.reset_mock()
        self.cast.reset_mock()
        controller.action(self.request, {'unfreeze': {}}, 'admin-project',
                          idle.id)
        self.cast.assert_not_called()
        self.assertEqual(['dbaas.cluster_unfreeze.start',
                          'dbaas.cluster_unfreeze.end'], self._events())

    def test_one_action_at_a_time_and_of_the_schema(self):
        instance = self._instance()
        controller = mgmt_service.MgmtInstanceController()
        self.assertRaises(
            exception.BadRequest, controller.action, self.request,
            {'freeze': {}, 'unfreeze': {}}, 'admin-project', instance.id)
        for good in ({'freeze': {'reason': 'expired'}}, {'freeze': {}},
                     {'unfreeze': {}}):
            controller.validate_request('action', {'body': good})
        for bad in ({'freeze': {'reason': 1}}, {'freeze': {'why': 'x'}},
                    {'freeze': {'reason': 'x' * 256}}):
            self.assertRaises(exception.BadRequest,
                              controller.validate_request, 'action',
                              {'body': bad})

    def test_only_an_administrator(self):
        instance = self._instance()
        self.request.environ = {wsgi.CONTEXT_KEY: self.owner}
        self.request.environ['trove.context'] = self.owner
        self.assertRaises(
            exception.Forbidden,
            mgmt_service.MgmtInstanceController().action, self.request,
            {'freeze': {}}, self.tenant, instance.id)
        self.assertIsNone(freeze.of_instance(instance.id))
