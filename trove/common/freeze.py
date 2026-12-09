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

"""Freezing an instance or a cluster: its owner can no longer reach nor
change it, while it keeps running, replicating and being looked after.

An administrator freezes (``freeze`` and ``unfreeze`` of the management
API's instance and cluster actions), for instance when the owner's
subscription ran out, and unfreezes when it is renewed. What is frozen is
a group: a cluster with all its members, or an instance with its replicas
(asked of any of them). A member of a cluster is frozen with its cluster
only.

While a group is frozen:

* the ports of its members on the user's network carry one security
  group, made for the group in the project of the service
  (``<freeze_security_group_name_prefix>-<the cluster's or the source's
  id>``), which lets in what comes from the ports that carry it and
  nothing else: the members go on talking to each other, replication and
  cluster membership are untouched, and nothing from outside the group
  reaches the databases. The management ports are not touched: heartbeats,
  repairs and the administrator's backups go on;
* the API refuses the owner everything that changes the instance or the
  cluster, with 409; showing, listing and deleting stay;
* the members are shown FROZEN, with why and since when;
* a lost member is not replaced (a replacement makes ports); it is once
  the group is unfrozen.

The security groups are changed in two passes, so that the members can
talk to each other at every moment: freezing first adds the group's
security group to every port, then takes the others off; unfreezing first
gives every port its former security groups back, then takes the group's
off. Connections under way from outside stop with the next packet.

What is wanted is written to the database first (``freezes``: FREEZING,
then FROZEN; UNFREEZING, then no row), and each port's former security
groups before the port is changed (``frozen_instances``), so that a call
made again, or the task manager's periodic look (``reconcile``), carries
on where a failure stopped. A failure leaves the group as far as it got
and frozen for the API. The periodic look also puts a frozen port right
again whose owner changed its security groups (the port is the owner's),
and removes what is left of a freeze whose members are all deleted.
"""

import copy
import datetime
import json
import traceback

from neutronclient.common import exceptions as neutron_exceptions
from oslo_log import log as logging

from trove.common import cfg
from trove.common import exception
from trove.common.i18n import _
from trove.common import notification
from trove.common import timeutils
from trove.db import models as dbmodels

CONF = cfg.CONF
LOG = logging.getLogger(__name__)

FREEZING = 'FREEZING'
FROZEN = 'FROZEN'
UNFREEZING = 'UNFREEZING'

INSTANCE = 'instance'
CLUSTER = 'cluster'

# Shown as the status of a frozen instance.
STATUS = 'FROZEN'


class DBFreeze(dbmodels.DatabaseModelBase):
    """A frozen group: ``group_id`` is the cluster's id, or the id of the
    replication source (of the instance itself when it has none) at the
    time it was frozen.
    """
    _data_fields = ['group_type', 'group_id', 'tenant_id', 'state',
                    'reason', 'security_group_id', 'created', 'updated']
    _table_name = 'freezes'


class DBFrozenInstance(dbmodels.DatabaseModelBase):
    """A frozen instance (its id is the instance's) and, as JSON, the
    security groups each of its ports had before: {port id: [ids]}.
    """
    _data_fields = ['freeze_id', 'ports', 'created', 'updated']
    _table_name = 'frozen_instances'

    def get_ports(self):
        return json.loads(self.ports) if self.ports else {}

    def set_ports(self, ports):
        self.ports = json.dumps(ports, sort_keys=True) if ports else None


def persisted_models():
    return {
        'freezes': DBFreeze,
        'frozen_instances': DBFrozenInstance,
    }


def _instance_models():
    # trove.instance.models imports this module.
    from trove.instance import models
    return models


def _cluster_models():
    from trove.cluster import models
    return models


# What the API and the views ask

def of_instance(instance_id):
    """The freeze of an instance, or None."""
    row = DBFrozenInstance.get_by(id=instance_id)
    if row is None:
        return None
    return DBFreeze.get_by(id=row.freeze_id)


def of_cluster(cluster_id):
    """The freeze of a cluster, or None."""
    return DBFreeze.get_by(group_id=cluster_id, group_type=CLUSTER)


def of(target_id):
    """The freeze of the instance or the cluster of that id, or None."""
    return of_instance(target_id) or of_cluster(target_id)


def of_instances(instance_ids):
    """{instance id: its freeze} of the frozen ones among the instances,
    in two queries.
    """
    instance_ids = list(instance_ids)
    if not instance_ids:
        return {}
    with DBFrozenInstance.query() as query:
        rows = query.filter(DBFrozenInstance.id.in_(instance_ids)).all()
    if not rows:
        return {}
    with DBFreeze.query() as query:
        freezes = {f.id: f for f in query.filter(
            DBFreeze.id.in_({row.freeze_id for row in rows})).all()}
    return {row.id: freezes[row.freeze_id] for row in rows
            if row.freeze_id in freezes}


def of_clusters(cluster_ids):
    """{cluster id: its freeze} of the frozen ones among the clusters."""
    cluster_ids = list(cluster_ids)
    if not cluster_ids:
        return {}
    with DBFreeze.query() as query:
        rows = query.filter(DBFreeze.group_type == CLUSTER).filter(
            DBFreeze.group_id.in_(cluster_ids)).all()
    return {row.group_id: row for row in rows}


def view(freeze):
    """What the API shows of a freeze: the group is frozen for its owner
    from the moment it is asked until it is unfrozen for good.
    """
    if freeze is None:
        return {'frozen': False, 'frozen_at': None, 'frozen_reason': None}
    return {'frozen': True,
            'frozen_at': timeutils.isotime(freeze.created),
            'frozen_reason': freeze.reason}


def shown_status(freeze, db_instance, status):
    """The status the API shows of an instance: FROZEN for a frozen one,
    unless a task is under way on it or failed.
    """
    if freeze is None:
        return status
    if db_instance.task_status != _instance_models().InstanceTasks.NONE:
        return status
    return STATUS


_UNSET = object()


def cached(target, load):
    """The freeze a view was given for what it shows (a list sets
    ``frozen_by`` on each, from one query), else the one ``load`` finds.
    """
    found = getattr(target, 'frozen_by', _UNSET)
    if found is _UNSET:
        found = load(target.id)
    return found


def refuse_owner(context, target_id):
    """Raise Frozen when the instance or cluster is frozen and the caller
    is not an administrator.
    """
    if not target_id or getattr(context, 'is_admin', False):
        return
    freeze = of(target_id)
    if freeze is None or freeze.tenant_id != context.project_id:
        # Another's: the request ends as it would without the freeze.
        return
    if freeze.group_type == CLUSTER and freeze.group_id == target_id:
        raise exception.Frozen(kind=_('Cluster'), id=target_id)
    raise exception.Frozen(kind=_('Instance'), id=target_id)


# The members of a group

def _replication_group(instance_ids):
    """The live instances bound by replication to those given, with
    them: sources and replicas, whatever was promoted since.
    """
    models = _instance_models()
    found = {}
    todo = set(instance_ids)
    while todo:
        instance_id = todo.pop()
        if instance_id in found:
            continue
        db_instance = models.DBInstance.get_by(id=instance_id,
                                               deleted=False)
        if db_instance is None:
            continue
        found[instance_id] = db_instance
        if db_instance.slave_of_id:
            todo.add(db_instance.slave_of_id)
        todo.update(replica.id for replica in models.DBInstance.find_all(
            slave_of_id=instance_id, deleted=False).all())
    return list(found.values())


def members(freeze):
    """The live instances of a frozen group, as they are now."""
    models = _instance_models()
    if freeze.group_type == CLUSTER:
        return models.DBInstance.find_all(cluster_id=freeze.group_id,
                                          deleted=False).all()
    recorded = {row.id for row in DBFrozenInstance.find_all(
        freeze_id=freeze.id).all()}
    recorded.add(freeze.group_id)
    return [db_instance for db_instance in _replication_group(recorded)
            if db_instance.cluster_id is None]


def _record(freeze, instance_id):
    """The row of a frozen instance, made when there is none."""
    row = DBFrozenInstance.get_by(id=instance_id)
    if row is None:
        row = DBFrozenInstance.create(id=instance_id, freeze_id=freeze.id)
    elif row.freeze_id != freeze.id:
        row.update(freeze_id=freeze.id)
    return row


# What the management API asks

def _busy(db_instance):
    task = db_instance.task_status
    models = _instance_models()
    return task != models.InstanceTasks.NONE and not task.is_error


def _check_free(db_instances):
    for db_instance in db_instances:
        if _busy(db_instance):
            raise exception.FreezeConflict(_(
                "Instance %(id)s has a task under way (%(task)s): try "
                "again once it ended.") % {
                    'id': db_instance.id,
                    'task': db_instance.task_status.action})


def user_ports(client, instance_id):
    """The ports of an instance outside the management networks."""
    ports = client.list_ports(name='trove-%s' % instance_id)['ports']
    return [port for port in ports
            if port['network_id'] not in CONF.management_networks]


def _check_ports(client, db_instances):
    for db_instance in db_instances:
        for port in user_ports(client, db_instance.id):
            if port.get('port_security_enabled') is False:
                raise exception.FreezeConflict(_(
                    "Port %(port)s of instance %(id)s has port security "
                    "off: security groups do not apply to it.") % {
                        'port': port['id'], 'id': db_instance.id})


def _set_state(freeze, state, only_from=None):
    """Whether the freeze took the state, in one statement; with
    ``only_from``, only when it is in one of those now.
    """
    with DBFreeze.query() as query:
        query = query.filter_by(id=freeze.id)
        if only_from:
            query = query.filter(DBFreeze.state.in_(only_from))
        done = bool(query.update(
            {'state': state, 'updated': timeutils.utcnow()},
            synchronize_session=False))
    if done:
        freeze.state = state
    return done


def _touch(freeze):
    with DBFreeze.query() as query:
        query.filter_by(id=freeze.id).update(
            {'updated': timeutils.utcnow()}, synchronize_session=False)


def _start(group_type, group_id, tenant_id, reason, db_instances):
    try:
        freeze = DBFreeze.create(group_type=group_type, group_id=group_id,
                                 tenant_id=tenant_id, state=FREEZING,
                                 reason=reason)
    except exception.DBConstraintError:
        # Asked twice at once: the other call's.
        freeze = DBFreeze.get_by(group_id=group_id)
        if freeze is None:
            raise
        return freeze
    for db_instance in db_instances:
        _record(freeze, db_instance.id)
    return freeze


def _group_of_instance(instance_id):
    models = _instance_models()
    db_instance = models.DBInstance.find_by(id=instance_id, deleted=False)
    if db_instance.cluster_id:
        raise exception.BadRequest(_(
            "Instance %(id)s is a member of cluster %(cluster)s: freeze "
            "or unfreeze the cluster.") % {
                'id': instance_id, 'cluster': db_instance.cluster_id})
    root = db_instance.slave_of_id or db_instance.id
    group = [member for member in _replication_group([root])
             if member.cluster_id is None]
    return db_instance, root, group


def _of_group(db_instances):
    """The freeze of the first frozen one among the instances of a
    group: one that joined a frozen group may not be recorded yet.
    """
    frozen = of_instances(db_instance.id for db_instance in db_instances)
    for db_instance in db_instances:
        if db_instance.id in frozen:
            return frozen[db_instance.id]
    return None


def _cluster(cluster_id):
    models = _cluster_models()
    try:
        return models.DBCluster.find_by(id=cluster_id, deleted=False)
    except exception.ModelNotFoundError:
        raise exception.ClusterNotFound(cluster=cluster_id)


def request_freeze(context, group_type, target_id, reason, client):
    """Freeze the group of an instance, or a cluster: what is wanted is
    recorded, the task manager does it. Asked again it is done again
    where it stopped; of a frozen group nothing is done.

    :param client: a Neutron client that sees the ports of the instances
    :returns: (the freeze, whether the task manager has work to do)
    """
    reason = (reason or '')[:255] or None
    if group_type == CLUSTER:
        db_cluster = _cluster(target_id)
        freeze = of_cluster(target_id)
        group_id, tenant_id = target_id, db_cluster.tenant_id
        group = _instance_models().DBInstance.find_all(
            cluster_id=target_id, deleted=False).all()
    else:
        db_instance, group_id, group = _group_of_instance(target_id)
        tenant_id = db_instance.tenant_id
        freeze = _of_group(group)
        db_cluster = None
    if freeze is not None:
        if freeze.state == FROZEN:
            # Nothing to do, unless an instance joined the group since.
            recorded = of_instances(member.id for member in group)
            return freeze, len(recorded) < len(group)
        _set_state(freeze, FREEZING, only_from=(FREEZING, UNFREEZING))
        return freeze, True
    if db_cluster is not None:
        from trove.cluster.tasks import ClusterTasks
        if db_cluster.task_id != ClusterTasks.NONE.code:
            raise exception.FreezeConflict(_(
                "Cluster %(id)s has a task under way (%(task)s): try "
                "again once it ended.") % {
                    'id': target_id, 'task': db_cluster.task_status.name})
    _check_free(group)
    _check_ports(client, group)
    return _start(group_type, group_id, tenant_id, reason, group), True


def request_unfreeze(context, group_type, target_id):
    """Unfreeze the group of an instance, or a cluster.

    :returns: (the freeze or None, whether the task manager has work)
    """
    if group_type == CLUSTER:
        _cluster(target_id)
        freeze = of_cluster(target_id)
    else:
        freeze = _of_group(_group_of_instance(target_id)[2])
    if freeze is None:
        return None, False
    _set_state(freeze, UNFREEZING, only_from=(FREEZING, FROZEN, UNFREEZING))
    return freeze, True


# What the task manager does

def security_group_name(freeze):
    return '%s-%s' % (CONF.freeze_security_group_name_prefix,
                      freeze.group_id)


def ensure_security_group(client, freeze):
    """The security group of a frozen group, made when missing: ingress
    from the ports that carry it, IPv4 and IPv6, and no other ingress
    (Neutron may give a new security group rules of the deployment's).
    """
    name = security_group_name(freeze)
    sg_id = None
    if freeze.security_group_id:
        try:
            client.show_security_group(freeze.security_group_id)
            sg_id = freeze.security_group_id
        except neutron_exceptions.NotFound:
            pass
    if sg_id is None:
        found = client.list_security_groups(name=name)['security_groups']
        if found:
            sg_id = found[0]['id']
        else:
            sg_id = client.create_security_group(body={'security_group': {
                'name': name,
                'description': 'Members of the frozen %s %s' % (
                    freeze.group_type, freeze.group_id),
            }})['security_group']['id']
    wanted = {'IPv4', 'IPv6'}
    rules = client.list_security_group_rules(
        security_group_id=sg_id)['security_group_rules']
    for rule in rules:
        if rule['direction'] != 'ingress':
            continue
        if (rule.get('remote_group_id') == sg_id and
                not rule.get('protocol') and
                not rule.get('remote_ip_prefix') and
                rule['ethertype'] in wanted):
            wanted.discard(rule['ethertype'])
        else:
            client.delete_security_group_rule(rule['id'])
    for ethertype in sorted(wanted):
        client.create_security_group_rule({'security_group_rule': {
            'direction': 'ingress',
            'ethertype': ethertype,
            'security_group_id': sg_id,
            'remote_group_id': sg_id,
        }})
    if freeze.security_group_id != sg_id:
        # This column alone: the state may have changed since the read.
        with DBFreeze.query() as query:
            query.filter_by(id=freeze.id).update(
                {'security_group_id': sg_id}, synchronize_session=False)
        freeze.security_group_id = sg_id
    return sg_id


def _current(freeze, states):
    """The freeze as the database has it now when it is still in one of
    the states, else None: another call changed what is wanted.
    """
    now = DBFreeze.get_by(id=freeze.id)
    if now is None or now.state not in states:
        return None
    return now


def _update_port(client, port, security_groups, secure=False):
    body = {'security_groups': security_groups}
    if secure:
        body['port_security_enabled'] = True
    client.update_port(port['id'], body={'port': body})
    port['security_groups'] = security_groups


def _close(client, freeze):
    """Put the group's security group, alone, on every port of its
    members. Returns how many ports were changed, or None when the
    freeze is no longer wanted.
    """
    sg_id = ensure_security_group(client, freeze)
    ports = []
    for db_instance in members(freeze):
        row = _record(freeze, db_instance.id)
        known = row.get_ports()
        for port in user_ports(client, db_instance.id):
            if port['id'] not in known:
                # Before the port is changed: what unfreezing gives back.
                known[port['id']] = [group for group in
                                     port.get('security_groups') or []
                                     if group != sg_id]
                row.set_ports(known)
                row.save()
            ports.append(port)
    changed = set()
    for port in ports:
        groups = port.get('security_groups') or []
        insecure = port.get('port_security_enabled') is False
        if sg_id not in groups or insecure:
            _update_port(client, port, groups + [sg_id], secure=insecure)
            changed.add(port['id'])
    if _current(freeze, (FREEZING, FROZEN)) is None:
        return None
    for port in ports:
        if port['security_groups'] != [sg_id]:
            _update_port(client, port, [sg_id])
            changed.add(port['id'])
    return len(changed)


def _former(client, row, port, sg_id):
    """The security groups a port goes back to: those recorded, or the
    instance's own when the port was never recorded.
    """
    former = row.get_ports().get(port['id'])
    if former is None:
        name = '%s-%s' % (CONF.trove_security_group_name_prefix, row.id)
        former = [group['id'] for group in client.list_security_groups(
            name=name)['security_groups']]
    return [group for group in former if group != sg_id]


def _open(client, freeze):
    """Give every port of the group its former security groups back.
    Returns whether it was done: False when the freeze is wanted again.
    """
    sg_id = freeze.security_group_id
    if not sg_id:
        found = client.list_security_groups(
            name=security_group_name(freeze))['security_groups']
        sg_id = found[0]['id'] if found else None
    models = _instance_models()
    rows = DBFrozenInstance.find_all(freeze_id=freeze.id).all()
    ports = []
    for row in rows:
        if models.DBInstance.get_by(id=row.id, deleted=False) is None:
            continue
        for port in user_ports(client, row.id):
            ports.append((port, _former(client, row, port, sg_id)))
    for port, former in ports:
        groups = port.get('security_groups') or []
        missing = [group for group in former if group not in groups]
        if missing:
            _update_port(client, port, groups + missing)
    if _current(freeze, (UNFREEZING,)) is None:
        return False
    for port, former in ports:
        if port['security_groups'] != former:
            _update_port(client, port, former)
    with DBFreeze.query() as query:
        if not query.filter_by(id=freeze.id, state=UNFREEZING).delete(
                synchronize_session=False):
            return False
    with DBFrozenInstance.query() as query:
        query.filter_by(freeze_id=freeze.id).delete(
            synchronize_session=False)
    _delete_security_group(client, sg_id)
    return True


def _delete_security_group(client, sg_id):
    if not sg_id:
        return
    try:
        client.delete_security_group(sg_id)
    except neutron_exceptions.NotFound:
        pass
    except Exception as err:
        LOG.warning("Security group %(sg)s of a freeze that ended was not "
                    "deleted: %(err)s", {'sg': sg_id, 'err': err})


_NOTIFICATIONS = {
    (INSTANCE, True): notification.DBaaSInstanceFreeze,
    (INSTANCE, False): notification.DBaaSInstanceUnfreeze,
    (CLUSTER, True): notification.DBaaSClusterFreeze,
    (CLUSTER, False): notification.DBaaSClusterUnfreeze,
}


def traits(freeze, target_id=None):
    """What the notifications of a freeze tell."""
    payload = {
        'tenant_id': freeze.tenant_id,
        'reason': freeze.reason,
        'instance_ids': sorted(row.id for row in DBFrozenInstance.find_all(
            freeze_id=freeze.id).all()),
    }
    if freeze.group_type == CLUSTER:
        payload['cluster_id'] = freeze.group_id
    else:
        payload['instance_id'] = target_id or freeze.group_id
    return payload


def _notification(context, freeze, freezing):
    """The notification of the request when the task comes from one,
    else one of the task manager's own (the periodic look).
    """
    wanted = _NOTIFICATIONS[(freeze.group_type, freezing)]
    found = getattr(context, 'notification', None)
    if not isinstance(found, wanted):
        # A notification is sent with its context, less the notification.
        context = copy.copy(context)
        found = wanted(context, request_id=context.request_id,
                       server_type='taskmanager', client_ip=None,
                       server_ip=None)
        context.notification = found
    payload = traits(freeze)
    # The instance the request named, when it named one.
    payload['instance_id'] = found.payload.get(
        'instance_id', payload.get('instance_id'))
    if payload['instance_id'] is None:
        del payload['instance_id']
    found.payload.update(payload)
    return found


def _fault(freeze, message, err):
    models = _instance_models()
    for row in DBFrozenInstance.find_all(freeze_id=freeze.id).all():
        try:
            models.save_instance_fault(row.id, message, str(err))
        except Exception:
            LOG.exception("The fault of instance %s was not saved.", row.id)


def apply(context, freeze_id, client):
    """Do what a freeze wants: freeze its group, or unfreeze it, and
    tell. A failure is told and leaves the freeze as it is, to be asked
    again.
    """
    freeze = DBFreeze.get_by(id=freeze_id)
    if freeze is None:
        return
    freezing = freeze.state != UNFREEZING
    told = _notification(context, freeze, freezing)
    _touch(freeze)
    try:
        if freezing:
            was = freeze.state
            if _close(client, freeze) is None:
                return
            if was != FROZEN and not _set_state(freeze, FROZEN,
                                                only_from=(FREEZING,)):
                # Another task manager told it.
                return
            LOG.info("The %(kind)s %(id)s is frozen (%(reason)s).",
                     {'kind': freeze.group_type, 'id': freeze.group_id,
                      'reason': freeze.reason})
        else:
            if not _open(client, freeze):
                return
            LOG.info("The %(kind)s %(id)s is no longer frozen.",
                     {'kind': freeze.group_type, 'id': freeze.group_id})
    except Exception as err:
        LOG.exception("The %(kind)s %(id)s was not %(what)s.",
                      {'kind': freeze.group_type, 'id': freeze.group_id,
                       'what': 'frozen' if freezing else 'unfrozen'})
        _fault(freeze, "The instance was not %s: the administrator asks "
               "again." % ('frozen' if freezing else 'unfrozen'), err)
        told.notify_exc_info(str(err), traceback.format_exc().splitlines())
        return
    if freezing:
        # With the members the freeze found.
        told.payload['instance_ids'] = traits(freeze)['instance_ids']
    told.notify_end()


def reconcile(context, client):
    """The periodic look at every freeze: a frozen port whose security
    groups were changed is put right, a freeze or an unfreeze that
    stopped half way is carried on, and what is left of a freeze whose
    members are all deleted is removed.
    """
    retry_before = timeutils.utcnow() - datetime.timedelta(
        seconds=CONF.freeze_retry_after)
    for freeze in DBFreeze.find_all().all():
        try:
            if not members(freeze) and not _group_lives(freeze):
                _forget(client, freeze)
            elif freeze.state == FROZEN:
                changed = _close(client, freeze)
                if changed:
                    LOG.warning("The %(kind)s %(id)s is frozen: %(n)d of "
                                "its ports were put right.",
                                {'kind': freeze.group_type,
                                 'id': freeze.group_id, 'n': changed})
            elif freeze.updated is None or freeze.updated < retry_before:
                apply(context, freeze.id, client)
        except Exception:
            LOG.exception("The freeze of %(kind)s %(id)s was not looked "
                          "at.", {'kind': freeze.group_type,
                                  'id': freeze.group_id})


def _group_lives(freeze):
    """Whether the cluster of a freeze is still there: its members may
    all be gone for a moment while one is replaced.
    """
    if freeze.group_type != CLUSTER:
        return False
    return _cluster_models().DBCluster.get_by(
        id=freeze.group_id, deleted=False) is not None


def _forget(client, freeze):
    with DBFrozenInstance.query() as query:
        query.filter_by(freeze_id=freeze.id).delete(
            synchronize_session=False)
    sg_id = freeze.security_group_id
    with DBFreeze.query() as query:
        query.filter_by(id=freeze.id).delete(synchronize_session=False)
    _delete_security_group(client, sg_id)
    LOG.info("The frozen %(kind)s %(id)s is gone: so is its freeze.",
             {'kind': freeze.group_type, 'id': freeze.group_id})


def forget_instance(client, instance_id):
    """An instance is deleted, its ports are: it is no longer frozen, nor
    is its group when it was the last of it.
    """
    row = DBFrozenInstance.get_by(id=instance_id)
    if row is None:
        return
    freeze = DBFreeze.get_by(id=row.freeze_id)
    row.delete()
    if freeze is None:
        return
    if DBFrozenInstance.find_all(freeze_id=freeze.id).count():
        return
    if _group_lives(freeze) and members(freeze):
        return
    _forget(client, freeze)


def security_groups_for_new_port(client, db_instance, security_groups):
    """The security groups of the user's port of an instance about to be
    made: those given, or the group's when the instance joins a frozen
    group (a replica of a frozen instance, a member added to a frozen
    cluster), with a function to call with the port's id once made.
    """
    freeze = None
    if db_instance.cluster_id:
        freeze = of_cluster(db_instance.cluster_id)
    elif db_instance.slave_of_id:
        freeze = of_instance(db_instance.slave_of_id)
    if freeze is None or freeze.state == UNFREEZING:
        return security_groups, lambda port_id: None
    sg_id = ensure_security_group(client, freeze)

    def made(port_id):
        row = _record(freeze, db_instance.id)
        known = row.get_ports()
        known[port_id] = list(security_groups)
        row.set_ports(known)
        row.save()

    return [sg_id], made
