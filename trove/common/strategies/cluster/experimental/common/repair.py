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

"""The task manager's repair of clusters: what a datastore does not bring
back by itself, done for every datastore alike.

The datastores fail over and catch up on their own, and the recovery
forms a cluster again after every member went down; neither starts a
member whose server is off. Nova shuts a server off by itself when it
finds its domain gone (powered off, killed: ``_sync_instance_power_state``
records a ``stop`` without a user), and nothing starts it again: the
cluster goes on short of the member. The repair starts it.

It starts only a member that is quiet to the control plane (its heartbeat
is stale), whose server Nova shut off by itself (its latest ``stop`` has
no user: one stopped through the API, on purpose, stays stopped), on a
host whose compute service is up (Nova's word on a server of a host it
does not hear from is old), and while neither the cluster nor any of its
members has a task. A start that does not bring the server up is tried
again after ``cluster_repair_start_interval`` seconds, at most
``cluster_repair_start_attempts`` times since the stop; the starts are
counted from the server's actions in Nova, so every task manager counts
the same and a task manager that starts again forgets nothing.

A member on a host that is down is not judged by its server's status, which
Nova no longer hears of: it is evacuated once the host is known to be off and
the operator lets it (``cluster_repair_evacuate``), and waited for, which is
told, until then: ``common.host_down``.

A member whose guest agent is heard but whose database stays down (its
status stopped, crashed, failed or unknown) for
``cluster_repair_database_down`` seconds while another member is healthy
has its database restarted, once; down as long again after that, it is
lost. A cluster none of whose members is healthy is not the repair's:
that is the datastore's recovery.

A member that is lost for good (its server gone, in ERROR, off and given
up on, or its database not coming up) is replaced, when the operator lets it
(``cluster_repair_replace``) and its datastore has a plugin:
``common.replace``.

The recovery hub runs the repair on every look at a cluster, after the
datastore's recovery; a look that started a member, or a replacement
under way, asks for another one, for it to be followed.
"""

import datetime
import time

from novaclient import exceptions as nova_exceptions
from oslo_log import log as logging
from oslo_utils import timeutils

from trove.cluster.tasks import ClusterTasks
from trove.common import cfg
from trove.common import clients
from trove.common import cluster_health as ch
from trove.common import context as trove_context
from trove.common import notification
from trove.common.strategies.cluster.experimental.common import health
from trove.common.strategies.cluster.experimental.common import host_down
from trove.common.strategies.cluster.experimental.common import replace
from trove.instance import models as inst_models
from trove.instance import service_status
from trove.instance.tasks import InstanceTasks
from trove import rpc
from trove.taskmanager import api as task_api

LOG = logging.getLogger(__name__)
CONF = cfg.CONF

# The extended property of a cluster that keeps the repair off it, or
# lets only some of it on: no more than the operator lets on.
AUTO_REPAIR = 'auto_repair'
OFF, START, REPLACE = 'off', 'start', 'replace'
LEVELS = (OFF, START, REPLACE)

EVENT_START = 'trove.cluster.repair.start'
EVENT_END = 'trove.cluster.repair.end'
EVENT_ERROR = 'trove.cluster.repair.error'
EVENT_WAITING = 'trove.cluster.repair.waiting'

# Seconds an evacuated member has to be heard from before it is told as an
# error.
EVACUATED_WITHIN = 1800


def _wanted(db_cluster):
    try:
        return db_cluster.get_properties().get(AUTO_REPAIR)
    except Exception:
        return None


def allows_start(db_cluster):
    """Whether the operator and the cluster let a member be started."""
    return bool(CONF.cluster_repair_start) and _wanted(db_cluster) != OFF


def allows_evacuate(db_cluster):
    """Whether the operator and the cluster let a member be evacuated from
    a host that is off.
    """
    return bool(CONF.cluster_repair_evacuate) and _wanted(db_cluster) != OFF


def allows_replace(db_cluster):
    """Whether the operator and the cluster let a lost member be
    replaced (``common.replace``).
    """
    return (bool(CONF.cluster_repair_replace) and
            _wanted(db_cluster) not in (OFF, START))


def notify(event_type, db_cluster, member, action, reason):
    try:
        payload = {
            'cluster_id': db_cluster.id,
            'cluster_name': db_cluster.name,
            'tenant_id': db_cluster.tenant_id,
            'instance_id': member.id,
            'instance_name': member.name,
            'action': action,
            'reason': reason,
            'region': CONF.region,
        }
        rpc.get_notifier(service='taskmanager').info(
            trove_context.TroveContext(), event_type, payload)
    except Exception:
        LOG.exception("The repair of cluster %s was not told.",
                      db_cluster.id)


_when = host_down.when


class StartDecision(object):
    """Whether to start a member's server, and why (or why not)."""

    def __init__(self, start, reason, again_in=None):
        self.start = start
        self.reason = reason
        # Seconds until the member is worth another look, if it is.
        self.again_in = again_in


class ClusterRepair(object):
    """The repair of the clusters of every datastore."""

    def __init__(self, nova_factory=None, now=None):
        self.nova_factory = nova_factory or clients.create_nova_client
        self._now = now or timeutils.utcnow
        # The members this task manager started, and when: the end of the
        # repair is told when one is heard from again.
        self.started = {}
        # The members this task manager had evacuated, and when.
        self.evacuated = {}
        # The members on a host that is down that are waited for, and what
        # for, with when it was last logged.
        self.waiting = {}
        # The members whose database this task manager sees down while
        # their agent is heard: since when, and when it restarted it.
        self.database_down = {}
        # The clusters whose last spread failover failed, and when.
        self.spread_failed = {}
        # The members this task manager is moving for a spread: their
        # cluster is followed until they are back.
        self.spread_moving = {}
        self.replacement = replace.MemberReplacement(notify, now=self._now)

    def check_now(self, context, db_cluster, members=None, manager=None):
        """One look at a cluster. Returns the seconds until the cluster
        is worth another look for the repair, or None.
        """
        if members is None:
            from trove.instance.models import DBInstance
            members = DBInstance.find_all(cluster_id=db_cluster.id,
                                          deleted=False).all()
        state = db_cluster.get_properties().get(replace.STATE)
        if state:
            # A replacement under way is followed to its end, whatever
            # the switches say now.
            return self.replacement.follow(context, db_cluster, manager,
                                           members, state)
        if not allows_start(db_cluster) and \
                not allows_replace(db_cluster) and \
                not allows_evacuate(db_cluster):
            return None
        if db_cluster.task_status != ClusterTasks.NONE:
            return None
        if not members or any(m.task_status not in health.SETTLED_TASKS
                              for m in members):
            if any(self._restarting(m) or self._spread_moving(m)
                   for m in members):
                # Our restart of a member runs: its end is looked at soon,
                # not at the next scan (production, 2026-11-01: the member
                # was up 25 s after the restart, its cluster recorded
                # HEALTHY four minutes later).
                return RESTART_FOLLOW
            return None
        for member in members:
            # Its move ended (no member has a task here).
            self.spread_moving.pop(member.id, None)
        stale = health.stale_members(m.id for m in members)
        heard = [m for m in members if m.id not in stale]
        self._ended(db_cluster, heard)
        down_in = self._database_down(context, db_cluster, members, heard,
                                      manager)
        if db_cluster.get_properties().get(replace.STATE):
            # The database-down step began a replacement.
            return down_in
        quiet = [m for m in members
                 if m.id in stale and m.compute_instance_id]
        if not quiet:
            spread_in = self._spread(context, db_cluster, members, manager)
            return _soonest(self._until_stale(db_cluster, members, stale),
                            down_in, spread_in)
        nova = self.nova_factory(context)
        computes = {}
        hosts = {}

        def compute_up(host):
            """Whether what Nova says of a server of the host holds: its
            compute service is up, or the host is off for good.
            """
            if host not in computes:
                computes[host] = self._compute_up(nova, host)
            if computes[host]:
                return True
            found = (host_down.look_up(nova, host, hosts)
                     if allows_evacuate(db_cluster) else None)
            return found is not None and found.off(self._now())

        again = None
        lost = []
        for member in quiet:
            decision = None
            try:
                server = nova.servers.get(member.compute_instance_id)
                away = host_down.decide(nova, server, hosts, self._now(),
                                        allows_evacuate(db_cluster))
                if away is None:
                    self.waiting.pop(member.id, None)
                    decision = self.start_decision(nova, member, computes,
                                                   server)
            except nova_exceptions.NotFound:
                away = None
            except Exception as err:
                LOG.warning("Cluster %s: member %s not looked at for a "
                            "start: %s", db_cluster.id, member.id, err)
                continue
            if away is not None:
                again = _soonest(again, away.again_in)
                if away.evacuate:
                    self._evacuate(nova, db_cluster, member, away.reason)
                elif away.given_up and allows_replace(db_cluster):
                    lost.append((member, away.reason))
                elif not away.under_way:
                    self._wait(db_cluster, member, away.reason,
                               event=(EVENT_ERROR if away.given_up
                                      else EVENT_WAITING))
                continue
            if member.id in self.evacuated:
                # On its new host, not heard from yet.
                again = _soonest(again, host_down.LOOK_EVERY)
                self._evacuated_in_time(db_cluster, member)
            if decision is not None and decision.start and \
                    allows_start(db_cluster):
                self._start(nova, db_cluster, member, decision.reason)
                decision.again_in = CONF.cluster_repair_start_interval
            elif decision is not None:
                LOG.debug("Cluster %s: member %s not started: %s",
                          db_cluster.id, member.id, decision.reason)
            if decision is not None and decision.again_in is not None:
                again = (decision.again_in if again is None
                         else min(again, decision.again_in))
            if allows_replace(db_cluster):
                try:
                    verdict = self.replacement.lost_decision(
                        nova, member, decision, compute_up)
                except Exception as err:
                    LOG.warning("Cluster %s: member %s not looked at for a "
                                "replacement: %s", db_cluster.id,
                                member.id, err)
                    continue
                if verdict.lost:
                    lost.append((member, verdict.reason))
        if lost and manager:
            # One at a time: the cluster is looked at again after it.
            member, reason = lost[0]
            later = self.replacement.begin(context, db_cluster, manager,
                                           members, member, reason)
            if later is not None:
                again = later if again is None else min(again, later)
        return _soonest(again, down_in)

    def _database_down(self, context, db_cluster, members, heard, manager):
        """The members whose agent is heard and whose database is down:
        restarted once after cluster_repair_database_down seconds, lost as
        long again after that. Returns the seconds until the next step is
        due, or None.
        """
        wait = CONF.cluster_repair_database_down
        heard_ids = {m.id for m in heard}
        statuses = health.service_statuses(heard_ids) if wait else {}
        down = [m for m in heard if statuses.get(m.id) in DATABASE_DOWN]
        down_ids = {m.id for m in down}
        # A database the restart is bringing up is not up yet: the
        # member keeps its place, neither up again nor down from now.
        restarting = {m.id for m in heard
                      if statuses.get(m.id) == RESTARTING_CODE}
        for member in heard:
            entry = self.database_down.get(member.id)
            if entry and member.id not in down_ids and \
                    member.id not in restarting:
                del self.database_down[member.id]
                if entry.get('restarted') is not None:
                    LOG.info("Cluster %s: the database of member %s is up "
                             "again.", db_cluster.id, member.name)
                    notify(EVENT_END, db_cluster, member, 'restart',
                           'its database is up again')
        for member_id in list(self.database_down):
            if member_id not in heard_ids:
                # Quiet now: the start of its server is the repair's step.
                del self.database_down[member_id]
        if not down or not allows_start(db_cluster):
            return None
        healthy = [m for m in heard if m.id not in down_ids and
                   statuses.get(m.id) == HEALTHY_CODE]
        if not healthy:
            # No member is healthy: the cluster's own recovery, not one
            # member's.
            return None
        now = time.monotonic()
        again = None
        for member in down:
            entry = self.database_down.setdefault(member.id, {'since': now})
            restarted = entry.get('restarted')
            if restarted is None:
                left = wait - (now - entry['since'])
                if left <= 0:
                    self._restart_database(context, db_cluster, member,
                                           manager, now - entry['since'])
                    entry['restarted'] = now
                    left = RESTART_FOLLOW
                again = _soonest(again, left)
                continue
            left = wait - (now - restarted)
            if left > 0:
                again = _soonest(again, left)
                continue
            if entry.get('lost') or not allows_replace(db_cluster) or \
                    not manager:
                continue
            entry['lost'] = True
            reason = ('its database has stayed down for %d s while its '
                      'guest agent is heard; a restart %d s ago did not '
                      'bring it up' % (now - entry['since'], now - restarted))
            LOG.warning("Cluster %s: member %s is lost: %s.", db_cluster.id,
                        member.name, reason)
            later = self.replacement.begin(context, db_cluster, manager,
                                           members, member, reason)
            again = _soonest(again, later)
        return again

    def _restart_database(self, context, db_cluster, member, manager,
                          down_for):
        reason = ('its database has stayed down for %d s while its guest '
                  'agent is heard' % down_for)
        # Two task managers look at every cluster: the one that takes the
        # member's task restarts it, the other leaves it be. Restarted
        # twice, a member back in its group after the first was put out
        # of it again by the second (production, 2026-11-01: a Group
        # Replication member DEGRADED "out of the group" three minutes
        # after it was back). A member whose task changed a short while
        # ago was just restarted by the other, or is busy.
        if not _take_member(member.id, InstanceTasks.REBOOTING):
            LOG.info("Cluster %s: member %s is not restarted here: its "
                     "task is taken or was changed less than %d s ago.",
                     db_cluster.id, member.name, RESTART_SPACING)
            return
        LOG.info("Cluster %s: restarting the database of member %s (%s): "
                 "%s.", db_cluster.id, member.name, member.id, reason)
        try:
            # The task manager's restart of an instance, as the API's
            # would be: the guest's restart, then the task back to none.
            task_api.API(_restart_context(db_cluster, member)).restart(
                member.id)
        except Exception as err:
            _take_member(member.id, InstanceTasks.NONE,
                         taken=InstanceTasks.REBOOTING)
            LOG.warning("Cluster %s: the database of member %s was not "
                        "restarted: %s", db_cluster.id, member.id, err)
            notify(EVENT_ERROR, db_cluster, member, 'restart',
                   '%s; the restart failed: %s' % (reason, err))
            return
        notify(EVENT_START, db_cluster, member, 'restart', reason)

    def _spread_moving(self, member):
        return (member.task_status == InstanceTasks.MIGRATING and
                member.id in self.spread_moving)

    def _restarting(self, member):
        entry = self.database_down.get(member.id)
        return (member.task_status == InstanceTasks.REBOOTING and
                entry is not None and entry.get('restarted') is not None)

    def _spread(self, context, db_cluster, members, manager):
        """cluster_redis_spread_masters: of a healthy cluster, one member
        that takes another's place (the datastore plugin's ``spread``
        picks it), under the cluster's task, so that one task manager of
        the two that look at a cluster does it. Returns the seconds until
        the cluster is worth another look, or None.
        """
        if not CONF.cluster_redis_spread_masters or not manager:
            return None
        plugin = replace.plugin_for(manager)
        spread = getattr(plugin, 'spread', None)
        if spread is None or not allows_start(db_cluster):
            return None
        if health.status_of(db_cluster.id) != ch.HEALTHY:
            return None
        failed = self.spread_failed.get(db_cluster.id)
        if failed is not None and time.monotonic() - failed < SPREAD_RETRY:
            return None
        nova = self.nova_factory(context)

        def host_of(member):
            try:
                server = nova.servers.get(member.compute_instance_id)
            except Exception as err:
                LOG.debug("Server of member %(member)s not read: %(err)s",
                          {'member': member.id, 'err': err})
                return None
            return getattr(server, 'OS-EXT-SRV-ATTR:host', None)

        hosts = []

        def candidates(member):
            # The hosts that can take the member: compute hosts up and
            # enabled, of its own host's kind (an Incus member to an Incus
            # host); Nova's filters, the member's group among them, have
            # the last word on the move.
            if not hosts:
                hosts.append(self._compute_hosts(nova))
            mine = host_of(member)
            kind = hosts[0].get(mine)
            return sorted(h for h, t in hosts[0].items()
                          if kind is not None and t == kind and h != mine)

        try:
            move = spread(context, db_cluster, members, host_of, candidates)
        except Exception:
            LOG.exception("Cluster %s: the spread was not worked out.",
                          db_cluster.id)
            return None
        if not move:
            return None
        if len(move) == 3:
            return self._spread_migrate(context, db_cluster, *move)
        member, reason = move
        if not replace.MemberReplacement._take(
                db_cluster, ClusterTasks.UPDATING_CLUSTER):
            # The other task manager took the cluster first.
            return None
        LOG.info("Cluster %s: %s.", db_cluster.id, reason)
        notify(EVENT_START, db_cluster, member, 'spread', reason)
        try:
            plugin.failover(context, member)
        except Exception as err:
            # A guest agent from before the call says so each time: not
            # tried again for SPREAD_RETRY seconds.
            self.spread_failed[db_cluster.id] = time.monotonic()
            LOG.warning("Cluster %(cluster)s: member %(member)s did not "
                        "take its master's place: %(err)s",
                        {'cluster': db_cluster.id, 'member': member.name,
                         'err': err})
            notify(EVENT_ERROR, db_cluster, member, 'spread',
                   '%s; the failover failed: %s' % (reason, err))
            return None
        finally:
            replace.MemberReplacement._release(db_cluster)
        self.spread_failed.pop(db_cluster.id, None)
        notify(EVENT_END, db_cluster, member, 'spread',
               'it took its master\'s place')
        return SPREAD_FOLLOW

    def _spread_migrate(self, context, db_cluster, member, reason, host):
        """A replica moved to a host without a master first, by the task
        manager's migrate of the instance under its task: one task manager
        moves it; the failover follows once it is back.
        """
        if not _take_member(member.id, InstanceTasks.MIGRATING):
            return None
        LOG.info("Cluster %s: %s.", db_cluster.id, reason)
        notify(EVENT_START, db_cluster, member, 'spread', reason)
        try:
            task_api.API(_migrate_context(db_cluster, member, host)).migrate(
                member.id, host)
        except Exception as err:
            _take_member(member.id, InstanceTasks.NONE,
                         taken=InstanceTasks.MIGRATING)
            self.spread_failed[db_cluster.id] = time.monotonic()
            LOG.warning("Cluster %(cluster)s: member %(member)s was not "
                        "moved to %(host)s: %(err)s",
                        {'cluster': db_cluster.id, 'member': member.name,
                         'host': host, 'err': err})
            notify(EVENT_ERROR, db_cluster, member, 'spread',
                   '%s; the move failed: %s' % (reason, err))
            return None
        self.spread_moving[member.id] = db_cluster.id
        return RESTART_FOLLOW

    @staticmethod
    def _compute_hosts(nova):
        """{host: hypervisor type} of the compute hosts up and enabled."""
        hosts = {}
        try:
            for hypervisor in nova.hypervisors.list():
                service = getattr(hypervisor, 'service', None) or {}
                host = service.get('host') if isinstance(service,
                                                         dict) else None
                if (host and getattr(hypervisor, 'state', None) == 'up' and
                        getattr(hypervisor, 'status', None) == 'enabled'):
                    hosts[host] = getattr(hypervisor, 'hypervisor_type',
                                          None)
        except Exception as err:
            LOG.debug("The compute hosts were not read: %s", err)
        return hosts

    @staticmethod
    def _until_stale(db_cluster, members, stale):
        """A cluster that is not healthy while none of its members is
        quiet yet: a member that just went down still has a fresh
        heartbeat, and nothing else would look at the cluster before the
        next scan. Looked at again when the oldest heartbeat goes stale.
        """
        if health.status_of(db_cluster.id) in (None, ch.HEALTHY):
            return None
        return health.seconds_to_expiry(
            m.id for m in members
            if m.id not in stale and m.compute_instance_id)

    def start_decision(self, nova, member, computes=None, server=None):
        """Whether to start the server of a member that is quiet."""
        return decide_start(nova, member, computes, now=self._now,
                            server=server)

    @staticmethod
    def _compute_up(nova, host):
        return compute_up(nova, host)

    def _start(self, nova, db_cluster, member, reason):
        LOG.info("Cluster %s: starting member %s (%s): %s.",
                 db_cluster.id, member.name, member.id, reason)
        try:
            started = start_server(nova, member.compute_instance_id)
        except Exception as err:
            LOG.warning("Cluster %s: member %s was not started: %s",
                        db_cluster.id, member.id, err)
            notify(EVENT_ERROR, db_cluster, member, 'start',
                   '%s; the start failed: %s' % (reason, err))
            return
        if not started:
            # The other task manager that watches the cluster started it
            # a moment before (both look on the same report): no error.
            LOG.info("Cluster %s: member %s is being started already.",
                     db_cluster.id, member.id)
            return
        self.started[member.id] = time.monotonic()
        notify(EVENT_START, db_cluster, member, 'start', reason)

    def _evacuate(self, nova, db_cluster, member, reason):
        LOG.info("Cluster %s: evacuating member %s (%s): %s.",
                 db_cluster.id, member.name, member.id, reason)
        try:
            sent = host_down.evacuate(nova, member.compute_instance_id)
        except Exception as err:
            self._wait(db_cluster, member,
                       '%s; the evacuation failed: %s' % (reason, err),
                       key=type(err).__name__, event=EVENT_ERROR)
            return
        if not sent:
            # By the other task manager that watches the cluster.
            LOG.info("Cluster %s: member %s is being evacuated already.",
                     db_cluster.id, member.id)
            return
        self.waiting.pop(member.id, None)
        self.evacuated[member.id] = time.monotonic()
        notify(EVENT_START, db_cluster, member, 'evacuate', reason)

    def _evacuated_in_time(self, db_cluster, member):
        waited = time.monotonic() - self.evacuated[member.id]
        if waited <= EVACUATED_WITHIN:
            return
        del self.evacuated[member.id]
        LOG.warning("Cluster %s: member %s is still quiet %d s after its "
                    "evacuation.", db_cluster.id, member.name, waited)
        notify(EVENT_ERROR, db_cluster, member, 'evacuate',
               'still quiet %d s after its evacuation' % waited)

    def _wait(self, db_cluster, member, reason, key=None,
              event=EVENT_WAITING):
        """A member on a host that is down is not brought back: told once
        for each reason (``key``, where the reason has a part that
        changes), and logged again while it lasts.
        """
        log, tell = host_down.to_tell(self.waiting, member.id, key or reason)
        if not log:
            return
        LOG.warning("Cluster %s: member %s (%s) is not evacuated: %s.",
                    db_cluster.id, member.name, member.id, reason)
        if tell:
            notify(event, db_cluster, member, 'evacuate', reason)

    def _ended(self, db_cluster, heard):
        for member in heard:
            self.waiting.pop(member.id, None)
            since = self.evacuated.pop(member.id, None)
            if since is not None:
                LOG.info("Cluster %s: member %s is back, %d s after its "
                         "evacuation.", db_cluster.id, member.name,
                         time.monotonic() - since)
                notify(EVENT_END, db_cluster, member, 'evacuate',
                       'heard from again %d s after its evacuation' %
                       (time.monotonic() - since))
            since = self.started.pop(member.id, None)
            if since is None:
                continue
            LOG.info("Cluster %s: member %s is back, %d s after its start.",
                     db_cluster.id, member.name, time.monotonic() - since)
            notify(EVENT_END, db_cluster, member, 'start',
                   'heard from again %d s after its start' %
                   (time.monotonic() - since))


# The statuses of a database that is down while its agent is heard.
DATABASE_DOWN = frozenset(status._code for status in (
    service_status.ServiceStatuses.SHUTDOWN,
    service_status.ServiceStatuses.CRASHED,
    service_status.ServiceStatuses.FAILED,
    service_status.ServiceStatuses.UNKNOWN))
HEALTHY_CODE = service_status.ServiceStatuses.HEALTHY._code
RESTARTING_CODE = service_status.ServiceStatuses.RESTARTING._code

# How soon a cluster is looked at again after a member took another's
# place (the next move, if another host has more than one), and how long
# a failover that failed is not tried again.
SPREAD_FOLLOW = 60
SPREAD_RETRY = 3600

# How long after its task last changed a member is not restarted: the
# other task manager's restart may have ended just now.
RESTART_SPACING = 60
# How soon a cluster is looked at again while the repair's restart of a
# member runs, and after it was sent.
RESTART_FOLLOW = 15


def _take_member(instance_id, task, taken=None):
    """Sets the task of a member that has ``taken`` (none by default) and
    has not changed for RESTART_SPACING seconds; a member's task is
    given back at once. Whether it was set: only one task manager sets
    it.
    """
    now = timeutils.utcnow()
    with inst_models.DBInstance.query() as query:
        query = query.filter_by(id=instance_id, deleted=False,
                                task_id=(taken or InstanceTasks.NONE).code)
        if taken is None:
            query = query.filter(
                inst_models.DBInstance.updated <
                now - datetime.timedelta(seconds=RESTART_SPACING))
        done = query.update({'task_id': task.code,
                             'task_description': task.db_text,
                             'updated': now}, synchronize_session=False)
    return bool(done)


def _migrate_context(db_cluster, member, host):
    """The task manager acting on the member, with the end of an
    instance migrate to notify, as the management API's start of one
    leaves it.
    """
    context = replace.tenant_context(db_cluster)
    context.notification = notification.DBaaSInstanceMigrate(
        context, request_id=context.request_id, server_type='taskmanager',
        tenant_id=db_cluster.tenant_id, client_ip=CONF.host,
        server_ip=CONF.host, instance_id=member.id, host=host)
    return context


def _restart_context(db_cluster, member):
    """The task manager acting on the member, with the end of an
    instance restart to notify, as the API's start of one leaves it.
    """
    context = replace.tenant_context(db_cluster)
    context.notification = notification.DBaaSInstanceRestart(
        context, request_id=context.request_id, server_type='taskmanager',
        tenant_id=db_cluster.tenant_id, client_ip=CONF.host,
        server_ip=CONF.host, instance_id=member.id)
    return context


def _soonest(*seconds):
    """The smallest of the given delays that are set, or None."""
    given = [s for s in seconds if s is not None]
    return min(given) if given else None


def decide_start(nova, member, computes=None, now=None, server=None):
    """Whether to start the server of an instance that is quiet to the
    control plane (a cluster member or a standalone instance alike):
    only one Nova shut off by itself, on a host whose compute service is
    up, not yet started ``cluster_repair_start_attempts`` times since,
    and not within ``cluster_repair_start_interval`` of the last start.
    """
    computes = {} if computes is None else computes
    now = now or timeutils.utcnow
    if server is None:
        server = nova.servers.get(member.compute_instance_id)
    if server.status != 'SHUTOFF':
        return StartDecision(False, 'the server is %s' % server.status)
    host = getattr(server, 'OS-EXT-SRV-ATTR:host', None)
    if host not in computes:
        computes[host] = compute_up(nova, host)
    if not computes[host]:
        return StartDecision(False, 'the compute service of host %s is '
                                    'not up' % host)
    actions = sorted(
        nova.instance_action.list(server.id),
        key=lambda a: _when(getattr(a, 'start_time', None)) or
        datetime.datetime.min,
        reverse=True)
    stops = [a for a in actions if a.action == 'stop']
    if not stops:
        return StartDecision(False, 'off without a stop')
    stop = stops[0]
    if getattr(stop, 'user_id', None):
        return StartDecision(False, 'stopped by user %s' % stop.user_id)
    stopped_at = _when(stop.start_time)
    starts = [a for a in actions if a.action == 'start' and
              stopped_at is not None and
              (_when(a.start_time) or stopped_at) > stopped_at]
    if len(starts) >= CONF.cluster_repair_start_attempts:
        return StartDecision(False, 'started %d times since Nova shut '
                                    'it off; given up' % len(starts))
    if starts:
        last = _when(starts[0].start_time)
        waited = (now() - last).total_seconds() if last else 0
        wait = CONF.cluster_repair_start_interval - waited
        if wait > 0:
            return StartDecision(False, 'started %d s ago' % waited,
                                 again_in=int(wait) + 1)
    return StartDecision(True, 'Nova shut it off by itself at %s%s' % (
        stop.start_time,
        ', start %d' % (len(starts) + 1) if starts else ''))


def compute_up(nova, host):
    """Whether the compute service of the host is up, by Nova."""
    if not host:
        return False
    try:
        services = nova.services.list(host=host, binary='nova-compute')
    except Exception as err:
        LOG.warning("The compute service of host %s could not be "
                    "looked up: %s", host, err)
        return False
    return any(getattr(s, 'state', None) == 'up' for s in services)


def start_server(nova, server_id):
    """Start a server. False when it is being started already (another
    task manager asked a moment before: Nova answers 409).
    """
    try:
        nova.servers.start(server_id)
    except nova_exceptions.Conflict:
        return False
    return True
