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


"""A server on a host that is down: whether the repair (of the clusters,
``common.repair``, and of the standalone instances,
``taskmanager.instance_repair``) brings it back on another host.

Nobody reports on the servers of a host that lost its power: Nova goes on
showing them ACTIVE, the last it heard. So the host is asked about before
the status of the server is believed.

Nova's word that a compute service is down is no proof that its host is: one
that lost its network alone still runs its servers, which still write to
their volumes, and a second copy of a server on the same volume ruins it.
The host counts as off only when all of these hold:

* the compute service is down and ``forced_down``: whoever fenced the host
  (cut its power and made sure) sets it, and nothing else should;
* the service has not reported for ``repair_evacuate_silence`` seconds: one
  that still does runs on a host that is not off, whatever the flag says;
* the service is not disabled for a reason that is not the outage, where the
  operator lists the reasons that are (``repair_evacuate_disabled_reasons``).
  A host that was fenced and is back stays forced down until it is let in
  for good, and its nova-compute starts the servers left to it before it
  reports: silent, forced down, and not off.

A server on such a host is evacuated by Nova, which keeps its id, its
volumes and its ports, and picks the host by the server's own rules (its
server group). A server stopped through the API is left as it is. On a host
that is down and not known to be off the repair waits, and says so.

The evacuations are counted from the server's actions in Nova since the host
was last heard from, so every task manager counts the same.
"""

import re
import time

from novaclient import exceptions as nova_exceptions
from oslo_log import log as logging
from oslo_utils import timeutils

from trove.common import cfg

LOG = logging.getLogger(__name__)
CONF = cfg.CONF

# The statuses of a server Nova evacuates: what it last heard of a server
# that ran (a reboot may have been under way), and one in ERROR (an
# evacuation that found no host leaves it there).
RUNNING = ('ACTIVE', 'REBOOT', 'HARD_REBOOT', 'ERROR')
# Seconds until a server on a host that is down is worth another look.
LOOK_EVERY = 60
# Seconds after which a server still waited for is logged again: an alert on
# the log then lasts as long as the wait, and ends with it.
LOG_AGAIN = 600

# Why a server on a host that is down is not evacuated (see Waits).
# Somebody has to look:
HOST_NOT_PROVEN_OFF = 'host_not_proven_off'
DISABLED_OTHERWISE = 'disabled_otherwise'
LAST_REPORT_UNKNOWN = 'last_report_unknown'
SERVER_NOT_EVACUABLE = 'server_not_evacuable'
EVACUATION_FAILED = 'evacuation_failed'
GIVEN_UP = 'given_up'
# As it should be:
REPORTED_RECENTLY = 'reported_recently'
NOT_ALLOWED = 'not_allowed'
STOPPED_BEFORE = 'stopped_before'
HOST_NOT_OFF_ANY_MORE = 'host_not_off_any_more'
NO_LONGER_WAITING = 'no_longer_waiting'


def when(value):
    try:
        return timeutils.normalize_time(timeutils.parse_isotime(value))
    except Exception:
        return None


class Waits(object):
    """The servers on a host that is down that a repair waits for, and what
    for. Each is logged at first, for another reason, every LOG_AGAIN
    seconds while it lasts, and at its end.

    Alerts read these lines: their format and the codes are an interface.
    The name, which a user gives, comes after what they read, escaped.
    """

    LINE = ('Not evacuated: code=%(code)s host=%(host)s server=%(server)s '
            'cluster=%(cluster)s : Instance %(name)r: %(reason)s.')

    def __init__(self):
        self._told = {}

    def __iter__(self):
        return iter(list(self._told))

    def told(self, instance, cluster_id, code, host, reason, key=None):
        """The server is waited for. Returns whether that is to be notified
        too: once for each reason (``key``, where the reason has a part
        that changes).
        """
        key = (code, key or reason)
        now = time.monotonic()
        entry = self._told.get(instance.id)
        new = entry is None or entry['key'] != key
        if not new and now - entry['at'] < LOG_AGAIN:
            return False
        line = {'server': instance.id, 'cluster': cluster_id or '-',
                'name': instance.name, 'host': host}
        self._told[instance.id] = {'key': key, 'at': now, 'line': line}
        # On one line, whatever Nova said.
        LOG.warning(self.LINE, dict(line, code=code,
                                    reason=' '.join(reason.split())))
        return new

    def ended(self, instance_id):
        entry = self._told.pop(instance_id, None)
        if entry is not None:
            LOG.info(self.LINE, dict(entry['line'], code=NO_LONGER_WAITING,
                                     reason='it is not waited for any more'))


class Host(object):
    """A compute host as Nova knows it."""

    def __init__(self, name, up, forced_down=False, seen=None,
                 disabled_for=None):
        self.name = name
        self.up = up
        self.forced_down = forced_down
        # When its compute service last reported (or its record was last
        # changed, by the fencing for one): None when Nova does not tell.
        self.seen = seen
        # The reasons of its compute services that are disabled.
        self.disabled_for = disabled_for or []

    def silent_for(self, now):
        if self.seen is None:
            return None
        return (now - self.seen).total_seconds()

    def disabled_otherwise(self):
        """The reason a compute service is disabled for that is not the
        outage; None when there is none ('' is one that was not given).
        """
        outage = CONF.repair_evacuate_disabled_reasons
        if outage:
            for reason in self.disabled_for:
                if not any(re.search(o, reason) for o in outage):
                    return reason
        return None

    def off(self, now):
        """Whether the host is known to be off."""
        if self.disabled_otherwise() is not None:
            return False
        silent = self.silent_for(now)
        return (not self.up and self.forced_down and silent is not None and
                silent >= CONF.repair_evacuate_silence)


def look_up(nova, name, hosts):
    """The host, kept in ``hosts`` for the rest of a look; None when Nova
    does not tell.
    """
    if not name:
        return None
    if name not in hosts:
        try:
            services = nova.services.list(host=name, binary='nova-compute')
        except Exception as err:
            LOG.warning("The compute service of host %s could not be "
                        "looked up: %s", name, err)
            services = []
        if not services:
            hosts[name] = None
        elif any(getattr(s, 'state', None) == 'up' for s in services):
            hosts[name] = Host(name, True)
        else:
            # A host has one nova-compute; of more, each must be off.
            seen = [when(getattr(s, 'updated_at', None)) for s in services]
            hosts[name] = Host(
                name, False,
                all(getattr(s, 'forced_down', None) is True
                    for s in services),
                None if None in seen else max(seen),
                [getattr(s, 'disabled_reason', None) or '' for s in services
                 if getattr(s, 'status', None) == 'disabled'])
    return hosts[name]


class Decision(object):
    """What to do about a server on a host that is down."""

    def __init__(self, host, code, reason, evacuate=False, given_up=False,
                 under_way=False, again_in=LOOK_EVERY):
        self.host = host
        # Why it is not evacuated, if it is not and that is to be told.
        self.code = code
        self.reason = reason
        self.evacuate = evacuate
        # Evacuated as often as it is tried, and still there.
        self.given_up = given_up
        # Nothing to tell: Nova is at it, or it was asked a moment ago.
        self.under_way = under_way
        self.again_in = again_in


def decide(nova, server, hosts, now, allowed):
    """What to do about the server of an instance that is quiet, if its
    host is down: None when it is not (or Nova does not tell), and the
    server's status is to be believed. ``allowed``: whether the operator
    and the cluster let it be evacuated.
    """
    host = look_up(nova, getattr(server, 'OS-EXT-SRV-ATTR:host', None),
                   hosts)
    if host is None or host.up:
        return None
    if server.status == 'REBUILD':
        return Decision(host.name, None,
                        'it is being evacuated from host %s' % host.name,
                        under_way=True)
    if not host.forced_down:
        return Decision(host.name, HOST_NOT_PROVEN_OFF,
                        'the compute service of its host %s is down, but '
                        'nothing says that the host is off (it is not '
                        'forced down in Nova): its server may still run' %
                        host.name)
    other = host.disabled_otherwise()
    if other is not None:
        return Decision(host.name, DISABLED_OTHERWISE,
                        'its host %s is forced down in Nova, but disabled for '
                        'another reason than the outage (%s): it may be back '
                        'and run the server' %
                        (host.name, other or 'none given'))
    if not host.off(now):
        silent = host.silent_for(now)
        if silent is None:
            return Decision(host.name, LAST_REPORT_UNKNOWN,
                            'its host %s is forced down in Nova, which does '
                            'not tell when it last reported' % host.name)
        return Decision(host.name, REPORTED_RECENTLY,
                        'its host %s is forced down in Nova, but reported '
                        'less than %d s ago' %
                        (host.name, CONF.repair_evacuate_silence),
                        again_in=min(LOOK_EVERY, max(
                            1, int(CONF.repair_evacuate_silence - silent) +
                            1)))
    if server.status not in RUNNING + ('SHUTOFF',):
        return Decision(host.name, SERVER_NOT_EVACUABLE,
                        'its host %s is off and its server is %s, which '
                        'Nova does not evacuate' % (host.name, server.status))
    if not allowed:
        return Decision(host.name, NOT_ALLOWED,
                        'its host %s is off, and the repair is not to '
                        'evacuate it' % host.name)
    actions = nova.instance_action.list(server.id)
    if server.status == 'SHUTOFF' and not _shut_off_by_nova(actions):
        return Decision(host.name, STOPPED_BEFORE,
                        'its host %s is off, and its server was stopped '
                        'before that' % host.name)
    tries = [a for a in (when(getattr(a, 'start_time', None))
                         for a in actions if a.action == 'evacuate')
             if a is not None and a >= host.seen]
    if tries:
        waited = (now - max(tries)).total_seconds()
        left = CONF.repair_evacuate_interval - waited
        if left > 0:
            return Decision(host.name, None,
                            'it was evacuated from host %s %d s ago' %
                            (host.name, waited), under_way=True,
                            again_in=min(LOOK_EVERY, int(left) + 1))
        if len(tries) >= CONF.repair_evacuate_attempts:
            return Decision(host.name, GIVEN_UP,
                            'its host %s is off; given up after %d '
                            'evacuations' % (host.name, len(tries)),
                            given_up=True)
    # The host was read once for all its servers: it may be back since.
    hosts.pop(host.name)
    host_now = look_up(nova, host.name, hosts)
    if host_now is None or not host_now.off(now):
        return Decision(host.name, HOST_NOT_OFF_ANY_MORE,
                        'its host %s is not off any more' % host.name)
    return Decision(host.name, None, 'its host %s is off%s' % (
        host.name, ', evacuation %d' % (len(tries) + 1) if tries else ''),
        evacuate=True)


def is_up(server, hosts):
    """Whether Nova told, in this look, that the server's host is up (not
    only that nothing is known of it).
    """
    host = hosts.get(getattr(server, 'OS-EXT-SRV-ATTR:host', None))
    return host is not None and host.up


def _shut_off_by_nova(actions):
    """Whether the server's latest stop is Nova's own (it has no user)."""
    stops = [a for a in actions if a.action == 'stop']
    if not stops:
        return False
    latest = max(stops, key=lambda a: str(getattr(a, 'start_time', '')))
    return not getattr(latest, 'user_id', None)


def evacuate(nova, server_id):
    """Evacuate a server to a host Nova picks. False when it is being
    evacuated already (another task manager asked a moment before: Nova
    answers 409).
    """
    try:
        nova.servers.evacuate(server_id)
    except nova_exceptions.Conflict:
        return False
    return True
