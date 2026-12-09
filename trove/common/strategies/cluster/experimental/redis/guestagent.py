# Copyright [2015] Hewlett-Packard Development Company, L.P.
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from oslo_log import log as logging

from trove.common import cfg
from trove.common.strategies.cluster import base
from trove.guestagent import api as guest_api


CONF = cfg.CONF
LOG = logging.getLogger(__name__)

# How long the task manager waits for a primary of a sentinel cluster to
# hand over (redis_common.sentinel.SentinelAppMixin.sentinel_failover).
HAND_OVER_TIMEOUT = 720


class RedisGuestAgentStrategy(base.BaseGuestAgentStrategy):

    @property
    def guest_client_class(self):
        return RedisGuestAgentAPI


class RedisGuestAgentAPI(guest_api.API):
    """Cluster Specific Datastore Guest API

    **** VERSION CONTROLLED API ****

    The methods in this class are subject to version control as
    coordinated by guestagent/api.py.  Whenever a change is made to
    any API method in this class, add a version number and comment
    to the top of guestagent/api.py and use the version number as
    appropriate in this file
    """

    def cluster_init(self, password):
        LOG.debug("Adding the cluster admin account.")
        return self._call("cluster_init", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION,
                          password=password)

    def get_cluster_password(self):
        LOG.debug("Retrieve the cluster admin password.")
        return self._call("get_cluster_password", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION)

    def get_node_ip(self):
        LOG.debug("Retrieve ip info from node.")
        return self._call("get_node_ip", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION)

    def get_node_id(self):
        LOG.debug("Retrieve the cluster node id.")
        return self._call("get_node_id", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION)

    def cluster_meet(self, ip, port):
        LOG.debug("Joining node to cluster.")
        return self._call("cluster_meet", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION,
                          ip=ip, port=port)

    def cluster_addslots(self, first_slot, last_slot):
        LOG.debug("Adding slots %s-%s to cluster.", first_slot, last_slot)
        return self._call("cluster_addslots", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION,
                          first_slot=first_slot, last_slot=last_slot)

    def cluster_replicate(self, master_id):
        LOG.debug("Replicating master %s.", master_id)
        return self._call("cluster_replicate", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION,
                          master_id=master_id)

    def cluster_failover(self):
        LOG.debug("Replica taking its master's place.")
        return self._call("cluster_failover", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION)

    def get_cluster_nodes(self):
        LOG.debug("Retrieve the nodes of the cluster.")
        return self._call("get_cluster_nodes", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION)

    # The next three can take long: waiting for the cluster to agree, and
    # moving slots with their keys. The cluster task's own timeout bounds
    # them.
    def cluster_wait(self, expected_nodes):
        LOG.debug("Waiting for the cluster to see %s nodes.", expected_nodes)
        return self._call("cluster_wait", CONF.cluster_usage_timeout,
                          version=guest_api.API.API_BASE_VERSION,
                          expected_nodes=expected_nodes)

    def cluster_rebalance(self, weights=None, use_empty_masters=False):
        LOG.debug("Rebalancing the cluster.")
        return self._call("cluster_rebalance", CONF.cluster_usage_timeout,
                          version=guest_api.API.API_BASE_VERSION,
                          weights=weights,
                          use_empty_masters=use_empty_masters)

    def cluster_del_node(self, node_id):
        LOG.debug("Removing node %s from the cluster.", node_id)
        return self._call("cluster_del_node", CONF.cluster_usage_timeout,
                          version=guest_api.API.API_BASE_VERSION,
                          node_id=node_id)

    def cluster_forget(self, node_id):
        LOG.debug("Forgetting node %s.", node_id)
        return self._call("cluster_forget", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION,
                          node_id=node_id)

    def cluster_complete(self):
        LOG.debug("Notifying cluster install completion.")
        return self._call("cluster_complete", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION)

    # The sentinel topology

    def sentinel_install(self, config):
        """Join a cluster of the sentinel topology: the member is started
        again with its sentinel and, a replica, syncs with its primary.
        """
        LOG.debug("Joining the sentinel cluster.")
        return self._call("sentinel_install", CONF.cluster_usage_timeout,
                          version=guest_api.API.API_BASE_VERSION,
                          config=config)

    def sentinel_reset(self, members):
        LOG.debug("Resetting the member's sentinel.")
        return self._call("sentinel_reset", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION,
                          members=members)

    def get_sentinel_config(self):
        """The cluster's passwords and mode, as a member keeps them."""
        return self._call("get_sentinel_config", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION)

    def sentinel_failover(self):
        """The primary hands over to a replica the sentinels promote; the
        new primary's address. Longer than the guest waits at most (600
        seconds for the replicas to be in sync, 15 to catch up, 30 for the
        promotion, 30 for the sentinels to tell it): a call given up while
        the guest still waits would hand over after the task manager has
        failed the action.
        """
        return self._call("sentinel_failover",
                          max(self.agent_high_timeout, HAND_OVER_TIMEOUT),
                          version=guest_api.API.API_BASE_VERSION)

    def sentinel_leave(self):
        return self._call("sentinel_leave", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION)

    def sentinel_uninstall(self):
        """The member is an instance again, without a sentinel: its
        server is started again alone. An agent older than the call
        answers with a GuestError.
        """
        return self._call("sentinel_uninstall", CONF.cluster_usage_timeout,
                          version=guest_api.API.API_BASE_VERSION)

    def sentinel_set_quorum(self, quorum):
        return self._call("sentinel_set_quorum", self.agent_high_timeout,
                          version=guest_api.API.API_BASE_VERSION,
                          quorum=quorum)
