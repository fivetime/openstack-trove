# Copyright [2015] Hewlett-Packard Development Company, L.P.
# Copyright 2016 Tesora Inc.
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

"""The task manager side of what clusters share: the load balancer in
front of the members, the cluster's endpoint; deleting the cluster with
it; failing a grow without failing the cluster; and the strategy's
periodic recovery.
"""

from oslo_log import log as logging

from trove.cluster import tasks as cluster_tasks
from trove.common import cfg
from trove.common import clients
from trove.common.exception import TroveError
from trove.common.i18n import _
from trove.common import loadbalancer
from trove.common import neutron
from trove.common import server_group as srv_grp
from trove.common.strategies.cluster import base as cluster_base
from trove.extensions.common import models as ext_models
from trove.instance.models import DBInstance
from trove.instance.models import Instance
from trove.instance.models import load_any_instance
from trove.instance.models import save_instance_fault
from trove.instance import tasks as inst_tasks


LOG = logging.getLogger(__name__)
CONF = cfg.CONF


class RecoverableTaskManagerStrategy(cluster_base.BaseTaskManagerStrategy):
    """A task manager strategy whose clusters the task manager looks at
    periodically; by default it does not.
    """

    def cluster_recovery(self, manager):
        """What brings the clusters of a datastore manager back, run by
        the task manager periodically (a ``ClusterRecovery``); None for a
        datastore whose clusters need none.
        """
        return None


class ClusterEntryTasksMixin(object):
    """The load balancer of a cluster: its endpoint, in front of the
    members that take writes. A cluster whose datastore has no
    cluster_load_balancer option has none. List it before the cluster
    tasks class it extends.
    """

    def _load_balancer_enabled(self):
        conf = CONF.get(self.datastore_version.manager)
        return getattr(conf, 'cluster_load_balancer', False)

    def _member_subnet_id(self, context, instance, address):
        """The subnet of the member's port on the user's network, where the
        load balancer reaches it and lives.
        """
        ports = clients.create_neutron_client(context).list_ports(
            name='trove-%s' % instance.id).get('ports', [])
        for port in ports:
            for fixed_ip in port.get('fixed_ips', []):
                if fixed_ip.get('ip_address') == address:
                    return fixed_ip['subnet_id']
        if ports and ports[0].get('fixed_ips'):
            return ports[0]['fixed_ips'][0]['subnet_id']
        raise TroveError(_("Member %(id)s has no port on the user's "
                           "network.") % {'id': instance.id})

    def _load_balancer_members(self, context, instances, port=None):
        """The members, on their ready port by default."""
        conf = CONF.get(self.datastore_version.manager)
        members = []
        for instance in instances:
            address = self.get_ip(instance)
            members.append({
                'name': instance.id, 'address': address,
                'protocol_port': port or conf.cluster_ready_port,
                'subnet_id': self._member_subnet_id(context, instance,
                                                    address)})
        return members

    def _sync_load_balancer(self, context, cluster_id, instances):
        """The load balancer of the cluster, with these members: the
        endpoint in front of their ready port and, for a datastore whose
        conf has a read port, the read endpoint in front of it.
        """
        conf = CONF.get(self.datastore_version.manager)
        members = self._load_balancer_members(context, instances)
        listeners = []
        read_port = getattr(conf, 'cluster_read_port', 0)
        read_lb_port = getattr(conf, 'cluster_read_load_balancer_port', 0)
        if read_port and read_lb_port:
            listeners.append((read_lb_port, [
                dict(member, protocol_port=read_port) for member in members]))
        # Each further endpoint, to every member on the same port.
        for _name, port in sorted(loadbalancer.extra_ports(conf).items()):
            listeners.append((port, [
                dict(member, protocol_port=port) for member in members]))
        loadbalancer.ensure_load_balancer(
            loadbalancer.OctaviaClient(),
            loadbalancer.cluster_load_balancer_name(cluster_id),
            members[0]['subnet_id'], members, conf.cluster_load_balancer_port,
            description='Endpoint of Trove cluster %s' % cluster_id,
            listeners=listeners)

    def _delete_load_balancer(self, cluster_id):
        loadbalancer.delete_load_balancer(
            loadbalancer.OctaviaClient(),
            loadbalancer.cluster_load_balancer_name(cluster_id))

    def _sync_load_balancer_or_log(self, context, cluster_id, instances):
        """For a grow or a shrink: the cluster works without, and the next
        change tries again.
        """
        if not self._load_balancer_enabled():
            return
        try:
            self._sync_load_balancer(context, cluster_id, instances)
        except Exception:
            LOG.exception("The load balancer of cluster %s could not be "
                          "brought up to date.", cluster_id)

    def delete_cluster(self, context, cluster_id):
        if self._load_balancer_enabled():
            try:
                self._delete_load_balancer(cluster_id)
            except Exception:
                LOG.exception("The load balancer of cluster %s could not "
                              "be deleted.", cluster_id)
        super(ClusterEntryTasksMixin, self).delete_cluster(
            context, cluster_id)

    def _check_cluster_for_root(self, context, existing_instances,
                                new_instances):
        """Root enabled on the cluster: the members that join have it
        too, as the data comes with root, and are recorded as such.
        """
        for instance in existing_instances:
            if ext_models.Root.load(context, instance.id):
                for new_instance in new_instances:
                    ext_models.RootHistory.create(context, new_instance.id)
                return

    def _fail_new_members(self, new_instance_ids):
        """A grow that failed: the members that were to join are failed,
        the cluster is left as it was. A member that found no host (strict
        anti-affinity) is the usual cause, and the cluster is whole
        without it.
        """
        for instance_id in new_instance_ids:
            try:
                db_instance = DBInstance.find_by(id=instance_id)
                db_instance.set_task_status(
                    inst_tasks.InstanceTasks.GROWING_ERROR)
                db_instance.save()
            except Exception:
                LOG.exception("Could not mark member %s as failed.",
                              instance_id)


#: The cluster property that names the instance a cluster is being made
#: of (common.api.CONVERTING; not imported: the API's module is not the
#: task manager's to load).
CONVERTING = 'converting_instance'


class ClusterAdoptionMixin(object):
    """A cluster made of an instance (the API's ``create_from_instance``):
    the grow that follows installs the instance as the member that has
    the data, and undoes it all when the others cannot join. List it
    before the cluster tasks class it extends; the datastore's tasks give
    ``_release_source``.
    """

    def _converting(self):
        """The id of the instance this cluster is being made of, None for
        a cluster that is one already.
        """
        return self.db_info.get_properties().get(CONVERTING)

    def _conversion_done(self):
        properties = self.db_info.get_properties()
        if properties.pop(CONVERTING, None):
            self.db_info.save_properties(properties)

    def _open_cluster_ports(self, context, instance):
        """The ports the members of a cluster talk to each other on, in
        the security group of an instance that was created without them:
        for the addresses its datastore's ports are open to.
        """
        # Not at import: the task manager's models load the strategies.
        from trove.taskmanager import models as task_models
        manager = self.datastore_version.manager
        tcp_all, udp_all = task_models.secgroup_ports(manager, self.id)
        tcp_own, udp_own = task_models.secgroup_ports(manager)
        tcp = [port for port in tcp_all if port not in tcp_own]
        udp = [port for port in udp_all if port not in udp_own]
        if not tcp and not udp:
            return
        neutron_client = clients.create_neutron_client(context)
        name = "%s-%s" % (CONF.trove_security_group_name_prefix, instance.id)
        groups = neutron_client.list_security_groups(
            name=name)['security_groups']
        network_id = next(
            (port['network_id'] for port in neutron_client.list_ports(
                name='trove-%s' % instance.id).get('ports', [])
             if port['network_id'] not in CONF.management_networks), None)
        cidrs = ((instance.access or {}).get('allowed_cidrs') or
                 task_models.default_rule_cidrs(neutron_client, False,
                                                network_id))
        for group in groups:
            for protocol, ports in (('tcp', tcp), ('udp', udp)):
                if not ports:
                    continue
                try:
                    neutron.create_security_group_rule(
                        neutron_client, group['id'], protocol, ports, cidrs)
                except Exception as err:
                    # Open already, by a conversion tried before.
                    LOG.info("Ports %s/%s of the security group of "
                             "instance %s: %s", ports, protocol,
                             instance.id, err)

    def _release_source(self, context, source, new_instance_ids):
        """Have the instance go on by itself, whatever of the cluster it
        was given already.
        """

    def _undo_conversion(self, context, cluster_id, new_instance_ids, why):
        """The instance is an instance again; what else was made for the
        cluster goes: the members that were to join, the load balancer,
        the server group, and the cluster itself.
        """
        source_id = self._converting()
        LOG.warning("Cluster %s could not be made of instance %s (%s): "
                    "the instance stays as it was, the cluster goes.",
                    cluster_id, source_id, why)
        try:
            self._release_source(context, Instance.load(context, source_id),
                                 new_instance_ids)
        except Exception:
            LOG.exception("Instance %s could not be told that it is on its "
                          "own again.", source_id)
        DBInstance.find_by(id=source_id).update(cluster_id=None, type=None)
        save_instance_fault(
            source_id,
            "A cluster could not be made of the instance; it is as it was.",
            str(why))
        self._conversion_done()
        self.update_db(task_status=cluster_tasks.ClusterTasks.DELETING)
        try:
            srv_grp.ServerGroup.delete(context, self.server_group,
                                       force=True)
        except Exception:
            LOG.exception("The server group of cluster %s could not be "
                          "deleted.", cluster_id)
        for instance_id in new_instance_ids:
            try:
                Instance.delete(load_any_instance(context, instance_id))
            except Exception:
                LOG.exception("Member %s could not be deleted.", instance_id)
        self.delete_cluster(context, cluster_id)
