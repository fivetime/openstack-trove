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

"""The API side of a homogeneous cluster: creation, grow and shrink of
members that are all alike, a mode the tenant chooses with an extended
property, and the view with every member's role and the cluster's
endpoint.
"""

from concurrent import futures
import json
import time

from oslo_log import log as logging
from oslo_utils import excutils

from trove.cluster import models as cluster_models
from trove.cluster.tasks import ClusterTasks
from trove.common import cfg
from trove.common import clients
from trove.common import cluster_health
from trove.common import exception
from trove.common.i18n import _
from trove.common import loadbalancer
from trove.common import server_group as srv_grp
from trove.common.strategies.cluster.experimental.common import repair
from trove.common.strategies.cluster.experimental.common import topology
from trove.instance.models import DBInstance
from trove.instance.models import Instance
from trove.instance.tasks import InstanceTasks
from trove.quota.quota import check_quotas
from trove.taskmanager import api as task_api


LOG = logging.getLogger(__name__)
CONF = cfg.CONF

# Members in these are asked for their role; the others cannot answer:
# up, with or without a configuration that waits for a restart.
ANSWERING_STATUSES = ('ACTIVE', 'HEALTHY', 'RESTART_REQUIRED')
# How many members are asked their role at the same time.
ROLE_CALLS = 16


def validate_cluster_instances(context, instances, datastore,
                               datastore_version):
    """Validate the flavor and volume of the members, that they are alike,
    their quota and their networks.
    """
    ds_conf = CONF.get(datastore_version.manager)
    num_instances = len(instances)

    # Checking volumes and get delta for quota check
    cluster_models.validate_instance_flavors(
        context, instances, ds_conf.volume_support, ds_conf.device_path)

    req_volume_size = cluster_models.get_required_volume_size(
        instances, ds_conf.volume_support)

    cluster_models.assert_homogeneous_cluster(instances)

    deltas = {'instances': num_instances, 'volumes': req_volume_size}

    # quota check
    check_quotas(context.project_id, deltas)

    # Checking networks are same for the cluster
    cluster_models.validate_instance_nics(context, instances)


#: The cluster property that names the instance a cluster is being made
#: of, until its members have joined it.
CONVERTING = 'converting_instance'
#: The statuses of an instance a cluster can be made of.
ADOPTED_STATUSES = ('ACTIVE', 'HEALTHY')


class ClusterModeMixin(object):
    """A cluster whose tenant chooses a mode with an extended property:
    the property's key, the modes it takes and the one it gets when the
    request names none. A ``MODE_KEY`` of None: no mode.
    """

    MODE_KEY = None
    MODES = ()
    DEFAULT_MODE = None

    @classmethod
    def _member_config(cls, db_info, extended_properties):
        """What a member is given with its creation: the members of a
        grown cluster get the cluster's mode from the task manager instead.
        """
        config = {"id": db_info.id,
                  "instance_type": "member"}
        mode = (extended_properties or {}).get(cls.MODE_KEY)
        if cls.MODE_KEY and mode:
            config[cls.MODE_KEY] = mode
        # The member prepares itself for the topology of its cluster, when
        # its datastore has more than one (common.topology).
        shape = (extended_properties or {}).get(topology.TOPOLOGY)
        if shape:
            config[topology.TOPOLOGY] = shape
        return config

    @classmethod
    def _validate_mode(cls, extended_properties):
        """The extended properties with the mode, or none for a cluster
        without one.
        """
        if not cls.MODE_KEY:
            return extended_properties
        properties = dict(extended_properties or {})
        mode = properties.setdefault(cls.MODE_KEY, cls.DEFAULT_MODE)
        if mode not in cls.MODES:
            raise exception.BadRequest(
                _("The extended property %(key)s must be one of "
                  "%(modes)s.") % {'key': cls.MODE_KEY,
                                   'modes': ', '.join(cls.MODES)})
        return properties


class HomogeneousCluster(ClusterModeMixin, cluster_models.Cluster):
    """A cluster of members that are all alike, created with at least
    ``min_cluster_member_count`` of them, grown and shrunk by members, and
    restarted, upgraded and reconfigured one member after another.

    ``KEPT_PROPERTIES``: the extended properties the cluster keeps in its
    properties, for its task manager and its later actions; its topology
    (``common.topology``) and what the repair may do (``common.repair``)
    are kept too.
    """

    KEPT_PROPERTIES = ()

    #: The member a backup of the cluster is taken on: 'writer', the
    #: member that takes the writes (the one whose WAL a PostgreSQL
    #: backup needs), or 'reader', a member that does not, to spare the
    #: writer, the writer when no other member is in.
    BACKUP_FROM = 'reader'

    @classmethod
    def _kept_properties(cls, extended_properties):
        props = extended_properties
        if not isinstance(props, dict):
            return {}
        keys = ((topology.TOPOLOGY, repair.AUTO_REPAIR) +
                tuple(cls.KEPT_PROPERTIES))
        return {key: props[key] for key in keys if key in props}

    @staticmethod
    def _validate_repair(extended_properties):
        """What the repair may do to the cluster, as the tenant asks."""
        if not isinstance(extended_properties, dict):
            return
        wanted = extended_properties.get(repair.AUTO_REPAIR)
        if wanted is not None and wanted not in repair.LEVELS:
            raise exception.BadRequest(_(
                "The extended property %(key)s is one of %(levels)s, not "
                "%(wanted)s.") % {'key': repair.AUTO_REPAIR,
                                  'levels': ', '.join(repair.LEVELS),
                                  'wanted': wanted})

    @staticmethod
    def _validate_cluster_instances(context, instances, datastore,
                                    datastore_version):
        validate_cluster_instances(context, instances, datastore,
                                   datastore_version)

    @classmethod
    def _create_instances(cls, context, db_info, datastore, datastore_version,
                          instances, extended_properties, locality,
                          configuration_id, image_id):
        member_config = cls._member_config(db_info, extended_properties)
        name_index = int(time.time())
        for instance in instances:
            if not instance.get("name"):
                instance['name'] = "%s-member-%s" % (db_info.name,
                                                     str(name_index))
                name_index += 1

        return [Instance.create(context,
                                instance['name'],
                                instance['flavor_id'],
                                datastore_version.image_id
                                if datastore_version.image_id else image_id,
                                [], [],
                                datastore, datastore_version,
                                instance.get('volume_size', None),
                                None,
                                availability_zone=instance.get(
                                    'availability_zone', None),
                                nics=instance.get('nics', None),
                                configuration_id=configuration_id,
                                cluster_config=member_config,
                                volume_type=instance.get(
                                    'volume_type', None),
                                modules=instance.get('modules'),
                                locality=locality,
                                region_name=instance.get('region_name')
                                )
                for instance in instances]

    @classmethod
    def create(cls, context, name, datastore, datastore_version,
               instances, extended_properties, locality, configuration,
               image_id=None):
        LOG.debug("Initiating %s cluster creation.",
                  datastore_version.manager)
        ds_conf = CONF.get(datastore_version.manager)
        # Check number of instances is at least min_cluster_member_count
        if len(instances) < ds_conf.min_cluster_member_count:
            raise exception.ClusterNumInstancesNotLargeEnough(
                num_instances=ds_conf.min_cluster_member_count)
        extended_properties = cls._validate_mode(extended_properties)
        cls._validate_repair(extended_properties)
        cls._validate_cluster_instances(context, instances, datastore,
                                        datastore_version)
        # Updating Cluster Task
        db_info = cluster_models.DBCluster.create(
            name=name, tenant_id=context.project_id,
            datastore_version_id=datastore_version.id,
            task_status=ClusterTasks.BUILDING_INITIAL,
            configuration_id=configuration)
        kept = cls._kept_properties(extended_properties)
        if kept:
            db_info.save_properties(kept)

        cls._create_instances(context, db_info, datastore, datastore_version,
                              instances, extended_properties, locality,
                              configuration, image_id)

        # Calling taskmanager to further proceed for cluster-configuration
        task_api.load(context, datastore_version.manager).create_cluster(
            db_info.id)

        return cls(context, db_info, datastore, datastore_version)

    #: Whether a cluster of this class can be made of an instance: the
    #: instance is its first member, the one with the data, and its task
    #: manager's grow installs it as such before the others join it.
    ADOPTS = False

    @staticmethod
    def _user_network_of(context, source):
        """The network the instance's users reach it on."""
        ports = clients.create_neutron_client(context).list_ports(
            name='trove-%s' % source.id).get('ports', [])
        for port in ports:
            if port['network_id'] not in CONF.management_networks:
                return port['network_id']
        raise exception.BadRequest(_(
            "Instance %s has no port on a network of its users.") %
            source.id)

    @classmethod
    def _validate_source(cls, context, source):
        """An instance a cluster can be made of: on its own, at rest and
        reached only from its network.
        """
        def refuse(why):
            raise exception.BadRequest(_(
                "A cluster cannot be made of instance %(id)s: %(why)s.") %
                {'id': source.id, 'why': why})

        db_info = source.db_info
        if db_info.cluster_id:
            refuse(_("it is a member of a cluster"))
        if db_info.slave_of_id:
            refuse(_("it is a replica; detach it first"))
        if DBInstance.find_all(slave_of_id=source.id, deleted=False).count():
            refuse(_("it has replicas; detach or delete them first"))
        if db_info.task_status != InstanceTasks.NONE:
            refuse(_("it has a task (%s)") % db_info.task_status.action)
        if source.status not in ADOPTED_STATUSES:
            refuse(_("its status is %s") % source.status)
        access = source.access or {}
        if access.get('is_public'):
            refuse(_("it is public, and a cluster's members are not"))
        if access.get('allowed_cidrs'):
            refuse(_("it has allowed_cidrs of its own, and a cluster's "
                     "members do not"))

    @classmethod
    def _like_the_source(cls, context, source, instances):
        """The members that join, with the instance's flavor, volume and
        network where they name none; they are to be like it.
        """
        network_id = None
        volume_type = None
        for instance in instances:
            if not instance.get('flavor_id'):
                instance['flavor_id'] = source.flavor_id
            if not instance.get('volume_size') and source.volume_size:
                instance['volume_size'] = int(source.volume_size)
                if not instance.get('volume_type') and source.volume_id:
                    if volume_type is None:
                        volume_type = clients.create_cinder_client(
                            context).volumes.get(
                                source.volume_id).volume_type
                    instance['volume_type'] = volume_type
            if not instance.get('nics'):
                network_id = network_id or cls._user_network_of(
                    context, source)
                instance['nics'] = [{'network_id': network_id}]
        cluster_models.assert_homogeneous_cluster(
            instances, required_flavor=source.flavor_id,
            required_volume_size=(int(source.volume_size)
                                  if source.volume_size else None))

    @classmethod
    def create_from_instance(cls, context, name, source, datastore,
                             datastore_version, instances,
                             extended_properties, locality, image_id=None):
        """A cluster made of ``source``: the instance is its first member
        and the cluster grows by ``instances``. The task manager installs
        the instance as the member that has the data before the others
        join it; should that fail, the instance is an instance again and
        the cluster is gone (CONVERTING tells it so).
        """
        ds_conf = CONF.get(datastore_version.manager)
        if len(instances) + 1 < ds_conf.min_cluster_member_count:
            raise exception.ClusterNumInstancesNotLargeEnough(
                num_instances=ds_conf.min_cluster_member_count)
        cls._validate_source(context, source)
        extended_properties = cls._validate_mode(extended_properties)
        cls._validate_repair(extended_properties)
        cls._like_the_source(context, source, instances)
        cls._validate_cluster_instances(context, instances, datastore,
                                        datastore_version)

        configuration_id = source.db_info.configuration_id
        db_info = cluster_models.DBCluster.create(
            name=name, tenant_id=context.project_id,
            datastore_version_id=datastore_version.id,
            task_status=ClusterTasks.GROWING_CLUSTER,
            configuration_id=configuration_id)
        kept = cls._kept_properties(extended_properties)
        # The mode too: the task manager installs the instance with it.
        if cls.MODE_KEY and extended_properties.get(cls.MODE_KEY):
            kept[cls.MODE_KEY] = extended_properties[cls.MODE_KEY]
        db_info.save_properties(dict(kept, **{CONVERTING: source.id}))
        source.db_info.update(cluster_id=db_info.id, type='member')
        try:
            new_instances = cls._create_instances(
                context, db_info, datastore, datastore_version, instances,
                extended_properties, locality, configuration_id, image_id)
            task_api.load(context, datastore_version.manager).grow_cluster(
                db_info.id, [instance.id for instance in new_instances])
        except Exception:
            with excutils.save_and_reraise_exception():
                # The instance is an instance again. Members created
                # before the failure are the cluster's still: it is
                # deleted with them.
                source.db_info.update(cluster_id=None, type=None)
                left = DBInstance.find_all(cluster_id=db_info.id,
                                           deleted=False).count()
                if left:
                    db_info.update(task_status=ClusterTasks.NONE)
                    db_info.save_properties(kept)
                else:
                    db_info.delete()
        return cls(context, db_info, datastore, datastore_version)

    def grow(self, instances, image_id=None, held=False):
        """Adds members. ``held``: the caller holds the cluster's grow task
        already (the repair, which takes it to be the one that adds).
        """
        LOG.debug("Growing cluster %s.", self.id)

        self.validate_cluster_available(
            [ClusterTasks.GROWING_CLUSTER] if held else [ClusterTasks.NONE])

        context = self.context
        db_info = self.db_info
        datastore = self.ds
        datastore_version = self.ds_version

        self._validate_cluster_instances(context, instances, datastore,
                                         datastore_version)

        db_info.update(task_status=ClusterTasks.GROWING_CLUSTER)
        try:
            locality = srv_grp.ServerGroup.convert_to_hint(self.server_group)
            configuration_id = self.db_info.configuration_id
            # A new member is of the cluster's topology and mode, as kept.
            new_instances = self._create_instances(
                context, db_info, datastore, datastore_version, instances,
                self._kept_properties(db_info.get_properties()) or None,
                locality, configuration_id, image_id)

            task_api.load(context, datastore_version.manager).grow_cluster(
                db_info.id, [instance.id for instance in new_instances])
        except Exception:
            db_info.update(task_status=ClusterTasks.NONE)
            raise

        return self.__class__(context, db_info,
                              datastore, datastore_version)

    def shrink(self, instances):
        """Removes instances from a cluster."""
        LOG.debug("Shrinking cluster %s.", self.id)

        self.validate_cluster_available()
        removal_instances = [Instance.load(self.context, inst_id)
                             for inst_id in instances]
        db_instances = DBInstance.find_all(
            cluster_id=self.db_info.id, deleted=False).all()
        if len(db_instances) - len(removal_instances) < 1:
            raise exception.ClusterShrinkMustNotLeaveClusterEmpty()

        self.db_info.update(task_status=ClusterTasks.SHRINKING_CLUSTER)
        try:
            task_api.load(self.context, self.ds_version.manager
                          ).shrink_cluster(self.db_info.id,
                                           [instance.id
                                            for instance in removal_instances])
        except Exception:
            self.db_info.update(task_status=ClusterTasks.NONE)
            raise

        return self.__class__(self.context, self.db_info,
                              self.ds, self.ds_version)

    def backup_member(self, parent=None):
        """The member to take a backup of the cluster on, from the health
        the task manager last recorded: a member it does not see out,
        with no task of its own. An incremental backup continues on the
        member its parent was taken on (its log positions are that
        member's), and is refused when that member cannot take it.
        """
        self.validate_cluster_available()
        row = self.health
        status = row.status if row is not None else cluster_health.UNKNOWN
        if status not in (cluster_health.HEALTHY, cluster_health.DEGRADED):
            raise exception.BadRequest(
                _("The cluster is %s: a backup waits until its members "
                  "are known to be in.") % status)
        try:
            detail = json.loads(row.detail or '{}')
        except ValueError:
            detail = {}
        out = set(detail.get('out') or [])
        writers = set(detail.get('writers') or [])
        members = sorted(self.db_instances, key=lambda m: m.name)
        ready = [m for m in members if m.name not in out and
                 m.task_status == InstanceTasks.NONE]

        def can_take(member):
            return (member in ready and
                    (self.BACKUP_FROM != 'writer' or member.name in writers))

        if parent is not None:
            member = next((m for m in members
                           if m.id == parent.instance_id), None)
            if member is None or not can_take(member):
                raise exception.BadRequest(
                    _("The last backup of the cluster was taken on a member "
                      "that cannot take the next one (gone, out, busy or no "
                      "longer the writer): take a full backup instead."))
            return member

        in_writers = [m for m in ready if m.name in writers]
        others = [m for m in ready if m.name not in writers]
        if self.BACKUP_FROM == 'writer':
            candidates = in_writers
        else:
            candidates = others + in_writers
        if not candidates:
            raise exception.BadRequest(
                _("No member of the cluster can take a backup now."))
        return candidates[0]

    def restart(self):
        self.rolling_restart()

    def upgrade(self, datastore_version):
        self.rolling_upgrade(datastore_version)

    def configuration_attach(self, configuration_id):
        self.rolling_configuration_update(configuration_id)

    def configuration_detach(self):
        self.rolling_configuration_remove()


class MemberRolesMixin(object):
    """Each member's role in the cluster, asked of the member when the view
    shows the members in full, and the cluster's endpoint; a list shows
    neither. List it before the view class it extends.

    ``ROLES`` maps the (state, role) a member answers with to the role the
    view shows; a state not in it shows as itself, in lower case.
    ``_member_roles`` gives every member's role at once; by default each
    member is asked for its own.
    """

    ROLES = {}

    def _endpoints(self):
        """The cluster's endpoint and, for a datastore whose standbys
        serve reads, its read endpoint: {'endpoint', 'read_endpoint'},
        and its further endpoints by their names, only those there are.
        """
        conf = CONF.get(self.cluster.datastore_version.manager)
        if not getattr(conf, 'cluster_load_balancer', False):
            return {}
        ports = [('endpoint', conf.cluster_load_balancer_port)]
        read_port = getattr(conf, 'cluster_read_load_balancer_port', 0)
        if read_port:
            ports.append(('read_endpoint', read_port))
        ports.extend(sorted(
            loadbalancer.extra_ports(conf).items()))
        endpoints = {}
        try:
            client = loadbalancer.OctaviaClient()
            name = loadbalancer.cluster_load_balancer_name(self.cluster.id)
            # One load balancer, a listener per endpoint.
            found = loadbalancer.find_endpoint(client, name,
                                               conf.cluster_load_balancer_port)
            for key, port in ports if found else []:
                endpoints[key] = dict(found, port=port)
        except Exception as err:
            LOG.info("No endpoint for cluster %s: %s", self.cluster.id, err)
        return endpoints

    def _endpoint(self):
        return self._endpoints().get('endpoint')

    def data(self):
        result = super(MemberRolesMixin, self).data()
        if self.load_servers:
            result['cluster'].update(self._endpoints())
        return result

    def _role_name(self, answer):
        state, role = answer.get('state'), answer.get('role')
        if (state, role) in self.ROLES:
            return self.ROLES[(state, role)]
        return state.lower() if state else 'unknown'

    def _member_role(self, instance):
        if instance.status not in ANSWERING_STATUSES:
            return 'unknown'
        try:
            answer = self.cluster.get_guest(instance).get_member_role()
        except Exception as err:
            LOG.info("Member %s did not tell its role: %s", instance.id, err)
            return 'unknown'
        if answer is None:
            # A member that has no role (a MongoDB query router).
            return None
        return self._role_name(answer)

    def _member_roles(self, instances):
        """The role of every member, by id. The members are asked at the
        same time: each call takes as long as its guest to answer, and
        one that does not answer keeps its caller for the call's timeout.
        """
        instances = list(instances)
        roles = self._of_every_member(self._member_role, instances)
        return {instance.id: role
                for instance, role in zip(instances, roles)}

    @staticmethod
    def _of_every_member(ask, instances):
        """What ``ask`` gives of each of the members, in their order,
        all asked at the same time.
        """
        instances = list(instances)
        if len(instances) < 2:
            return [ask(instance) for instance in instances]
        with futures.ThreadPoolExecutor(
                max_workers=min(len(instances), ROLE_CALLS)) as pool:
            return list(pool.map(ask, instances))

    def _build_instances(self, ip_to_be_published_for=[],
                         instance_dict_to_be_published_for=[]):
        instances, ip_list = super(MemberRolesMixin, self)._build_instances(
            ip_to_be_published_for, instance_dict_to_be_published_for)
        if self.load_servers:
            # The members the view has loaded already, not once more:
            # loading them asks Nova of every one (a second or so each,
            # half of what showing a cluster of three took).
            loaded = getattr(self, 'loaded_instances', None)
            roles = self._member_roles(
                self.cluster.instances if loaded is None else loaded)
            for instance_dict in instances:
                if roles.get(instance_dict['id']) is not None:
                    instance_dict['role'] = roles[instance_dict['id']]
        return instances, ip_list
