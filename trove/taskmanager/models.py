#    Copyright 2012 OpenStack Foundation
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

import copy
import semantic_version
import sys
import time
import traceback

from oslo_db import exception as db_exception
from oslo_log import log as logging
from oslo_utils import netutils
from oslo_utils import timeutils as otimeutils
from oslo_utils import units

from trove.backup.models import Backup
from trove.backup.models import DBBackup
from trove.backup.state import BackupState
from trove.cluster.models import Cluster
from trove.cluster.models import DBCluster
from trove.cluster import tasks
from trove.common import cfg
from trove.common import clients
from trove.common.clients import create_cinder_client
from trove.common.clients import create_dns_client
from trove.common.clients import create_glance_client
from trove.common.clients import create_guest_client
from trove.common import constants
from trove.common import exception
from trove.common.exception import BackupCreationError
from trove.common.exception import GuestError
from trove.common.exception import GuestTimeout
from trove.common.exception import InvalidModelError
from trove.common.exception import PollTimeOut
from trove.common.exception import TroveError
from trove.common.exception import VolumeCreationFailure
from trove.common import freeze
from trove.common import glance as common_glance
from trove.common.i18n import _
from trove.common import neutron
from trove.common.notification import DBaaSInstanceRestart
from trove.common.notification import DBaaSInstanceUpgrade
from trove.common.notification import EndNotification
from trove.common.notification import StartNotification
from trove.common.notification import TroveInstanceCreate
from trove.common.notification import TroveInstanceModifyFlavor
from trove.common.strategies.cluster import strategy
from trove.common import template
from trove.common import timeutils
from trove.common import utils
from trove.common.utils import try_recover
from trove.conductor import api as conductor_api
from trove.configuration import models as config_models
from trove.extensions.common import models as common_models
from trove.instance import models as inst_models
from trove.instance.models import DBInstance
from trove.instance.models import FreshInstance
from trove.instance.models import Instance
from trove.instance.models import InstanceServiceStatus
from trove.instance.models import InstanceStatus
from trove.instance.models import load_simple_instance_addresses
from trove.instance import properties as instance_properties
from trove.instance import service_status as srvstatus
from trove.instance.tasks import InstanceTasks
from trove.module import models as module_models
from trove.module import views as module_views
from trove.quota.quota import run_with_quotas
from trove import rpc

LOG = logging.getLogger(__name__)
CONF = cfg.CONF


def default_rule_cidrs(neutron_client, is_public, network_id):
    """The CIDRs an instance created without allowed CIDRs is let in from.

    trove_security_group_rule_cidr, and over IPv6
    trove_security_group_rule_cidr_v6; with
    trove_security_group_rule_cidr_v6_public_only, a private instance gets
    the IPv6 subnets of its user network in place of the latter.
    """
    cidrs = [CONF.trove_security_group_rule_cidr]
    cidr_v6 = CONF.trove_security_group_rule_cidr_v6
    if not cidr_v6:
        return cidrs
    if is_public or not CONF.trove_security_group_rule_cidr_v6_public_only:
        return cidrs + [cidr_v6]
    if not network_id:
        return cidrs
    for cidr in neutron.get_subnet_cidrs(neutron_client,
                                         network_id=network_id):
        if cidr and netutils.is_valid_ipv6_cidr(cidr) and \
                cidr not in cidrs:
            cidrs.append(cidr)
    return cidrs


def secgroup_ports(datastore_manager, cluster_id=None):
    """The ports an instance's security group opens: those of the
    datastore, and for a member of a cluster also the ones its nodes talk
    to each other on, which a single instance keeps closed.
    """
    conf = CONF.get(datastore_manager)
    tcp_ports = list(conf.tcp_ports)
    udp_ports = list(conf.udp_ports)
    if cluster_id:
        for ports, option in ((tcp_ports, 'cluster_tcp_ports'),
                              (udp_ports, 'cluster_udp_ports')):
            try:
                ports.extend(conf.get(option) or [])
            except cfg.NoSuchOptError:
                pass
    return tcp_ports, udp_ports


class NotifyMixin(object):
    """Notification Mixin

    This adds the ability to send usage events to an Instance object.
    """

    def _get_service_id(self, datastore_manager, id_map):
        if datastore_manager in id_map:
            datastore_manager_id = id_map[datastore_manager]
        else:
            datastore_manager_id = cfg.UNKNOWN_SERVICE_ID
            LOG.error("Datastore ID for Manager (%s) is not configured",
                      datastore_manager)
        return datastore_manager_id

    def send_usage_event(self, event_type, **kwargs):
        event_type = 'trove.instance.%s' % event_type
        publisher_id = CONF.host
        # Grab the instance size from the kwargs or from the nova client
        instance_size = kwargs.pop('instance_size', None)
        flavor = self.nova_client.flavors.get(self.flavor_id)
        server = kwargs.pop('server', None)
        if server is None:
            server = self.nova_client.servers.get(self.server_id)
        az = getattr(server, 'OS-EXT-AZ:availability_zone', None)

        # Default payload
        created_time = timeutils.isotime(self.db_info.created)
        payload = {
            'availability_zone': az,
            'created_at': created_time,
            'name': self.name,
            'instance_id': self.id,
            'instance_name': self.name,
            'instance_size': instance_size or flavor.ram,
            'instance_type': flavor.name,
            'instance_type_id': flavor.id,
            'launched_at': created_time,
            'nova_instance_id': self.server_id,
            'region': CONF.region,
            'state_description': self.status,
            'state': self.status,
            'tenant_id': self.tenant_id,
            'user_id': self.context.user_id,
        }

        if CONF.get(self.datastore_version.manager).volume_support:
            payload.update({
                'volume_size': self.volume_size,
                'nova_volume_id': self.volume_id
            })

        payload['service_id'] = self._get_service_id(
            self.datastore_version.manager, CONF.notification_service_id)

        # Update payload with all other kwargs
        payload.update(kwargs)
        LOG.debug('Sending event: %(event_type)s, %(payload)s',
                  {'event_type': event_type, 'payload': payload})

        notifier = rpc.get_notifier(
            service="taskmanager", publisher_id=publisher_id)

        notifier.info(self.context, event_type, payload)


class ConfigurationMixin(object):
    """Configuration Mixin

    Configuration related tasks for instances and resizes.
    """

    def _render_config(self, flavor):
        config = template.SingleInstanceConfigTemplate(
            self.datastore_version, flavor, self.id)
        config.render()
        return config

    def _render_replica_source_config(self, flavor):
        config = template.ReplicaSourceConfigTemplate(
            self.datastore_version, flavor, self.id)
        config.render()
        return config

    def _render_replica_config(self, flavor):
        config = template.ReplicaConfigTemplate(
            self.datastore_version, flavor, self.id)
        config.render()
        return config

    def _render_config_dict(self, flavor):
        config = template.SingleInstanceConfigTemplate(
            self.datastore_version, flavor, self.id)
        ret = config.render_dict()
        LOG.debug("the default template dict of mysqld section: %s", ret)
        return ret


def cluster_has_members(cluster_id):
    return bool(DBInstance.find_all(cluster_id=cluster_id,
                                    deleted=False).all())


def set_cluster_deleted(cluster_id):
    LOG.debug("setting cluster %s as deleted.", cluster_id)
    cluster = DBCluster.find_by(id=cluster_id)
    cluster.deleted = True
    cluster.deleted_at = timeutils.utcnow()
    cluster.task_status = tasks.ClusterTasks.NONE
    cluster.save()


class ClusterTasks(Cluster):

    def update_statuses_on_failure(self, cluster_id, shard_id=None,
                                   status=None, instance_ids=None):

        if CONF.update_status_on_fail:
            if shard_id:
                db_instances = DBInstance.find_all(cluster_id=cluster_id,
                                                   shard_id=shard_id).all()
            else:
                db_instances = DBInstance.find_all(
                    cluster_id=cluster_id).all()
            if instance_ids is not None:
                # Only the members waited for: a grow's new members, not
                # the members that serve.
                db_instances = [db for db in db_instances
                                if db.id in instance_ids]

            for db_instance in db_instances:
                db_instance.set_task_status(
                    status or InstanceTasks.BUILDING_ERROR_SERVER)
                db_instance.save()
        # The cluster's task too: the API deletes a cluster only without
        # one, and a build that failed or timed out never cleared it.
        self.reset_task()

    @classmethod
    def get_ip(cls, instance):
        return instance.get_visible_ip_addresses()[0].get('address')

    def _all_instances_ready(self, instance_ids, cluster_id,
                             shard_id=None):
        """Wait for all instances to get READY."""
        return self._all_instances_acquire_status(
            instance_ids, cluster_id, shard_id,
            srvstatus.ServiceStatuses.INSTANCE_READY,
            fast_fail_statuses=[
                srvstatus.ServiceStatuses.FAILED,
                srvstatus.ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT
            ]
        )

    def _all_instances_shutdown(self, instance_ids, cluster_id,
                                shard_id=None):
        """Wait for all instances to go SHUTDOWN."""
        return self._all_instances_acquire_status(
            instance_ids, cluster_id, shard_id,
            srvstatus.ServiceStatuses.SHUTDOWN,
            fast_fail_statuses=[
                srvstatus.ServiceStatuses.FAILED,
                srvstatus.ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT
            ]
        )

    def _all_instances_running(self, instance_ids, cluster_id, shard_id=None):
        """Wait for all instances to become ACTIVE."""
        return self._all_instances_acquire_status(
            instance_ids, cluster_id, shard_id,
            srvstatus.ServiceStatuses.RUNNING,
            fast_fail_statuses=[
                srvstatus.ServiceStatuses.FAILED,
                srvstatus.ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT
            ]
        )

    def _all_instances_healthy(self, instance_ids, cluster_id, shard_id=None):
        """Wait for all instances to become HEALTHY."""
        return self._all_instances_acquire_status(
            instance_ids, cluster_id, shard_id,
            srvstatus.ServiceStatuses.HEALTHY,
            fast_fail_statuses=[
                srvstatus.ServiceStatuses.FAILED,
                srvstatus.ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT
            ]
        )

    def _all_instances_acquire_status(
            self, instance_ids, cluster_id, shard_id, expected_status,
            fast_fail_statuses=None):

        def _is_fast_fail_status(status):
            return ((fast_fail_statuses is not None) and
                    ((status == fast_fail_statuses) or
                     (status in fast_fail_statuses)))

        # An instance that could not be built never reports a status, so
        # waiting for one only ends with the timeout. That holds for every
        # build error, not just for a server Nova refused: a security
        # group, a port or a volume that could not be created leaves the
        # instance without a server just the same.
        build_errors = (
            InstanceTasks.BUILDING_ERROR_DNS,
            InstanceTasks.BUILDING_ERROR_SERVER,
            InstanceTasks.BUILDING_ERROR_VOLUME,
            InstanceTasks.BUILDING_ERROR_SEC_GROUP,
            InstanceTasks.BUILDING_ERROR_REPLICA,
            InstanceTasks.BUILDING_ERROR_TIMEOUT_GA,
            InstanceTasks.BUILDING_ERROR_PORT,
        )

        def _all_have_status(ids):
            for instance_id in ids:
                status = InstanceServiceStatus.find_by(
                    instance_id=instance_id).get_status()
                task_status = DBInstance.find_by(
                    id=instance_id).get_task_status()
                if (_is_fast_fail_status(status) or
                        (task_status in build_errors)):
                    # if one has failed, no need to continue polling
                    LOG.debug("Instance %(id)s has acquired a fast-fail "
                              "status %(status)s and"
                              " task_status %(task_status)s.",
                              {'id': instance_id, 'status': status,
                               'task_status': task_status})
                    return True
                if status != expected_status:
                    # if one is not in the expected state, continue polling
                    LOG.debug("Instance %(id)s was %(status)s.",
                              {'id': instance_id, 'status': status})
                    return False

            return True

        def _instance_ids_with_failures(ids):
            LOG.debug("Checking for service failures on instances: %s", ids)
            failed_instance_ids = []
            for instance_id in ids:
                status = InstanceServiceStatus.find_by(
                    instance_id=instance_id).get_status()
                task_status = DBInstance.find_by(
                    id=instance_id).get_task_status()
                if (_is_fast_fail_status(status) or
                        (task_status in build_errors)):
                    failed_instance_ids.append(instance_id)
            return failed_instance_ids

        LOG.debug("Polling until all instances acquire %(expected)s "
                  "status: %(ids)s",
                  {'expected': expected_status, 'ids': instance_ids})
        try:
            utils.poll_until(lambda: instance_ids,
                             lambda ids: _all_have_status(ids),
                             sleep_time=CONF.usage_sleep_time,
                             time_out=CONF.usage_timeout)
        except PollTimeOut:
            LOG.exception("Timed out while waiting for all instances "
                          "to become %s.", expected_status)
            self.update_statuses_on_failure(cluster_id, shard_id,
                                            instance_ids=instance_ids)
            return False

        failed_ids = _instance_ids_with_failures(instance_ids)
        if failed_ids:
            LOG.error("Some instances failed: %s", failed_ids)
            self.update_statuses_on_failure(cluster_id, shard_id,
                                            instance_ids=instance_ids)
            return False

        LOG.debug("All instances have acquired the expected status %s.",
                  expected_status)

        return True

    def delete_cluster(self, context, cluster_id):

        LOG.debug("begin delete_cluster for id: %s", cluster_id)

        def all_instances_marked_deleted():
            return not cluster_has_members(cluster_id)

        try:
            utils.poll_until(all_instances_marked_deleted,
                             sleep_time=2,
                             time_out=CONF.cluster_delete_time_out)
        except PollTimeOut:
            LOG.warning("Cluster %s is not deleted yet: its members are "
                        "still being deleted.", cluster_id)
            return

        set_cluster_deleted(cluster_id)
        LOG.debug("end delete_cluster for id: %s", cluster_id)

    def wait_for_deletes(self, cluster_id, instance_ids):
        """Wait until the members are deleted. A member whose server takes
        longer than cluster_delete_time_out to go is still being deleted,
        and is no reason to leave the other members as they were; raises
        PollTimeOut for one that is not.
        """
        def left():
            members = DBInstance.find_all(cluster_id=cluster_id,
                                          deleted=False).all()
            return [member for member in members if member.id in instance_ids]

        try:
            utils.poll_until(lambda: not left(), sleep_time=2,
                             time_out=CONF.cluster_delete_time_out)
        except PollTimeOut:
            going = left()
            if not CONF.delete_retry_interval or any(
                    db_instance.task_status != InstanceTasks.DELETING
                    for db_instance in going):
                raise
            LOG.warning("Cluster %(c)s goes on without waiting for the "
                        "members that are still being deleted: %(i)s",
                        {'c': cluster_id,
                         'i': [db_instance.id for db_instance in going]})

    def rolling_restart_cluster(self, context, cluster_id, delay_sec=0,
                                ordering_function=None, before_member=None):
        """Restart the members one after another, in the datastore's order
        (``ordering_function``, a sort key); ``before_member(instance)``
        runs before each (a primary handing over to another member).
        """
        LOG.debug("Begin rolling cluster restart for id: %s", cluster_id)

        def _restart_cluster_instance(instance):
            LOG.debug("Restarting instance with id: %s", instance.id)
            context.notification = (
                DBaaSInstanceRestart(context, **request_info))
            with StartNotification(context, instance_id=instance.id):
                with EndNotification(context):
                    instance.update_db(task_status=InstanceTasks.REBOOTING)
                    instance.restart()

        cluster_notification = context.notification
        request_info = cluster_notification.serialize(context)
        watch = otimeutils.StopWatch(duration=CONF.cluster_usage_timeout)
        watch.start()
        try:
            node_db_inst = DBInstance.find_all(cluster_id=cluster_id,
                                               deleted=False).all()
            if ordering_function is not None:
                # The datastore's order: a primary after its standbys,
                # say.
                node_db_inst.sort(key=ordering_function)
            for index, db_inst in enumerate(node_db_inst):
                if watch.expired():
                    LOG.error("Timeout for restarting cluster %s.",
                              cluster_id)
                    raise PollTimeOut
                if index > 0:
                    LOG.debug(
                        "Waiting (%ds) for restarted nodes to rejoin the "
                        "cluster before proceeding.", delay_sec)
                    time.sleep(delay_sec)
                instance = BuiltInstanceTasks.load(context, db_inst.id)
                if before_member is not None:
                    before_member(instance)
                _restart_cluster_instance(instance)
        except PollTimeOut:
            LOG.exception("Timeout for restarting cluster.")
            raise
        except Exception:
            LOG.exception("Error restarting cluster %s.", cluster_id)
            raise
        finally:
            context.notification = cluster_notification
            self.reset_task()

        LOG.debug("End rolling restart for id: %s.", cluster_id)

    def rolling_upgrade_cluster(self, context, cluster_id,
                                datastore_version, ordering_function=None,
                                before_member=None):
        """Upgrade the members one after another, as
        ``rolling_restart_cluster`` restarts them.
        """
        LOG.debug("Begin rolling cluster upgrade for id: %s.", cluster_id)

        def _upgrade_cluster_instance(instance):
            LOG.debug("Upgrading instance with id: %s.", instance.id)
            context.notification = (
                DBaaSInstanceUpgrade(context, **request_info))
            with StartNotification(
                    context, instance_id=instance.id,
                    datastore_version_id=datastore_version.id):
                with EndNotification(context):
                    instance.update_db(
                        datastore_version_id=datastore_version.id,
                        task_status=InstanceTasks.UPGRADING)
                    instance.upgrade(datastore_version)

        cluster_notification = context.notification
        request_info = cluster_notification.serialize(context)
        watch = otimeutils.StopWatch(duration=CONF.cluster_usage_timeout)
        watch.start()
        try:
            instances = []
            for db_inst in DBInstance.find_all(cluster_id=cluster_id,
                                               deleted=False).all():
                instance = BuiltInstanceTasks.load(
                    context, db_inst.id)
                instances.append(instance)

            if ordering_function is not None:
                instances.sort(key=ordering_function)

            for instance in instances:
                if watch.expired():
                    LOG.error("Timeout for upgrading cluster %s.",
                              cluster_id)
                    raise PollTimeOut
                if before_member is not None:
                    before_member(instance)
                _upgrade_cluster_instance(instance)

            self.reset_task()
        except PollTimeOut:
            LOG.exception("Timeout for upgrading cluster.")
            self.update_statuses_on_failure(
                cluster_id, status=InstanceTasks.UPGRADING_ERROR)
        except Exception:
            LOG.exception("Error upgrading cluster %s.", cluster_id)
            self.update_statuses_on_failure(
                cluster_id, status=InstanceTasks.UPGRADING_ERROR)
        finally:
            context.notification = cluster_notification

        LOG.debug("End upgrade_cluster for id: %s.", cluster_id)


class FreshInstanceTasks(FreshInstance, NotifyMixin, ConfigurationMixin):
    """
    FreshInstanceTasks contains the tasks related an instance that not
    associated with a compute server.
    """

    def wait_for_instance(self, timeout, flavor):
        # Make sure the service becomes active before sending a usage
        # record to avoid over billing a customer for an instance that
        # fails to build properly.
        error_message = ''
        error_details = ''
        try:
            LOG.info("Waiting for instance %s up and running with "
                     "timeout %ss", self.id, timeout)
            utils.poll_until(self._service_is_active,
                             sleep_time=CONF.usage_sleep_time,
                             time_out=timeout)

            LOG.info("Created instance %s successfully.", self.id)
            if not self.db_info.task_status.is_error:
                self.reset_task_status()
            TroveInstanceCreate(instance=self,
                                instance_size=flavor['ram']).notify()
        except exception.ComputeInstanceNotFound:
            # Check if the instance has been deleted by another request.
            instance = DBInstance.find_by(id=self.id)
            if (instance.deleted or
                    instance.task_status == InstanceTasks.DELETING):
                LOG.warning(f"Instance {self.id} has been deleted during "
                            f"waiting for creation")
                return
        except (TroveError, PollTimeOut) as ex:
            LOG.error("Failed to create instance %s, error: %s.",
                      self.id, str(ex))
            self.update_statuses_on_time_out()
            error_message = "%s" % ex
            error_details = traceback.format_exc()
        except Exception as ex:
            LOG.error("Failed to send usage create-event for instance %s, "
                      "error: %s", self.id, str(ex))
            error_message = "%s" % ex
            error_details = traceback.format_exc()
        finally:
            if error_message:
                inst_models.save_instance_fault(
                    self.id, error_message, error_details,
                    skip_delta=CONF.usage_sleep_time + 1
                )

    def _create_port(self, network_info, security_groups, is_mgmt=False,
                     is_public=False):
        name = 'trove-%s' % self.id
        type = 'Management' if is_mgmt else 'User'
        description = '%s port for trove instance %s' % (type, self.id)

        try:
            port_id = neutron.create_port(
                self.neutron_client, name,
                description, network_info.get('network_id'),
                security_groups,
                is_public=is_public,
                subnet_id=network_info.get('subnet_id'),
                ip=network_info.get('ip_address'),
                is_mgmt=is_mgmt,
                project_id=self.tenant_id
            )
        except Exception as e:
            self.update_db(
                task_status=inst_models.InstanceTasks.BUILDING_ERROR_PORT
            )
            error = (f"Failed to create {type} port for instance {self.id}: "
                     f"{str(e)}")
            raise TroveError(message=error)

        return port_id

    def _prepare_networks_for_instance(self, datastore_manager, nics,
                                       access=None):
        """Prepare the networks for the trove instance.

        'nics' contains the networks that management network always comes at
        last.

        returns a list of dicts which only contains port-id.
        """
        LOG.info("Preparing networks for the instance %s", self.id)
        security_group = None
        networks = copy.deepcopy(nics)
        access = access or {}

        if CONF.trove_security_groups_support:
            user_network_id = None
            if len(networks) > 1 or not CONF.management_networks:
                user_network_id = (networks[0] or {}).get('network_id')
            security_group = self._create_secgroup(
                datastore_manager,
                access.get('allowed_cidrs', []),
                is_public=access.get('is_public', False),
                network_id=user_network_id,
            )
            LOG.info(
                "Security group %s created for instance %s",
                security_group, self.id
            )

        # Create management port
        if CONF.management_networks:
            port_sgs = [security_group] if security_group else []
            if len(CONF.management_security_groups) > 0:
                port_sgs = CONF.management_security_groups
            # The management network is always the last one
            networks.pop(-1)
            port_id = self._create_port(
                {'network_id': CONF.management_networks[-1]},
                port_sgs,
                is_mgmt=True,
            )
            LOG.info("Management port %s created for instance: %s", port_id,
                     self.id)
            networks.append({"port-id": port_id})

        if not CONF.management_networks and not networks:
            return None

        # Create port in the user defined network, associate floating IP if
        # needed
        if len(networks) > 1 or not CONF.management_networks:
            network_info = networks.pop(0)
            port_sgs = [security_group] if security_group else []
            # An instance that joins a frozen group is frozen with it.
            port_sgs, port_made = freeze.security_groups_for_new_port(
                self.neutron_client, self.db_info, port_sgs)
            port_id = self._create_port(
                network_info,
                port_sgs,
                is_mgmt=False,
                is_public=access.get('is_public', False),
            )
            port_made(port_id)
            LOG.info("User port %s created for instance %s", port_id,
                     self.id)
            networks.insert(0, {"port-id": port_id})

        LOG.info(
            "Finished to prepare networks for the instance %s, networks: %s",
            self.id, networks
        )
        return networks

    def create_instance(self, flavor, image_id, databases, users,
                        datastore_manager, packages, volume_size,
                        backup_id, availability_zone, root_password, nics,
                        overrides, cluster_config, snapshot, volume_type,
                        modules, scheduler_hints, access=None,
                        ds_version=None):
        """Create trove instance.

        It is the caller's responsibility to ensure that
        FreshInstanceTasks.wait_for_instance is called after
        create_instance to ensure that the proper usage event gets sent
        """
        LOG.info(
            "Creating instance %s, nics: %s, access: %s",
            self.id, nics, access
        )
        networks = self._prepare_networks_for_instance(
            datastore_manager, nics, access=access
        )

        files = self.get_injected_files(datastore_manager,
                                        ds_version,
                                        networks=networks)
        backup_info = None
        cinder_snapshot_id = None
        if backup_id is not None:
            backup = Backup.get_by_id(self.context, backup_id)
            backup_info = {
                'id': backup_id,
                'instance_id': backup.instance_id,
                'location': backup.location,
                'type': backup.backup_type,
                'checksum': backup.checksum,
                'storage_driver': backup.storage_driver
            }
            if backup.storage_driver in ["cinder"]:
                cinder_snapshot_id = backup.location.split("/")[-1]
            if backup.storage_driver == 'swift':
                swift = clients.swift_client(self.context)
                backup_info['swift_url'] = swift.url

        cinder_volume_type = volume_type or CONF.cinder_volume_type
        volume_info = self._create_server_volume(
            flavor['id'], image_id,
            datastore_manager, volume_size,
            availability_zone, networks,
            files, cinder_snapshot_id,
            cinder_volume_type, scheduler_hints
        )

        config = self._render_config(flavor)
        self._guest_prepare(flavor['ram'], volume_info,
                            packages, databases, users, backup_info,
                            config.config_contents, root_password,
                            overrides,
                            cluster_config, snapshot, modules,
                            ds_version=ds_version,
                            properties=instance_properties.guest_properties(
                                self.db_info.get_properties()))

        if root_password:
            self.report_root_enabled()

        # when DNS is supported, we attempt to add this after the
        # instance is prepared.  Otherwise, if DNS fails, instances
        # end up in a poorer state and there's no tooling around
        # re-sending the prepare call; retrying DNS is much easier.
        try:
            self._create_dns_entry()
        except Exception as e:
            log_fmt = "Error creating DNS entry for instance: %s"
            exc_fmt = _("Error creating DNS entry for instance: %s")
            err = inst_models.InstanceTasks.BUILDING_ERROR_DNS
            self._log_and_raise(e, log_fmt, exc_fmt, self.id, err)

    def attach_replication_slave(self, snapshot, flavor):
        LOG.debug("Calling attach_replication_slave for %s.", self.id)
        try:
            replica_config = self._render_replica_config(flavor)
            self.guest.attach_replication_slave(snapshot,
                                                replica_config.config_contents)
        except GuestError as e:
            log_fmt = "Error attaching instance %s as replica."
            exc_fmt = _("Error attaching instance %s as replica.")
            err = inst_models.InstanceTasks.BUILDING_ERROR_REPLICA
            self._log_and_raise(e, log_fmt, exc_fmt, self.id, err)

    def get_replication_master_snapshot(self, context, slave_of_id, flavor,
                                        parent_backup_id=None,
                                        snapshot_driver='swift'):
        # First check to see if we need to take a backup
        master = BuiltInstanceTasks.load(context, slave_of_id)
        backup_required = master.backup_required_for_replication()
        if backup_required:
            # if we aren't passed in a backup id, look it up to possibly do
            # an incremental backup, thus saving time. Only for datastores
            # whose backups can be incremental: for the others the snapshot
            # failed outright whenever the source had a backup already.
            if not utils.supports_incremental_backup(
                    master.datastore_version.manager):
                parent_backup_id = None
            elif not parent_backup_id:
                backup = Backup.get_last_completed(
                    context, slave_of_id, include_incremental=True)
                if backup:
                    parent_backup_id = backup.id
        else:
            LOG.debug('Skip creating replication master backup')

        snapshot_info = {
            'name': "Replication snapshot for %s" % self.id,
            'description': "Backup image used to initialize replication slave",
            'instance_id': slave_of_id,
            'parent_id': parent_backup_id,
            'tenant_id': self.tenant_id,
            'state': BackupState.NEW,
            'datastore_version_id': self.datastore_version.id,
            'deleted': False,
            'replica_number': 1,
            'backup_info': {},
            'storage_driver': snapshot_driver
        }

        replica_backup_id = None
        if backup_required:
            try:
                db_info = DBBackup.create(**snapshot_info)
                replica_backup_id = db_info.id
            except InvalidModelError:
                log_fmt = ("Unable to create replication snapshot record "
                           "for instance: %s")
                exc_fmt = _("Unable to create replication snapshot record "
                            "for instance: %s")
                LOG.exception(log_fmt, self.id)
                raise BackupCreationError(exc_fmt % self.id)
            if parent_backup_id:
                # Look up the parent backup  info or fail early if not
                #  found or if the user does not have access to the parent.
                _parent = Backup.get_by_id(context, parent_backup_id)
                parent = {
                    'location': _parent.location,
                    'checksum': _parent.checksum,
                }
                snapshot_info.update({
                    'parent': parent,
                })

        try:
            snapshot_info.update({
                'id': replica_backup_id,
                'datastore': master.datastore.name,
                'datastore_version': master.datastore_version.name,
            })
            if snapshot_driver == 'swift':
                swift = clients.swift_client(context)
                snapshot_info.update({'swift_url': swift.url})

            snapshot = master.get_replication_snapshot(
                snapshot_info, flavor=master.flavor_id)
            snapshot.update({
                'config': self._render_replica_config(flavor).config_contents
            })

            # Create a cinder snapshot without call agent
            if snapshot_driver == 'cinder':
                master.create_backup(snapshot_info)

            snapshot['dataset'].update(snapshot_info.get('backup_info'))
            return snapshot
        except Exception as e_create:
            create_log_fmt = (
                "Error creating replication snapshot from "
                "instance %(source)s for new replica %(replica)s.")
            create_exc_fmt = (
                "Error creating replication snapshot from "
                "instance %(source)s for new replica %(replica)s.")
            create_fmt_content = {
                'source': slave_of_id,
                'replica': self.id
            }
            err = inst_models.InstanceTasks.BUILDING_ERROR_REPLICA
            e_create_fault = create_log_fmt % create_fmt_content
            e_create_stack = traceback.format_exc()
            # we persist fault details to source instance
            inst_models.save_instance_fault(slave_of_id, e_create_fault,
                                            e_create_stack)

            # if the delete of the 'bad' backup fails, it'll mask the
            # create exception, so we trap it here
            try:
                if backup_required:
                    Backup.delete(context, replica_backup_id)
            except Exception as e_delete:
                LOG.error(create_log_fmt, create_fmt_content)
                # Make sure we log any unexpected errors from the create
                if not isinstance(e_create, TroveError):
                    LOG.exception(e_create)
                delete_log_fmt = (
                    "An error occurred while deleting a bad "
                    "replication snapshot from instance %(source)s.")
                delete_exc_fmt = _(
                    "An error occurred while deleting a bad "
                    "replication snapshot from instance %(source)s.")
                # we've already logged the create exception, so we'll raise
                # the delete (otherwise the create will be logged twice)
                self._log_and_raise(e_delete, delete_log_fmt, delete_exc_fmt,
                                    {'source': slave_of_id}, err)

            # the delete worked, so just log the original problem with create
            self._log_and_raise(e_create, create_log_fmt, create_exc_fmt,
                                create_fmt_content, err)

    def report_root_enabled(self):
        common_models.RootHistory.create(self.context, self.id)

    def update_statuses_on_time_out(self):
        if CONF.update_status_on_fail:
            # Updating service status
            service = InstanceServiceStatus.find_by(instance_id=self.id)
            service.set_status(
                srvstatus.ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT)
            service.save()
            LOG.error(
                "Service status: %s, service error description: %s",
                srvstatus.ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT.api_status,
                srvstatus.ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT.description
            )

            # Updating instance status
            db_info = DBInstance.find_by(id=self.id, deleted=False)
            db_info.set_task_status(InstanceTasks.BUILDING_ERROR_TIMEOUT_GA)
            db_info.save()
            LOG.error(
                "Trove instance status: %s, Trove instance status "
                "description: %s",
                InstanceTasks.BUILDING_ERROR_TIMEOUT_GA.action,
                InstanceTasks.BUILDING_ERROR_TIMEOUT_GA.db_text
            )

    def _service_is_active(self):
        """
        Check that the database guest is active.

        This function is meant to be called with poll_until to check that
        the guest is alive before sending a 'create' message. This prevents
        over billing a customer for an instance that they can never use.

        Returns: boolean if the service is active.
        Raises: TroveError if the service is in a failure state.
        """
        service = InstanceServiceStatus.find_by(instance_id=self.id)
        status = service.get_status()

        if (status == srvstatus.ServiceStatuses.RUNNING or
                status == srvstatus.ServiceStatuses.INSTANCE_READY or
                status == srvstatus.ServiceStatuses.HEALTHY):
            return True
        elif status not in [srvstatus.ServiceStatuses.NEW,
                            srvstatus.ServiceStatuses.BUILDING,
                            srvstatus.ServiceStatuses.UNKNOWN,
                            srvstatus.ServiceStatuses.DELETED]:
            raise TroveError(_("Service not active, status: %s") % status)

        c_id = self.db_info.compute_instance_id
        try:
            server = self.nova_client.servers.get(c_id)
        except Exception as e:
            if getattr(e, 'message', '') == 'Not found':
                raise exception.ComputeInstanceNotFound(instance_id=self.id,
                                                        server_id=c_id)
            else:
                raise TroveError(
                    _("Failed to get server %(server)s for instance "
                      "%(instance)s, error: %(error)s"),
                    server=c_id, instance=self.id, error=str(e)
                )

        server_status = server.status
        if server_status in [InstanceStatus.ERROR,
                             InstanceStatus.FAILED]:
            server_fault_message = 'No fault found'
            try:
                server_fault_message = server.fault.get('message', 'Unknown')
            except AttributeError:
                pass
            raise TroveError(
                _("Server not active, status: %(status)s, fault message: "
                  "%(srv_msg)s") %
                {'status': server_status, 'srv_msg': server_fault_message}
            )
        return False

    def _build_sg_rules_mapping(self, rule_ports):
        final = []
        cidr = CONF.trove_security_group_rule_cidr
        for port_or_range in set(rule_ports):
            from_, to_ = port_or_range[0], port_or_range[-1]
            final.append({'cidr': cidr,
                          'from_': str(from_),
                          'to_': str(to_)})
        return final

    def _create_server_volume(self, flavor_id, image_id, datastore_manager,
                              volume_size, availability_zone, nics, files,
                              snapshot_id, volume_type, scheduler_hints):
        LOG.debug("Begin _create_server_volume for instance: %s", self.id)
        server = None
        volume_info = self._build_volume_info(
            datastore_manager,
            snapshot_id=snapshot_id,
            volume_size=volume_size,
            volume_type=volume_type,
            availability_zone=availability_zone)
        block_device_mapping_v2 = volume_info['block_device']

        if CONF.volume_rootdisk_support:
            block_device_mapping_v2.insert(
                0, self._create_root_volume(
                    image_id,
                    CONF.volume_rootdisk_size,
                    volume_type,
                    availability_zone
                ))
            image_id = None

        try:
            server = self._create_server(
                flavor_id, image_id,
                datastore_manager,
                block_device_mapping_v2,
                availability_zone, nics, files,
                scheduler_hints
            )
            server_id = server.id
            # Save server ID.
            self.update_db(compute_instance_id=server_id)
        except Exception as e:
            log_fmt = "Failed to create server for instance %s"
            exc_fmt = _("Failed to create server for instance %s")
            err = inst_models.InstanceTasks.BUILDING_ERROR_SERVER
            self._log_and_raise(e, log_fmt, exc_fmt, self.id, err)
        LOG.debug("End _create_server_volume for instance: %s", self.id)
        return volume_info

    def _build_volume_info(self, datastore_manager,
                           snapshot_id=None, volume_size=None,
                           volume_type=None, availability_zone=None):
        volume_info = None
        volume_support = self.volume_support
        device_path = self.device_path
        mount_point = CONF.get(datastore_manager).mount_point
        LOG.debug("trove volume support = %s", volume_support)
        if volume_support:
            try:
                volume_info = self._create_volume(
                    volume_size, volume_type, datastore_manager,
                    availability_zone, snapshot_id=snapshot_id)
            except Exception as e:
                log_fmt = "Failed to create volume for instance %s"
                exc_fmt = _("Failed to create volume for instance %s")
                err = inst_models.InstanceTasks.BUILDING_ERROR_VOLUME
                self._log_and_raise(e, log_fmt, exc_fmt, self.id, err)
        else:
            LOG.debug("device_path = %(path)s\n"
                      "mount_point = %(point)s",
                      {
                          "path": device_path,
                          "point": mount_point
                      })
            volume_info = {
                'block_device': None,
                'device_path': device_path,
                'mount_point': mount_point,
            }
        return volume_info

    # We remove all translations for messages logging execpet those for
    # exception raising. And we cannot use _(xxxx) instead of _("xxxx")
    # because of H701 PEP8 checking. So we pass log format , exception
    # format, and format content in and do translations only if needed.
    def _log_and_raise(self, exc, log_fmt, exc_fmt,
                       fmt_content, task_status):
        LOG.error("%(message)s\n%(exc)s\n%(trace)s",
                  {"message": log_fmt % fmt_content,
                   "exc": exc,
                   "trace": traceback.format_exc()})
        self.update_db(task_status=task_status)
        exc_message = '\n%s' % exc if exc else ''
        full_message = "%s%s" % (exc_fmt % fmt_content, exc_message)
        raise TroveError(message=full_message)

    def _create_root_volume(self, image_id,
                            volume_size, volume_type, availability_zone):
        LOG.debug("Begin _create_root_volume for instance: %s", self.id)
        volume_client = create_cinder_client(self.context, self.region_name)
        volume_desc = ("root volume for %s" % self.id)
        volume_kwargs = {
            'size': volume_size,
            'name': "trove-%s" % self.id,
            'description': volume_desc,
            'volume_type': volume_type,
            'imageRef': image_id
        }
        if CONF.enable_volume_az:
            volume_kwargs['availability_zone'] = availability_zone

        volume_ref = volume_client.volumes.create(**volume_kwargs)

        utils.poll_until(
            lambda: volume_client.volumes.get(volume_ref.id),
            lambda v_ref: v_ref.status in ['available', 'error'],
            sleep_time=2,
            time_out=CONF.volume_time_out)

        v_ref = volume_client.volumes.get(volume_ref.id)
        if v_ref.status in ['error']:
            raise VolumeCreationFailure()

        block_device_mapping_v2 = {
            "uuid": v_ref.id,
            "boot_index": 0,
            "source_type": "volume",
            "destination_type": "volume",
            "delete_on_termination": True
        }

        LOG.debug("End _create_root_volume for instance: %s", self.id)
        return block_device_mapping_v2

    def _create_volume(self, volume_size, volume_type, datastore_manager,
                       availability_zone, snapshot_id=None):
        LOG.debug("Begin _create_volume for id: %s", self.id)
        volume_client = create_cinder_client(self.context, self.region_name)
        volume_desc = ("datastore volume for %s" % self.id)
        volume_kwargs = {
            'size': volume_size,
            'name': "trove-%s" % self.id,
            'description': volume_desc,
            'volume_type': volume_type}

        if snapshot_id:
            volume_kwargs.update({'snapshot_id': snapshot_id})

        if CONF.enable_volume_az:
            volume_kwargs['availability_zone'] = availability_zone
        volume_ref = volume_client.volumes.create(**volume_kwargs)

        # Record the volume ID in case something goes wrong.
        self.update_db(volume_id=volume_ref.id)

        utils.poll_until(
            lambda: volume_client.volumes.get(volume_ref.id),
            lambda v_ref: v_ref.status in ['available', 'error'],
            sleep_time=2,
            time_out=CONF.volume_time_out)

        v_ref = volume_client.volumes.get(volume_ref.id)
        if v_ref.status in ['error']:
            raise VolumeCreationFailure()
        LOG.debug("End _create_volume for id: %s", self.id)
        return self._build_volume(v_ref, datastore_manager)

    def _build_volume(self, v_ref, datastore_manager):
        LOG.debug("Created volume %s", v_ref)
        # TODO(zhaochao): from Liberty, Nova libvirt driver does not honor
        # user-supplied device name anymore, so we may need find a new
        # method to make sure the volume is correctly mounted inside the
        # guest, please refer to the 'intermezzo-problem-with-device-names'
        # section of Nova user referrence at:
        # https://docs.openstack.org/nova/latest/user/block-device-mapping.html
        bdm = CONF.block_device_mapping

        # use Nova block_device_mapping_v2, referrence:
        # https://docs.openstack.org/api-ref/compute/#create-server
        block_device_v2 = [{
            "uuid": v_ref.id,
            "source_type": "volume",
            "destination_type": "volume",
            "device_name": bdm,
            "volume_size": v_ref.size,
            "delete_on_termination": CONF.data_volume_delete_on_termination
        }]
        created_volumes = [{'id': v_ref.id,
                            'size': v_ref.size}]

        device_path = self.device_path
        mount_point = CONF.get(datastore_manager).mount_point

        LOG.debug("block_device = %(device)s\n"
                  "volume = %(volume)s\n"
                  "device_path = %(path)s\n"
                  "mount_point = %(point)s",
                  {"device": block_device_v2,
                   "volume": created_volumes,
                   "path": device_path,
                   "point": mount_point})

        volume_info = {'block_device': block_device_v2,
                       'device_path': device_path,
                       'mount_point': mount_point}
        return volume_info

    def _create_server(self, flavor_id, image_id, datastore_manager,
                       block_device_mapping_v2, availability_zone,
                       nics, files={}, scheduler_hints=None):
        userdata = self.prepare_userdata(datastore_manager)
        metadata = {'trove_project_id': self.tenant_id,
                    'trove_user_id': self.context.user_id,
                    'trove_instance_id': self.id}
        if not metadata['trove_user_id']:
            # Nova takes strings only. The repair makes a server with no
            # user's request behind it (a new one for an instance whose
            # server is gone, which alone told the user): it tells none.
            del metadata['trove_user_id']
        bdmap_v2 = block_device_mapping_v2
        config_drive = CONF.use_nova_server_config_drive
        key_name = CONF.nova_keypair

        # Use config_drive instead by userdata
        # We will inject guest config by cloud-config
        if files:
            if not userdata:
                userdata = self.prepare_cloud_config(files)
            else:
                userdata = self.combine_cloudinit_userdata(
                    self.prepare_cloud_config(files),
                    userdata)
            files = {}

        tags = utils.filter_nova_tags(
            ['trove_instance', f'trove_{datastore_manager}'] + [
                f"{key}_{value}" for key, value in metadata.items()
            ])

        server = self.nova_client.servers.create(
            self.name, image_id, flavor_id, key_name=key_name, nics=nics,
            block_device_mapping_v2=bdmap_v2,
            files=files, userdata=userdata, tags=tags,
            availability_zone=availability_zone,
            config_drive=config_drive, scheduler_hints=scheduler_hints,
            meta=metadata,
        )
        LOG.debug("Created new compute instance %(server_id)s "
                  "for database instance %(id)s",
                  {'server_id': server.id, 'id': self.id})
        return server

    def _guest_prepare(self, flavor_ram, volume_info,
                       packages, databases, users, backup_info=None,
                       config_contents=None, root_password=None,
                       overrides=None, cluster_config=None, snapshot=None,
                       modules=None, ds_version=None, properties=None):
        LOG.debug("Entering guest_prepare")
        # Now wait for the response from the create to do additional work
        self.guest.prepare(flavor_ram, packages, databases, users,
                           device_path=volume_info['device_path'],
                           mount_point=volume_info['mount_point'],
                           backup_info=backup_info,
                           config_contents=config_contents,
                           root_password=root_password,
                           overrides=overrides,
                           cluster_config=cluster_config,
                           snapshot=snapshot, modules=modules,
                           ds_version=ds_version, properties=properties)

    def _create_dns_entry(self):
        dns_support = CONF.trove_dns_support
        LOG.debug("trove dns support = %s", dns_support)

        if dns_support:
            LOG.debug("Creating dns entry for instance: %(id)s",
                      {'id': self.id})
            dns_client = create_dns_client(self.context)

            def get_server():
                c_id = self.db_info.compute_instance_id
                return self.nova_client.servers.get(c_id)

            def ip_is_available(server):
                LOG.debug("Polling for ip addresses: $%s ", server.addresses)
                if server.addresses != {}:
                    return True
                elif (server.addresses == {} and
                      server.status != InstanceStatus.ERROR):
                    return False
                elif (server.addresses == {} and
                      server.status == InstanceStatus.ERROR):
                    LOG.error("Failed to create DNS entry for instance "
                              "%(instance)s. Server status was "
                              "%(status)s).",
                              {'instance': self.id, 'status': server.status})
                    raise TroveError(status=server.status)

            utils.poll_until(get_server, ip_is_available,
                             sleep_time=1, time_out=CONF.dns_time_out)
            load_simple_instance_addresses(self.context, self.db_info)
            LOG.debug("Creating dns entry...")
            ip = self.dns_ip_address
            if not ip:
                raise TroveError(_("Failed to create DNS entry for instance "
                                   "%s. No IP available.") % self.id)
            dns_client.create_instance_entry(self.id, ip)
            LOG.debug("Successfully created DNS entry for instance: %s",
                      self.id)
        else:
            LOG.debug("DNS not enabled for instance: %(id)s",
                      {'id': self.id})

    def _create_secgroup(self, datastore_manager, allowed_cidrs,
                         is_public=False, network_id=None):
        name = "%s-%s" % (CONF.trove_security_group_name_prefix, self.id)

        try:
            sg_id = neutron.create_security_group(
                self.neutron_client, name, self.id
            )

            if not allowed_cidrs:
                allowed_cidrs = default_rule_cidrs(
                    self.neutron_client, is_public, network_id)
            tcp_ports, udp_ports = secgroup_ports(datastore_manager,
                                                  self.cluster_id)

            neutron.create_security_group_rule(
                self.neutron_client, sg_id, 'tcp', tcp_ports, allowed_cidrs
            )
            neutron.create_security_group_rule(
                self.neutron_client, sg_id, 'udp', udp_ports, allowed_cidrs
            )
        except Exception:
            message = ("Failed to create security group for instance %s"
                       % self.id)
            LOG.exception(message)
            self.update_db(
                task_status=inst_models.InstanceTasks.BUILDING_ERROR_SEC_GROUP
            )
            raise TroveError(message=message)

        return sg_id


class BuiltInstanceTasks(Instance, NotifyMixin, ConfigurationMixin):
    """
    BuiltInstanceTasks contains the tasks related an instance that already
    associated with a compute server.
    """

    def is_service_healthy(self):
        """Wait for the db service up and running.

        This method is supposed to be called with poll_until against an
        existing db instance.
        """
        service = InstanceServiceStatus.find_by(instance_id=self.id)
        status = service.get_status()

        if service.is_uptodate():
            if status in [srvstatus.ServiceStatuses.HEALTHY]:
                return True
            elif status in [
                srvstatus.ServiceStatuses.FAILED,
                srvstatus.ServiceStatuses.UNKNOWN,
                srvstatus.ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT
            ]:
                raise TroveError('Database service error, status: %s' % status)

        return False

    def resize_volume(self, new_size):
        LOG.info("Resizing volume for instance %(instance_id)s from "
                 "%(old_size)s GB to %(new_size)s GB.",
                 {'instance_id': self.id, 'old_size': self.volume_size,
                  'new_size': new_size})
        action = ResizeVolumeAction(self, self.volume_size, new_size)
        action.execute()
        LOG.info("Resized volume for instance %s successfully.", self.id)

    def resize_flavor(self, old_flavor, new_flavor):
        LOG.info("Resizing instance %(instance_id)s from flavor "
                 "%(old_flavor)s to %(new_flavor)s.",
                 {'instance_id': self.id, 'old_flavor': old_flavor['id'],
                  'new_flavor': new_flavor['id']})
        action = ResizeAction(self, old_flavor, new_flavor)
        action.execute()
        LOG.info("Resized instance %s successfully.", self.id)

    def migrate(self, host):
        LOG.info("Initiating migration to host %s.", host)
        action = MigrateAction(self, host)
        action.execute()

    def rebuild(self, image_id):
        LOG.info(f"Rebuilding instance {self.id}, new image {image_id}")
        action = RebuildAction(self, image_id)
        action.execute()

    def repair_server(self, recreate=False):
        """Bring back a quiet standalone instance on its data volume: its
        server, in ERROR, rebuilt by Nova on the image of its datastore
        version; or, its server gone, a new one on the data volume and the
        ports it had. Either way the guest starts on a new root disk and
        is told to rebuild (the instance repair, ``instance_repair``).
        """
        LOG.info("Repairing instance %s: %s", self.id,
                 'a new server' if recreate else 'its server rebuilt')
        if recreate:
            action_class = RecreateServerAction
        else:
            action_class = RepairRebuildAction
        action_class(self, self.repair_image_id()).execute()

    def repair_image_id(self):
        """The image of the datastore version, by id or by tags."""
        ds_version = self.datastore_version
        if ds_version.image_id:
            return ds_version.image_id
        return common_glance.get_image_id(
            create_glance_client(self.context), ds_version.image_id,
            ds_version.image_tags)

    def create_backup(self, backup_info):
        LOG.info("Initiating backup for instance %s, backup_info: %s", self.id,
                 backup_info)
        storage_driver = backup_info.get('storage_driver', 'swift')
        if storage_driver in ["cinder"]:
            SnapshotTasks(self, backup_info)._create_snapshot()
        else:
            if storage_driver == 'swift':
                swift = clients.swift_client(self.context)
                backup_info['swift_url'] = swift.url
            self.guest.create_backup(backup_info)

    def backup_required_for_replication(self):
        LOG.debug("Check if replication backup is required for instance %s.",
                  self.id)
        return self.guest.backup_required_for_replication()

    def get_replication_snapshot(self, snapshot_info, flavor):
        def _get_replication_snapshot():
            LOG.info("Getting replication snapshot for instance %s.", self.id)
            try:
                rep_source_config = self._render_replica_source_config(flavor)
                result = self.guest.get_replication_snapshot(
                    snapshot_info, rep_source_config.config_contents)

                LOG.info("Finnished getting replication snapshot for "
                         "instance %s", self.id)
                return result
            except Exception as err:
                LOG.error("Failed to get replication snapshot from %s, "
                          "error: %s", self.id, str(err))
                raise

        return run_with_quotas(self.context.project_id, {'backups': 1},
                               _get_replication_snapshot)

    def detach_replica(self, master, for_failover=False):
        LOG.info("Detaching replica %s from %s", self.id, master.id)
        try:
            self.guest.detach_replica(for_failover)
            self.update_db(slave_of_id=None)
            self.slave_list = None
            LOG.info('Replica %s detached', self.id)
        except (GuestError, GuestTimeout):
            LOG.error("Failed to detach replica %s from %s", self.id,
                      master.id)
            raise
        finally:
            if not for_failover:
                self.reset_task_status()

    def attach_replica(self, master, restart=False):
        LOG.info("Attaching replica %s to primary %s", self.id, master.id)
        try:
            replica_info = master.guest.get_replica_context()
            flavor = self.nova_client.flavors.get(self.flavor_id)
            slave_config = self._render_replica_config(flavor).config_contents
            self.guest.attach_replica(replica_info, slave_config,
                                      restart=restart)
            self.update_db(slave_of_id=master.id)
            self.slave_list = None
        except (GuestError, GuestTimeout):
            LOG.exception("Failed to attach replica %s.", self.id)
            raise

    def make_read_only(self, read_only):
        LOG.debug("Calling make_read_only on %s", self.id)
        self.guest.make_read_only(read_only)

    def get_public_ip(self):
        """Get public IP (IP, ID) for the trove instance."""
        for item in self.get_visible_ip_addresses():
            if item['type'] == 'public':
                fips = self.neutron_client.list_floatingips(
                    floating_ip_address=item['address'])['floatingips']
                if fips:
                    fip_id = fips[0]['id']
                    return item['address'], fip_id

        return None, None

    def enable_as_master(self):
        LOG.info("Enable %s as master", self.id)

        flavor = self.nova_client.flavors.get(self.flavor_id)
        replica_source_config = self._render_replica_source_config(flavor)
        self.update_db(slave_of_id=None)
        self.slave_list = None

        self.guest.enable_as_master(replica_source_config.config_contents)

    def get_last_txn(self):
        LOG.info("Getting master UUID and last txn for replica %s", self.id)
        return self.guest.get_last_txn()

    def get_latest_txn_id(self):
        LOG.info("Getting latest txn id on %s", self.id)
        return self.guest.get_latest_txn_id()

    def wait_for_txn(self, txn):
        LOG.info("Waiting for txn sync on %s, txn: %s", self.id, txn)
        if txn:
            self.guest.wait_for_txn(txn)

    def cleanup_source_on_replica_detach(self, replica_info):
        LOG.debug("Calling cleanup_source_on_replica_detach on %s", self.id)
        self.guest.cleanup_source_on_replica_detach(replica_info)

    def demote_replication_master(self):
        LOG.info("Demoting old replication master %s", self.id)
        self.guest.demote_replication_master()

    def reboot(self):
        try:
            LOG.debug("Stopping database on instance %s.", self.id)
            try:
                self.guest.stop_db()
            except (exception.GuestError, exception.GuestTimeout) as e:
                # Acceptable to be here if db was already in crashed state
                # Also we check guest state before issuing reboot
                LOG.warning(str(e))

            LOG.info("Rebooting instance %s.", self.id)
            self.server.reboot()

            def update_server_info():
                self.refresh_compute_server_info()
                return self.server_status_matches(['ACTIVE'])

            utils.poll_until(update_server_info, sleep_time=3,
                             time_out=CONF.reboot_time_out, initial_delay=5)

            LOG.info("Starting database on instance %s.", self.id)
            self.guest.restart()

            # Wait for database service up and running
            utils.poll_until(self.is_service_healthy,
                             time_out=CONF.report_interval * 2)

            LOG.info("Rebooted instance %s successfully.", self.id)
        except Exception as e:
            LOG.error("Failed to reboot instance %(id)s: %(e)s",
                      {'id': self.id, 'e': str(e)})
        finally:
            self.reset_task_status()

    def restart(self):
        LOG.info("Initiating datastore restart on instance %s.", self.id)
        try:
            self.guest.restart()
        except GuestTimeout:
            LOG.error("Timed out restarting datastore on instance %s.",
                      self.id)
            self._refresh_datastore_status()
            if (self.datastore_status.status ==
                    srvstatus.ServiceStatuses.RESTARTING):
                self.datastore_status.set_status(
                    srvstatus.ServiceStatuses.FAILED_TIMEOUT_GUESTAGENT)
                self.datastore_status.save()
            raise
        except GuestError:
            LOG.error("Failed to initiate datastore restart on instance "
                      "%s.", self.id)
        finally:
            self.reset_task_status()

    def guest_log_list(self):
        LOG.info("Retrieving guest log list for instance %s.", self.id)
        try:
            return self.guest.guest_log_list()
        except GuestError:
            LOG.error("Failed to retrieve guest log list for instance "
                      "%s.", self.id)
        finally:
            self.reset_task_status()

    def guest_log_action(self, log_name, enable, disable, publish, discard):
        LOG.info("Processing guest log for instance %s.", self.id)
        try:
            return self.guest.guest_log_action(log_name, enable, disable,
                                               publish, discard)
        except GuestError:
            LOG.error("Failed to process guest log for instance %s.",
                      self.id)
        finally:
            self.reset_task_status()

    def refresh_compute_server_info(self):
        """Refreshes the compute server field."""
        server = self.nova_client.servers.get(self.server.id)
        self.server = server

    def _refresh_datastore_status(self):
        """
        Gets the latest instance service status from datastore and updates
        the reference on this BuiltInstanceTask reference
        """
        self.datastore_status = InstanceServiceStatus.find_by(
            instance_id=self.id)

    def set_datastore_status_to_paused(self):
        """
        Updates the InstanceServiceStatus for this BuiltInstance to PAUSED.
        This does not change the reference for this BuiltInstanceTask
        """
        datastore_status = InstanceServiceStatus.find_by(instance_id=self.id)
        datastore_status.status = srvstatus.ServiceStatuses.PAUSED
        datastore_status.save()

    def upgrade(self, datastore_version):
        LOG.info("Upgrading instance %s to new datastore version %s",
                 self.id, datastore_version)

        self.set_service_status(srvstatus.ServiceStatuses.UPGRADING)

        try:
            upgrade_info = self.guest.pre_upgrade()
            upgrade_info = upgrade_info if upgrade_info else {}
            upgrade_info.update({
                'datastore_version': datastore_version.version})
            self.guest.upgrade(upgrade_info)

            # Wait for db instance healthy
            LOG.info('Waiting for instance %s to be healthy after upgrading',
                     self.id)
            utils.poll_until(self.is_service_healthy, time_out=600,
                             sleep_time=5)

            self.reset_task_status()
            LOG.info("Finished upgrading instance %s to new datastore "
                     "version %s", self.id, datastore_version)
        except Exception as e:
            LOG.error('Failed to upgrade instance %s, error: %s', self.id, e)
            self.update_db(
                task_status=inst_models.InstanceTasks.BUILDING_ERROR_SERVER)
            # The fault says what failed, and the error notification goes
            # out in place of the end one (the caller's EndNotification).
            inst_models.save_instance_fault(
                self.id, 'Upgrade to %s failed: %s' % (
                    datastore_version.name, e), traceback.format_exc())
            raise

    def _fix_device_path(self, device):
        """Get correct device path.

        Some cinder drivers appear to return "vdb" instead of "/dev/vdb".
        """
        if device.startswith("/dev"):
            return device
        else:
            return "/dev/%s" % device

    def update_access(self, access):
        LOG.info(f"Updating access for instance {self.id}, access {access}")

        current_access = self.access or {}
        is_public = current_access.get('is_public', False)
        allowed_cidrs = current_access.get('allowed_cidrs', [])

        new_is_public = access.get('is_public', is_public)
        new_allowed_cidrs = access.get('allowed_cidrs', allowed_cidrs)

        ports = self.neutron_client.list_ports(
            name='trove-%s' % self.id)['ports']

        if is_public != new_is_public:
            for port in ports:
                if port['network_id'] not in CONF.management_networks:
                    LOG.debug(f"Updating port {port['id']}, is_public: "
                              f"{new_is_public}")
                    neutron.ensure_port_access(self.neutron_client, port['id'],
                                               new_is_public, self.tenant_id)

        if CONF.trove_security_groups_support:
            # An instance on the default rules whose is_public changes gets
            # them again: with trove_security_group_rule_cidr_v6_public_only
            # they depend on it.
            rule_cidrs = new_allowed_cidrs
            renew_defaults = (
                not allowed_cidrs and not new_allowed_cidrs and
                is_public != new_is_public and
                CONF.trove_security_group_rule_cidr_v6_public_only)
            if renew_defaults:
                user_network_id = next(
                    (port['network_id'] for port in ports
                     if port['network_id'] not in CONF.management_networks),
                    None)
                rule_cidrs = default_rule_cidrs(
                    self.neutron_client, new_is_public, user_network_id)
            if allowed_cidrs != new_allowed_cidrs or renew_defaults:
                name = f"{CONF.trove_security_group_name_prefix}-{self.id}"
                sgs = self.neutron_client.list_security_groups(
                    name=name)['security_groups']

                LOG.debug(f"Updating security group rules for instance "
                          f"{self.id}")
                for sg in sgs:
                    neutron.clear_ingress_security_group_rules(
                        self.neutron_client,
                        sg['id'])

                    if rule_cidrs:
                        tcp_ports, udp_ports = secgroup_ports(
                            self.datastore_version.manager, self.cluster_id)

                        neutron.create_security_group_rule(
                            self.neutron_client, sg['id'], 'tcp', tcp_ports,
                            rule_cidrs)
                        neutron.create_security_group_rule(
                            self.neutron_client, sg['id'], 'udp', udp_ports,
                            rule_cidrs)
        else:
            LOG.warning('Security group not supported.')

        LOG.info(f"Finished to update access for instance {self.id}")
        self.update_db(
            task_status=InstanceTasks.NONE,
            access={'is_public': new_is_public,
                    'allowed_cidrs': new_allowed_cidrs}
        )


class BackupTasks(object):

    @classmethod
    def _parse_manifest(cls, manifest):
        # manifest is in the format 'container/prefix'
        # where prefix can be 'path' or 'lots/of/paths'
        try:
            container_index = manifest.index('/')
            prefix_index = container_index + 1
        except ValueError:
            return None, None
        container = manifest[:container_index]
        prefix = manifest[prefix_index:]
        return container, prefix

    @classmethod
    def delete_files_from_swift(cls, context, container, filename):
        container = container or CONF.backup_swift_container
        client = clients.create_swift_client(context)
        obj = client.head_object(container, filename)
        if 'x-static-large-object' in obj:
            # Static large object
            LOG.debug("Deleting large object file: %(cont)s/%(filename)s",
                      {'cont': container, 'filename': filename})
            client.delete_object(container, filename,
                                 query_string='multipart-manifest=delete')
        else:
            # Single object
            LOG.debug("Deleting object file: %(cont)s/%(filename)s",
                      {'cont': container, 'filename': filename})
            client.delete_object(container, filename)

    @classmethod
    def delete_snapshot_from_cinder(cls, context, snapshot_id):
        client = clients.create_cinder_client(context)
        try:
            client.volume_snapshots.delete(snapshot_id)
        except Exception as e:
            LOG.error(e)

    @classmethod
    def delete_backup(cls, context, backup_id):
        """Delete backup from swift."""

        def _delete(backup):
            backup.deleted = True
            backup.deleted_at = timeutils.utcnow()
            # Set datastore_version_id to None to remove dependency.
            backup.datastore_version_id = None
            backup.save()

        LOG.info("Deleting backup %s.", backup_id)
        backup = Backup.get_by_id(context, backup_id)
        try:
            filename = backup.filename
            # Do not remove the object if the backup was restored from remote
            # location.
            if filename and backup.state != BackupState.RESTORED:
                if backup.storage_driver in ["cinder"]:
                    backup_id = backup.location.split("/")[-1]
                    BackupTasks.delete_snapshot_from_cinder(context, backup_id)
                else:
                    BackupTasks.delete_files_from_swift(context,
                                                        backup.container_name,
                                                        filename)
        except Exception as e:
            LOG.exception("Error occurred when deleting. "
                          "Details: %s", e)
            backup.state = BackupState.DELETE_FAILED
            backup.save()
            raise TroveError(_("Failed to delete object for backup "
                               "%s.") % backup_id)
        finally:
            _delete(backup)
        LOG.info("Deleted backup %s successfully.", backup_id)


class SnapshotTasks(object):
    """Performs volume snapshot action"""

    def __init__(self, instance, backup_info):
        self.backup_id = backup_info.get('id')
        self.instance = instance
        self.cinder = self.instance.volume_client
        self.snapshot_id = None
        self.snapshot_info = backup_info
        self.backup_type = backup_info.get(
            'backup_type', constants.BACKUP_TYPE_FULL)
        self.ds_version = instance.ds_version

        self.description = backup_info.get('description')
        self.metadata = {
            'backup_id': self.backup_id,
            'backup_type': self.backup_type,
            'datastore': self.ds_version.manager,
            'datastore_version': self.ds_version.version,
            'instance_id': self.instance.id,
            'tenant_id': self.instance.tenant_id,
        }
        self.name = "trove-%s-backup" % self.backup_id

    def _wait_snapshot_available(self):
        snap = self.cinder.volume_snapshots.get(self.snapshot_id)
        return snap.status == "available"

    def _create_snapshot(self):
        backup_state = {
            'backup_id': self.backup_id,
            'size': 0.0,
            'state': BackupState.BUILDING,
            'backup_type': self.backup_type
        }
        conductor = conductor_api.API(self.instance.context)

        conductor.update_backup(self.instance.id,
                                sent=otimeutils.utcnow_ts(microsecond=True),
                                **backup_state)
        try:
            bak = self.instance.guest.pre_create_backup()
            # !IMPORTANT update backup_info to pass guestagent
            self.snapshot_info.update({'backup_info': bak})

            snap = self.cinder.volume_snapshots.create(
                self.instance.volume_id,
                force=True, name=self.name,
                description=self.description, metadata=self.metadata)

            self.snapshot_id = snap.id

            utils.poll_until(self._wait_snapshot_available,
                             sleep_time=2,
                             time_out=CONF.volume_time_out)

            backup_state.update({
                'checksum': None,
                'location': "cinder://%s" % self.snapshot_id,
                'size': snap.size,
                'state': BackupState.COMPLETED,
                'success': True,
            })
            self.instance.guest.post_create_backup()
            LOG.info("Completed backup %s.", self.backup_id)
        except GuestError as err:
            LOG.error("Failed to create backup %s: %s", self.backup_id, err)
            backup_state.update({
                'success': False,
                'state': BackupState.FAILED,
            })
        except Exception as e:
            LOG.error("Failed to create backup %s: %s", self.backup_id, e)
            backup_state.update({
                'success': False,
                'state': BackupState.FAILED,
            })
            self.instance.guest.post_create_backup()
        finally:
            conductor.update_backup(
                self.instance.id,
                sent=otimeutils.utcnow_ts(microsecond=True),
                **backup_state)


class ModuleTasks(object):

    @classmethod
    def reapply_module(cls, context, module_id, md5, include_clustered,
                       batch_size, batch_delay, force):
        """Reapply module."""
        LOG.info("Reapplying module %s.", module_id)

        batch_size = batch_size or CONF.module_reapply_max_batch_size
        batch_delay = batch_delay or CONF.module_reapply_min_batch_delay
        # Don't let non-admin bypass the safeguards
        if not context.is_admin:
            batch_size = min(batch_size, CONF.module_reapply_max_batch_size)
            batch_delay = max(batch_delay, CONF.module_reapply_min_batch_delay)
        modules = module_models.Modules.load_by_ids(context, [module_id])
        current_md5 = modules[0].md5
        LOG.debug("MD5: %(md5)s  Force: %(f)s.", {'md5': md5, 'f': force})

        # Process all the instances
        instance_modules = module_models.InstanceModules.load_all(
            context, module_id=module_id, md5=md5)
        total_count = instance_modules.count()
        reapply_count = 0
        skipped_count = 0
        if instance_modules:
            module_list = module_views.convert_modules_to_list(modules)
            for instance_module in instance_modules:
                instance_id = instance_module.instance_id
                if (instance_module.md5 != current_md5 or force) and (
                        not md5 or md5 == instance_module.md5):
                    instance = BuiltInstanceTasks.load(context, instance_id,
                                                       needs_server=False)
                    if instance and (
                            include_clustered or not instance.cluster_id):
                        try:
                            module_models.Modules.validate(
                                modules, instance.datastore.id,
                                instance.datastore_version.id)
                            client = create_guest_client(context, instance_id)
                            client.module_apply(module_list)
                            Instance.add_instance_modules(
                                context, instance_id, modules)
                            reapply_count += 1
                        except exception.ModuleInvalid as ex:
                            LOG.info("Skipping: %s", ex)
                            skipped_count += 1

                        # Sleep if we've fired off too many in a row.
                        if (batch_size and
                                not reapply_count % batch_size and
                                (reapply_count + skipped_count) < total_count):
                            LOG.debug("Applied module to %(cnt)d of %(total)d "
                                      "instances - sleeping for %(batch)ds",
                                      {'cnt': reapply_count,
                                       'total': total_count,
                                       'batch': batch_delay})
                            time.sleep(batch_delay)
                    else:
                        LOG.debug("Instance '%s' not found or doesn't match "
                                  "criteria, skipping reapply.", instance_id)
                        skipped_count += 1
                else:
                    LOG.debug("Instance '%s' does not match "
                              "criteria, skipping reapply.", instance_id)
                    skipped_count += 1
        LOG.info("Reapplied module to %(num)d instances "
                 "(skipped %(skip)d).",
                 {'num': reapply_count, 'skip': skipped_count})


class VolumeUnmountActionBase(object):
    def get_mount_point(self):
        mount_point = CONF.get(
            self.instance.datastore_version.manager).mount_point
        return mount_point

    def get_device_path(self):
        return self.instance.device_path

    @try_recover
    def _unmount_volume(self):
        LOG.debug("Unmounting the volume on instance %(id)s", {
            'id': self.instance.id})
        mount_point = self.get_mount_point()
        device_path = self.get_device_path()
        self.instance.guest.unmount_volume(device_path=device_path,
                                           mount_point=mount_point)
        LOG.debug("Successfully unmounted the volume %(vol_id)s for "
                  "instance %(id)s", {'vol_id': self.instance.volume_id,
                                      'id': self.instance.id})


class DeviceNotGrown(exception.TroveError):
    """The guest still sees its volume at the size it had."""


class ResizeVolumeFailed(exception.TroveError):
    """A resize that failed, with the fault it left as its message.

    The error notification of the task saves its message as the
    instance's fault too (persist_instance_fault); raised in place of the
    step's own error, it says the same as the fault this action saved.
    """


class ResizeVolumeAction(VolumeUnmountActionBase):
    """Performs volume resize action."""

    # Every fault this action leaves starts with this, so a later resize
    # that succeeds clears its own fault and no other.
    FAULT_PREFIX = 'Volume resize'
    # A filesystem that fills its device still loses some of it to its own
    # metadata (journal, inode tables), a few percent at most.
    FS_MIN_FRACTION = 0.9

    def __init__(self, instance, old_size, new_size):
        self.instance = instance
        self.old_size = int(old_size)
        self.new_size = int(new_size)
        self.device_size = None
        self.fault_message = None

    def _fail(self, orig_func):
        LOG.error("%(func)s encountered an error when "
                  "attempting to resize the volume for "
                  "instance %(id)s. Setting service "
                  "status to failed.", {'func': orig_func.__name__,
                                        'id': self.instance.id})
        service = InstanceServiceStatus.find_by(instance_id=self.instance.id)
        service.set_status(srvstatus.ServiceStatuses.FAILED)
        service.save()
        # The next heartbeat sets the status back from the database's
        # health, so the fault is what keeps the failure visible.
        if orig_func.__name__ == '_verify_extend':
            message = (f"{self.FAULT_PREFIX} to {self.new_size}G failed: "
                       f"the volume did not finish extending")
        elif isinstance(sys.exc_info()[1], DeviceNotGrown):
            # Some hypervisors show a running guest the new size only after
            # its server is stopped and started; a retry before is no use.
            message = (f"{self.FAULT_PREFIX} to {self.new_size}G failed: "
                       f"the instance still sees the volume at its old "
                       f"size; resize to {self.new_size}G again once it "
                       f"sees the new one")
        else:
            message = (f"{self.FAULT_PREFIX} to {self.new_size}G failed: "
                       f"the filesystem was not grown; resize to "
                       f"{self.new_size}G again to retry")
        inst_models.save_instance_fault(self.instance.id, message,
                                        traceback.format_exc())
        self.fault_message = message

    def _clear_fault(self):
        fault = self.instance.fault
        if fault and fault.message.startswith(self.FAULT_PREFIX):
            self.instance.set_instance_fault_deleted()

    def _recover_restart(self, orig_func):
        LOG.exception("%(func)s encountered an error when attempting to "
                      "resize the volume for instance %(id)s. Trying to "
                      "recover by restarting the "
                      "guest.", {'func': orig_func.__name__,
                                 'id': self.instance.id})
        self.instance.restart()

    def _recover_mount_restart(self, orig_func):
        LOG.exception("%(func)s encountered an error when attempting to "
                      "resize the volume for instance %(id)s. Trying to "
                      "recover by mounting the volume and then restarting "
                      "the guest.", {'func': orig_func.__name__,
                                     'id': self.instance.id})
        self._mount_volume()
        self.instance.restart()

    def _recover_full(self, orig_func):
        LOG.error("%(func)s encountered an error when attempting to "
                  "resize the volume for instance %(id)s. Trying to "
                  "recover by attaching and"
                  " mounting the volume and then restarting the "
                  "guest.", {'func': orig_func.__name__,
                             'id': self.instance.id})
        self._attach_volume()
        self._mount_volume()
        self.instance.restart()

    def _stop_db(self):
        LOG.debug("Instance %s calling stop_db.", self.instance.id)
        self.instance.guest.stop_db()

    @try_recover
    def _detach_volume(self):
        LOG.debug("Detach volume %(vol_id)s from instance %(id)s", {
            'vol_id': self.instance.volume_id,
            'id': self.instance.id})
        self.instance.nova_client.volumes.delete_server_volume(
            self.instance.server.id, self.instance.volume_id)

        def volume_available():
            volume = self.instance.volume_client.volumes.get(
                self.instance.volume_id)
            return volume.status == 'available'

        utils.poll_until(volume_available,
                         sleep_time=2,
                         time_out=CONF.volume_time_out)

        LOG.debug("Successfully detached volume %(vol_id)s from instance "
                  "%(id)s", {'vol_id': self.instance.volume_id,
                             'id': self.instance.id})

    @try_recover
    def _attach_volume(self):
        device_path = self.get_device_path()
        LOG.debug("Attach volume %(vol_id)s to instance %(id)s at "
                  "%(dev)s", {'vol_id': self.instance.volume_id,
                              'id': self.instance.id, 'dev': device_path})
        self.instance.nova_client.volumes.create_server_volume(
            self.instance.server.id, self.instance.volume_id, device_path)

        def volume_in_use():
            volume = self.instance.volume_client.volumes.get(
                self.instance.volume_id)
            return volume.status == 'in-use'

        utils.poll_until(volume_in_use,
                         sleep_time=2,
                         time_out=CONF.volume_time_out)

        LOG.debug("Successfully attached volume %(vol_id)s to instance "
                  "%(id)s", {'vol_id': self.instance.volume_id,
                             'id': self.instance.id})

    @try_recover
    def _resize_fs(self, online=False):
        LOG.info(f"Resizing the filesystem for instance {self.instance.id}, "
                 f"online: {online}")
        mount_point = self.get_mount_point()
        device_path = self.get_device_path()
        answer = self.instance.guest.resize_fs(device_path=device_path,
                                               mount_point=mount_point,
                                               online=online)
        if isinstance(answer, dict):
            self.device_size = answer.get('device_size')
        LOG.debug(f"Successfully resized volume {self.instance.volume_id} "
                  f"filesystem for instance {self.instance.id}")

    @try_recover
    def _verify_fs(self):
        """Fail unless the guest sees the device at its new size and the
        filesystem fills it; Cinder's size alone says neither.
        """
        expected = self.new_size * units.Gi
        if self.device_size is not None and self.device_size < expected:
            raise DeviceNotGrown(
                f"The instance sees a device of {self.device_size} bytes, "
                f"the volume is {self.new_size}G")
        stats = self.instance.guest.get_volume_info()
        fs_size = stats['total_blocks'] * stats['block_size']
        device_size = self.device_size or expected
        LOG.info(f"Instance {self.instance.id} has a filesystem of "
                 f"{fs_size} bytes on a device of {device_size} bytes")
        if fs_size < device_size * self.FS_MIN_FRACTION:
            raise exception.TroveError(
                f"The filesystem is {fs_size} bytes on a device of "
                f"{device_size} bytes")

    @try_recover
    def _mount_volume(self):
        LOG.debug("Mount the volume on instance %(id)s", {
            'id': self.instance.id})
        mount_point = self.get_mount_point()
        device_path = self.get_device_path()
        self.instance.guest.mount_volume(device_path=device_path,
                                         mount_point=mount_point)
        LOG.debug("Successfully mounted the volume %(vol_id)s on instance "
                  "%(id)s", {'vol_id': self.instance.volume_id,
                             'id': self.instance.id})

    @try_recover
    def _extend(self):
        LOG.info(f"Calling Cinder to extend volume {self.instance.volume_id} "
                 f"for instance {self.instance.id} to size {self.new_size}")
        self.instance.volume_client.volumes.extend(self.instance.volume_id,
                                                   self.new_size)
        LOG.debug("Successfully extended the volume %(vol_id)s for instance "
                  "%(id)s", {'vol_id': self.instance.volume_id,
                             'id': self.instance.id})

    def _verify_extend(self):
        try:
            volume = self.instance.volume_client.volumes.get(
                self.instance.volume_id)
            if not volume:
                msg = f'Failed to get volume {self.instance.volume_id}'
                raise exception.TroveError(msg)

            def volume_is_new_size():
                volume = self.instance.volume_client.volumes.get(
                    self.instance.volume_id)
                LOG.debug(f'Waiting for volume available, '
                          f'id: {volume.id}, status: {volume.status}, '
                          f'size: {volume.size}')
                return (volume.size == self.new_size and
                        volume.status in ['available', 'in-use'])

            utils.poll_until(volume_is_new_size,
                             initial_delay=5,
                             sleep_time=5,
                             time_out=CONF.volume_time_out)

            self.instance.update_db(volume_size=self.new_size)
        except PollTimeOut:
            LOG.error("Timeout trying to extend the volume %(vol_id)s "
                      "for instance %(id)s",
                      {'vol_id': self.instance.volume_id,
                       'id': self.instance.id})
            volume = self.instance.volume_client.volumes.get(
                self.instance.volume_id)
            if volume.status == 'extending':
                self._fail(self._verify_extend)
            elif volume.size != self.new_size:
                self.instance.update_db(volume_size=volume.size)
                if not CONF.online_volume_resize:
                    self._recover_full(self._verify_extend)
            raise
        except Exception as e:
            LOG.error("Error encountered trying to verify extend for "
                      "the volume %(vol_id)s for instance %(id)s, "
                      "error: %(error)s",
                      {'vol_id': self.instance.volume_id,
                       'id': self.instance.id,
                       'error': str(e)})
            if not CONF.online_volume_resize:
                self._recover_full(self._verify_extend)
            raise

    def _resize_active_volume(self):
        # A resize to the size the volume already has only grows the
        # filesystem: the retry after a resize whose filesystem step failed.
        extend = self.new_size > self.old_size
        if CONF.online_volume_resize:
            if extend:
                try:
                    self._extend()
                except Exception as e:
                    LOG.error(f'Failed to extend volume, error: {str(e)}')

                self._verify_extend()
            self._resize_fs(recover_func=self._fail, online=True)
            self._verify_fs(recover_func=self._fail)
            self._clear_fault()
            return

        self._stop_db()
        if not extend:
            self._unmount_volume(recover_func=self._recover_restart)
            self._resize_fs(recover_func=self._fail, online=False)
            self._mount_volume(recover_func=self._fail)
            self.instance.restart()
            self._verify_fs(recover_func=self._fail)
            self._clear_fault()
            return

        self._unmount_volume(recover_func=self._recover_restart)
        self._detach_volume(recover_func=self._recover_mount_restart)
        self._extend(recover_func=self._recover_full)
        self._verify_extend()
        # if anything fails after this point, recovery is futile
        self._attach_volume(recover_func=self._fail)
        self._resize_fs(recover_func=self._fail, online=False)
        self._mount_volume(recover_func=self._fail)
        self.instance.restart()
        self._verify_fs(recover_func=self._fail)
        self._clear_fault()

    def execute(self):
        LOG.debug("Resizing instance %(id)s volume for server "
                  "%(server_id)s from %(old_volume_size)s to "
                  "%(new_size)r GB", {'id': self.instance.id,
                                      'server_id': self.instance.server.id,
                                      'old_volume_size': self.old_size,
                                      'new_size': self.new_size})

        if self.instance.server.status in [InstanceStatus.ACTIVE,
                                           InstanceStatus.HEALTHY]:
            try:
                self._resize_active_volume()
            except Exception as e:
                if self.fault_message:
                    raise ResizeVolumeFailed(self.fault_message) from e
                raise
            finally:
                self.instance.reset_task_status()

        else:
            self.instance.reset_task_status()
            msg = (
                "Failed to resize instance %(id)s volume for server "
                "%(server_id)s. The instance must be in state %(state)s "
                "not %(inst_state)s." %
                {
                    'id': self.instance.id,
                    'server_id': self.instance.server.id,
                    'state': [InstanceStatus.ACTIVE, InstanceStatus.HEALTHY],
                    'inst_state': self.instance.server.status
                }
            )
            raise TroveError(msg)


class ResizeActionBase(object):
    """Base class for executing a resize action."""

    def __init__(self, instance):
        """
        Creates a new resize action for a given instance
        :param instance: reference to existing instance that will be resized
        :type instance: trove.taskmanager.models.BuiltInstanceTasks
        """
        self.instance = instance
        self.wait_status = ['VERIFY_RESIZE']
        self.ignore_stop_error = False
        # What the action is called in its log lines.
        self.action_name = 'resize'

    def _assert_guest_is_ok(self):
        # The guest will never set the status to PAUSED.
        self.instance.set_datastore_status_to_paused()
        # Now we wait until it sets it to anything at all,
        # so we know it's alive.
        utils.poll_until(
            self._guest_is_awake,
            sleep_time=3,
            time_out=CONF.resize_time_out)

    def _assert_nova_status_is_ok(self):
        # Make sure Nova thinks things went well.
        if not self.instance.server_status_matches(["VERIFY_RESIZE"]):
            msg = "Migration failed! status=%(act_status)s and " \
                  "not %(exp_status)s" % {
                      "act_status": self.instance.server.status,
                      "exp_status": 'VERIFY_RESIZE'}
            raise TroveError(msg)

    def _assert_nova_action_was_successful(self):
        pass

    def _assert_datastore_is_ok(self):
        LOG.info(f"Re-config database for instance {self.instance.id} after "
                 f"resize")
        self._start_datastore()

    def _assert_processes_are_ok(self):
        """Checks the procs; if anything is wrong, reverts the operation."""
        # Tell the guest to turn back on, and make sure it can start.
        LOG.info(f"Waiting for database status changed after resizing "
                 f"{self.instance.id}")
        self._assert_guest_is_ok()
        self._assert_datastore_is_ok()

    def _confirm_nova_action(self):
        LOG.debug("Instance %s calling Compute confirm resize...",
                  self.instance.id)
        self.instance.refresh_compute_server_info()
        if self.instance.server_status_matches(["VERIFY_RESIZE"]):
            self.instance.server.confirm_resize()

    def _refresh_datastore_status(self):
        """Reads the datastore status, which the guest reports through
        Trove's own database; polled every few seconds while the action
        waits for the guest. A moment without that database (its address
        not resolved, the connection lost) says nothing about the guest:
        the poll goes on, and only its timeout ends the wait.
        """
        try:
            self.instance._refresh_datastore_status()
        except db_exception.DBConnectionError as e:
            LOG.warning("Could not read the datastore status of instance "
                        "%s, trying again: %s", self.instance.id, e)
            return False
        return True

    def _datastore_is_online(self):
        return (self._refresh_datastore_status() and
                self.instance.is_datastore_running)

    def _datastore_is_offline(self):
        return (self._refresh_datastore_status() and
                self.instance.datastore_status_matches(
                    srvstatus.ServiceStatuses.SHUTDOWN))

    def _revert_nova_action(self):
        LOG.debug("Instance %s calling Compute revert resize...",
                  self.instance.id)
        self.instance.server.revert_resize()

    def _record_action_success(self):
        pass

    def execute(self):
        """Initiates the action."""
        try:
            LOG.info(f"Stopping database service for {self.instance.id}")
            self.instance.guest.stop_db(do_not_start_on_reboot=True)
        except Exception as e:
            if self.ignore_stop_error:
                LOG.warning(f"Failed to stop db {self.instance.id}, error: "
                            f"{str(e)}")
            else:
                raise

        try:
            self._perform_nova_action()
        finally:
            if self.instance.db_info.task_status != (
                    inst_models.InstanceTasks.NONE):
                self.instance.reset_task_status()

    def _guest_is_awake(self):
        return (self._refresh_datastore_status() and
                not self.instance.datastore_status_matches(
                    srvstatus.ServiceStatuses.PAUSED))

    def _guest_is_healthy(self):
        return (self._refresh_datastore_status() and
                self.instance.datastore_status_matches(
                    srvstatus.ServiceStatuses.HEALTHY))

    def wait_for_healthy(self):
        utils.poll_until(
            self._guest_is_healthy,
            sleep_time=3,
            time_out=CONF.resize_time_out)

    def _perform_nova_action(self):
        """Calls Nova to resize or migrate an instance, and confirms."""
        need_to_revert = False
        try:
            self._initiate_nova_action()
            self._wait_for_nova_action()
            self._assert_nova_status_is_ok()
            need_to_revert = True
            self._assert_nova_action_was_successful()
            self._assert_processes_are_ok()
            self._confirm_nova_action()
        except Exception:
            LOG.exception(f"Failed to {self.action_name} instance "
                          f"{self.instance.id}")
            if need_to_revert:
                LOG.error("Reverting action for instance %s",
                          self.instance.id)
                self._revert_nova_action()
                self._wait_for_revert_nova_action()

            if self.instance.server_status_matches(['ACTIVE']):
                LOG.error(f"Restarting instance {self.instance.id}")
                self.instance.guest.restart()
            else:
                LOG.error(f"Cannot restart instance {self.instance.id} "
                          f"because Nova server status is not ACTIVE")

            raise

        self._record_action_success()
        LOG.debug("End resize method _perform_nova_action instance: %s",
                  self.instance.id)

    def _wait_for_nova_action(self):
        LOG.debug(f"Waiting for Nova server status changed to "
                  f"{self.wait_status} for {self.instance.id}")

        def update_server_info():
            self.instance.refresh_compute_server_info()
            if self.instance.server.status.upper() == 'ERROR':
                raise TroveError("Nova server is in ERROR status")
            return self.instance.server_status_matches(self.wait_status)

        utils.poll_until(
            update_server_info,
            sleep_time=5,
            time_out=CONF.resize_time_out,
            initial_delay=10)

    def _wait_for_revert_nova_action(self):
        # Wait for the server to return to ACTIVE after revert.
        def update_server_info():
            self.instance.refresh_compute_server_info()
            return self.instance.server_status_matches(['ACTIVE'])

        utils.poll_until(
            update_server_info,
            sleep_time=2,
            time_out=CONF.revert_time_out)


class ResizeAction(ResizeActionBase):

    def __init__(self, instance, old_flavor, new_flavor):
        """
        :type instance: trove.taskmanager.models.BuiltInstanceTasks
        :type old_flavor: dict
        :type new_flavor: dict
        """
        super(ResizeAction, self).__init__(instance)
        self.old_flavor = old_flavor
        self.new_flavor = new_flavor
        self.new_flavor_id = new_flavor['id']

    def _assert_nova_action_was_successful(self):
        if 'original_name' in self.instance.server.flavor:
            # Starting from Nova microversion 2.47, id is no longer present
            # in the flavor object. Check flavor by name instead. This check
            # is safe due to the fact that flavor name is unique.
            current_flavor_name = str(
                self.instance.server.flavor['original_name'])
            if current_flavor_name != str(self.new_flavor['name']):
                msg = "Assertion failed! flavor=%s and not %s" \
                    % (current_flavor_name, self.new_flavor['name'])
                raise TroveError(msg)
        else:
            # Do check to make sure the status and flavor id are correct.
            current_flavor_id = str(self.instance.server.flavor['id'])
            if current_flavor_id != str(self.new_flavor_id):
                msg = "Assertion failed! flavor_id=%s and not %s" \
                    % (current_flavor_id, self.new_flavor_id)
                raise TroveError(msg)

    def _initiate_nova_action(self):
        LOG.info(f"Resizing Nova server for instance {self.instance.id}")
        self.instance.server.resize(self.new_flavor_id)

    def _revert_nova_action(self):
        LOG.debug("Instance %s calling Compute revert resize... "
                  "Repairing config.", self.instance.id)
        try:
            config = self.instance._render_config(self.old_flavor)
            config = {'config_contents': config.config_contents}
            self.instance.guest.reset_configuration(config)
        except GuestTimeout:
            LOG.exception("Error sending reset_configuration call.")
        LOG.debug("Reverting resize.")
        super(ResizeAction, self)._revert_nova_action()

    def _record_action_success(self):
        LOG.debug("Updating instance %(id)s to flavor_id %(flavor_id)s.",
                  {'id': self.instance.id, 'flavor_id': self.new_flavor_id})
        self.instance.update_db(flavor_id=self.new_flavor_id,
                                task_status=inst_models.InstanceTasks.NONE)
        update_time = timeutils.isotime(self.instance.updated)
        TroveInstanceModifyFlavor(instance=self.instance,
                                  old_instance_size=self.old_flavor['ram'],
                                  instance_size=self.new_flavor['ram'],
                                  launched_at=update_time,
                                  modify_at=update_time,
                                  server=self.instance.server).notify()

    def _start_datastore(self):
        config = self.instance._render_config(self.new_flavor)
        self.instance.guest.start_db_with_conf_changes(
            config.config_contents,
            self.instance.datastore_version.name)


class MigrateAction(ResizeActionBase):

    def __init__(self, instance, host=None):
        super(MigrateAction, self).__init__(instance)
        self.instance = instance
        self.host = host
        self.action_name = 'migrate'

    def _assert_nova_action_was_successful(self):
        LOG.debug("Currently no assertions for a Migrate Action")

    def _initiate_nova_action(self):
        LOG.debug("Migrating instance %(instance)s without flavor change ...\n"
                  "Forcing migration to host(%(host)s)",
                  {"instance": self.instance.id,
                   "host": self.host})

        # python-novaclient's Server.migrate takes host= (API 2.56 and later;
        # no argument before that), not the force_host= of old.
        if self.host:
            self.instance.server.migrate(host=self.host)
        else:
            self.instance.server.migrate()

    def _record_action_success(self):
        LOG.debug("Successfully finished Migration to "
                  "%(hostname)s: %(id)s",
                  {'hostname': self.instance.hostname,
                   'id': self.instance.id})

    def _start_datastore(self):
        self.instance.guest.restart()


class RebuildAction(ResizeActionBase, VolumeUnmountActionBase):

    def __init__(self, instance, image_id):
        """The action to perform rebuild.

        :param instance: A BuiltInstanceTasks instance.
        :param image_id: Image ID.
        """
        super(RebuildAction, self).__init__(instance)
        self.image_id = image_id
        self.ignore_stop_error = True
        self.wait_status = ['ACTIVE']
        self.action_name = 'rebuild'

    def _initiate_nova_action(self):
        # Unmount the data volume before the Nova rebuild to reduce the risk
        # of filesystem corruption. The database container has already been
        # stopped by ResizeActionBase.
        try:
            self._unmount_volume()
        except (exception.GuestError, exception.GuestTimeout) as e:
            if self.ignore_stop_error:
                LOG.warning(
                    "Failed to unmount volume for %s, error: %s",
                    self.instance.id, str(e))
            else:
                raise

        files = self.instance.get_injected_files(
            self.instance.datastore.name,
            self.instance.datastore_version.name)

        nova_version = semantic_version.Version.coerce(
            CONF.nova_client_version)
        nova_2_57 = semantic_version.Version('2.57.0')

        if nova_version >= nova_2_57:
            LOG.info(
                "Rebuilding Nova server for instance %s, refresh userdata",
                self.instance.id)

            # As _create_server: without a <manager>.cloudinit, the injected
            # files alone (combining with None failed every rebuild where
            # cloudinit_location has none).
            userdata = self.instance.prepare_userdata(
                self.instance.datastore_version.manager)
            if not userdata:
                userdata = self.instance.prepare_cloud_config(files)
            elif files:
                userdata = self.instance.combine_cloudinit_userdata(
                    self.instance.prepare_cloud_config(files),
                    userdata)

            self.instance.server.rebuild(
                self.image_id,
                userdata=userdata,
            )
        else:
            LOG.info(
                f"Rebuilding Nova server for instance {self.instance.id}")
            # Before Nova version 2.57, userdata is not supported when doing
            # rebuild, have to use injected files instead.
            # Note that existing cloudinit passed in the userdata will
            # overwrite these files, so some functions will not work properly
            # with old Nova versions.
            self.instance.server.rebuild(
                self.image_id,
                files=files,
            )

    def _assert_nova_status_is_ok(self):
        pass

    def _assert_nova_action_was_successful(self):
        if self.instance.server.image['id'] != self.image_id:
            msg = (f"Assertion failed! The service image ID is "
                   f"{self.instance.server.image['id']} not {self.image_id}")
            raise TroveError(msg)

    def _assert_processes_are_ok(self):
        """Send rebuild async request to the guest and wait."""
        context = self.instance.context
        flavor = self.instance.nova_client.flavors.get(self.instance.flavor_id)
        config = self.instance._render_config(flavor)
        config_contents = config.config_contents

        overrides = {}
        if self.instance.configuration:
            user_config = config_models.Configuration(
                context, self.instance.configuration.id)
            overrides = user_config.get_configuration_overrides()

        LOG.info(f"Sending rebuild request to the instance {self.instance.id}")
        # What the guest was told when it was prepared: a new root disk has
        # lost what the old guest kept of it.
        self.instance.guest.rebuild(
            self.instance.datastore_version.version,
            config_contents=config_contents, config_overrides=overrides,
            properties=instance_properties.guest_properties(
                self.instance.db_info.get_properties()))

        LOG.info(f"Waiting for instance {self.instance.id} healthy after "
                 f"rebuild")
        self._assert_guest_is_ok()
        self.wait_for_healthy()

        # Restore replication config for primary
        if self.instance.slaves:
            LOG.info(f"Enabling {self.instance.id} as primay after rebuild")
            self.instance.enable_as_master()

            # Restart all the replicas to reconnect with the primary
            for replica in self.instance.slaves:
                LOG.info(f"Restarting replica {replica.id} after rebuild "
                         f"primary {self.instance.id}")
                replica_tasks = BuiltInstanceTasks.load(context, replica.id)
                replica_tasks.restart()

        # Restore replication config for replica
        elif self.instance.slave_of_id:
            LOG.info(f"Re-attaching replica {self.instance.id} after rebuild")
            primary = BuiltInstanceTasks.load(
                context, self.instance.slave_of_id)
            self.instance.detach_replica(primary, for_failover=True)
            self.instance.attach_replica(primary, restart=True)

        LOG.info(f"Finished to rebuild {self.instance.id}")

    def _revert_nova_action(self):
        pass

    def _wait_for_revert_nova_action(self):
        pass

    def _confirm_nova_action(self):
        pass


def load_cluster_tasks(context, cluster_id):
    manager = Cluster.manager_from_cluster_id(context, cluster_id)
    strat = strategy.load_taskmanager_strategy(manager)
    task_manager_cluster_tasks_class = strat.task_manager_cluster_tasks_class
    return ClusterTasks.load(context, cluster_id,
                             task_manager_cluster_tasks_class)


class RepairRebuildAction(RebuildAction):
    """The rebuild of a server in ERROR whose guest is quiet: Nova rebuilds
    it on the image of the datastore version, and the guest is told to
    rebuild, as for a rebuild asked through the API. The guest is not
    asked to stop the database or unmount the volume first: it does not
    answer, and each call would only wait for its timeout.
    """

    def __init__(self, instance, image_id):
        super(RepairRebuildAction, self).__init__(instance, image_id)
        self.action_name = 'repair rebuild'

    def execute(self):
        try:
            self._perform_nova_action()
        finally:
            if self.instance.db_info.task_status != (
                    inst_models.InstanceTasks.NONE):
                self.instance.reset_task_status()

    def _unmount_volume(self):
        pass

    def _revert_nova_action(self):
        # A rebuilt server is not reverted.
        pass

    def _wait_for_revert_nova_action(self):
        pass


class RecreateServerAction(RepairRebuildAction):
    """A new server for an instance whose server is gone: the image of the
    datastore version, the flavor, the server group, the data volume and
    the ports of the instance (Nova keeps a port it was given, and keeps
    the data volume with data_volume_delete_on_termination off). The guest
    is then told to rebuild, as on a rebuilt server.
    """

    def __init__(self, instance, image_id):
        super(RecreateServerAction, self).__init__(instance, image_id)
        self.action_name = 'recreate'

    def _nics(self):
        ports = self.instance.neutron_client.list_ports(
            name='trove-%s' % self.instance.id).get('ports', [])
        bound = [p['id'] for p in ports if p.get('device_id')]
        if bound:
            raise TroveError(_("The ports %s of the instance are bound.")
                             % ', '.join(bound))
        # The user's port first, the management one last, as at creation.
        user = [p for p in ports
                if p['network_id'] not in CONF.management_networks]
        mgmt = [p for p in ports
                if p['network_id'] in CONF.management_networks]
        nics = [{'port-id': p['id']} for p in user + mgmt]
        if not nics:
            raise TroveError(_("The instance has no ports left."))
        return nics

    def _data_volume(self):
        """The block device of the data volume, and its zone."""
        instance = self.instance
        if not instance.volume_support or not instance.volume_id:
            raise TroveError(_("The instance has no data volume."))
        volume = instance.volume_client.volumes.get(instance.volume_id)
        if volume.status != 'available':
            raise TroveError(_("The data volume %(id)s is %(status)s.")
                             % {'id': volume.id, 'status': volume.status})
        device = {
            "uuid": volume.id,
            "source_type": "volume",
            "destination_type": "volume",
            "device_name": CONF.block_device_mapping,
            "volume_size": volume.size,
            "delete_on_termination": CONF.data_volume_delete_on_termination
        }
        zone = None
        if CONF.enable_volume_az:
            zone = getattr(volume, 'availability_zone', None)
        return device, zone

    def _initiate_nova_action(self):
        instance = self.instance
        if CONF.volume_rootdisk_support:
            raise TroveError(_("An instance whose root disk is a volume "
                               "is not given a new server."))
        nics = self._nics()
        device, zone = self._data_volume()
        hints = None
        if instance.server_group:
            hints = {'group': instance.server_group.id}
        files = instance.get_injected_files(
            instance.datastore.name, instance.datastore_version.name,
            networks=nics)
        # The server is made as at creation.
        server = FreshInstanceTasks._create_server(
            instance, instance.flavor_id, self.image_id,
            instance.datastore_version.manager, [device], zone, nics,
            files=files, scheduler_hints=hints)
        LOG.info("Server %s created for instance %s, on its data volume "
                 "%s", server.id, instance.id, device['uuid'])
        instance.update_db(compute_instance_id=server.id)
        instance.server = server
        self.wait_status = ['ACTIVE']

    def _assert_nova_action_was_successful(self):
        pass
