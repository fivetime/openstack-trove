# Copyright 2026 PS Cloud Services
#
#    Licensed under the Apache License, Version 2.0 (the "License");
#    you may not use this file except in compliance with the License.
#    You may obtain a copy of the License at
#
#        http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS,
#    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#    See the License for the specific language governing permissions and
#    limitations under the License.

from oslo_log import log as logging
from trove.common import cfg
from trove.common import exception
from trove.common.notification import EndNotification
from trove.common import ssl
from trove.guestagent.common import cluster_member
from trove.guestagent.common import cluster_probe
from trove.guestagent.common import operating_system
from trove.guestagent.datastore import manager
from trove.guestagent.datastore import service as base_service

LOG = logging.getLogger(__name__)
CONF = cfg.CONF
OSADMIN_USER = 'os_admin'
REPLICATION_USER = 'replicator'
CLUSTER_ADMIN_USER = 'clusteradmin'


class RedisManager(cluster_member.ClusterWatchMixin, manager.Manager):
    DATASTORE_NAME = None
    APP_CLASS = None

    def __init__(self):
        if self.DATASTORE_NAME is None:
            raise NotImplementedError(
                "DATASTORE_NAME must be defined by the datastore manager")

        if self.APP_CLASS is None:
            raise exception.TroveError(
                f"{self.__class__.__name__} must define APP_CLASS"
            )

        super().__init__(self.DATASTORE_NAME)
        self.status = base_service.BaseDbStatus(self.docker_client)
        self.app = self.APP_CLASS(self.status, self.docker_client)
        self.adm = self.app.adm
        self.init_cluster_watch()

    @property
    def configuration_manager(self):
        return self.app.configuration_manager

    def new_cluster_watch(self):
        """A member of a sentinel cluster keeps the ready ports of the
        cluster's endpoints too.
        """
        if self.app.is_sentinel_member():
            return cluster_probe.ClusterEntry(self.app, self.docker_client)
        return super(RedisManager, self).new_cluster_watch()

    # The sentinel topology (driven by the taskmanager's strategy)

    def sentinel_install(self, context, config):
        """Join the sentinel cluster: the member's users, settings and
        sentinel; it watches the cluster with its endpoint from now on.
        """
        self.app.install_sentinel(config)
        self.restart_cluster_watch()
        return {'ip': self.app.get_node_ip()[0]}

    def sentinel_reset(self, context, members):
        """The sentinel forgets the members it knew and learns them again
        (after a shrink), until it knows of ``members``.
        """
        self.app.sentinel_reset(members)

    def get_sentinel_config(self, context):
        return self.app.joining_config()

    def sentinel_failover(self, context):
        return self.app.sentinel_failover()

    def sentinel_leave(self, context):
        self.app.sentinel_leave()

    def sentinel_uninstall(self, context):
        """The instance a sentinel cluster could not be made of is as it
        was before: a server alone, watched as an instance.
        """
        self.app.uninstall_sentinel()
        self.restart_cluster_watch()

    def sentinel_set_quorum(self, context, quorum):
        self.app.sentinel_set_quorum(quorum)

    def do_prepare(self, context, packages, databases, memory_mb, users,
                   device_path, mount_point, backup_info,
                   config_contents, root_password, overrides,
                   cluster_config, snapshot, ds_version=None):
        operating_system.ensure_directory(self.app.datadir,
                                          user=self.app.database_service_uid,
                                          group=self.app.database_service_gid,
                                          force=True, as_root=True)

        LOG.info("Preparing database config files")
        self.configuration_manager.reset_configuration(config_contents)
        self.update_overrides(context, overrides)

        # Restore data from backup
        if backup_info:
            self.perform_restore(context, self.app.datadir, backup_info)

        if not operating_system.exists(self.app.ACL_FILE, as_root=True):

            osadmin_password = self.app.get_osadmin_password()

            # Enable ping without auth for docker health checks
            # And also full access account for admin purposes.
            acl_rules = (
                "user default on nopass ~* &* -@all +ping\n"
                f"user {OSADMIN_USER} on >{osadmin_password} ~* &* +@all\n"
            )

            operating_system.write_file(
                self.app.ACL_FILE,
                acl_rules,
                as_root=True
            )
            operating_system.chown(self.app.ACL_FILE,
                                   self.app.database_service_uid,
                                   self.app.database_service_gid,
                                   force=True, as_root=True)

        self.app.enable_aclfile()

        # A member of a Redis Cluster runs in cluster mode; one of the
        # sentinel topology is a plain server the task manager makes a
        # primary or a replica.
        if cluster_config and cluster_config.get(
                'topology', 'cluster') == 'cluster':
            self.app.enable_cluster()

        if snapshot:
            # This instance is a replica
            self.attach_replica(context, snapshot, snapshot['config'])

        self.app.start_db(ds_version=ds_version, memory_mb=memory_mb)

    # Cluster (driven by the taskmanager's Redis cluster strategy)

    def cluster_init(self, context, password):
        LOG.info("Adding the cluster admin account.")
        self.app.set_cluster_admin(password)

    def get_cluster_password(self, context):
        return self.app.get_cluster_admin_password()

    def get_node_ip(self, context):
        return self.app.get_node_ip()

    def get_node_id(self, context):
        return self.adm.cluster_myid()

    def cluster_meet(self, context, ip, port):
        LOG.info("Joining the cluster at %s:%s.", ip, port)
        self.adm.cluster_meet(ip, port)

    def cluster_addslots(self, context, first_slot, last_slot):
        LOG.info("Taking hash slots %s-%s.", first_slot, last_slot)
        self.adm.cluster_addslots(first_slot, last_slot)

    def cluster_replicate(self, context, master_id):
        LOG.info("Replicating master %s.", master_id)
        self.adm.cluster_replicate(master_id)

    def cluster_failover(self, context):
        LOG.info("Taking the place of my master (CLUSTER FAILOVER).")
        self.adm.cluster_failover()

    def get_cluster_nodes(self, context):
        return self.adm.cluster_nodes()

    def cluster_wait(self, context, expected_nodes):
        self.app.wait_for_cluster(expected_nodes)

    def cluster_rebalance(self, context, weights=None,
                          use_empty_masters=False):
        """Spread the slots evenly, or by weight: a weight of 0 moves all
        slots, and their keys, off that node.
        """
        args = ['rebalance']
        for node_id, weight in (weights or {}).items():
            args += ['--cluster-weight', f'{node_id}={weight}']
        if use_empty_masters:
            args.append('--cluster-use-empty-masters')
        LOG.info("Rebalancing the cluster: %s", args[1:])
        try:
            self.app.run_cluster_cli(*args)
        except exception.TroveError:
            # KeyDB's CLI (Redis 6.2) exits with 1, and says nothing, once
            # it has moved the last slot off a master without replicas:
            # that master has turned into a replica of the node that took
            # the slot, and the CLI's last call on it fails. What counts is
            # whether the slots did move.
            drained = [node_id for node_id, weight in (weights or {}).items()
                       if int(weight) == 0]
            if not drained or not self._drained(drained):
                raise
            LOG.warning("The CLI reported a failure, but the slots are off "
                        "%s and the cluster is whole.", drained)

    def _drained(self, node_ids):
        """Whether these nodes hold no slots, every slot has a master and
        none is half moved.
        """
        holding = [node['id'] for node in self.adm.cluster_nodes()
                   if node['id'] in node_ids and node['has_slots']]
        if holding:
            LOG.error("Nodes %s still hold slots.", holding)
            return False
        try:
            output = self.app.run_cluster_cli('check')
        except exception.TroveError:
            LOG.exception("The cluster check failed.")
            return False
        return ('All 16384 slots covered' in output and
                'slots are open' not in output and
                'in migrating state' not in output and
                'in importing state' not in output)

    def cluster_del_node(self, context, node_id):
        LOG.info("Removing node %s from the cluster.", node_id)
        self.app.run_cluster_cli('del-node', node_id)

    def cluster_forget(self, context, node_id):
        LOG.info("Forgetting node %s, which is gone.", node_id)
        self.adm.cluster_forget(node_id)

    def enable_root(self, context):
        root_password = self.app.set_password()
        root = self.adm.enable_root(root_password)
        return root

    def enable_root_with_password(self, context, root_password=None):
        self.app.set_password(root_password)
        root = self.adm.enable_root(root_password)
        return root

    def get_root_password(self, context):
        """The password of the root user, if it is enabled: a member that
        joins a cluster gets the one the others have.
        """
        if not self.adm.is_root_enabled():
            return None
        return self.app.get_auth_password(file='root.cnf')

    def apply_overrides(self, context, overrides):
        """Reload config."""
        LOG.info("Reloading database config.")
        self.app.apply_overrides(overrides)
        LOG.info("Finished reloading database config.")

    def create_backup(self, context, backup_info):
        """Create backup for the database.

        :param context: User context object.
        :param backup_info: a dictionary containing the db instance id of the
                            backup task, location, type, and other data.
        """
        LOG.info("Creating backup %s", backup_info['id'])
        with EndNotification(context):
            volumes_mapping = {}
            volumes_mapping[self.app.datadir] = {
                'bind': ('/var/lib/%s' % self.DATASTORE_NAME),
                'mode': 'rw'
            }
            extra_params = ""

            self.adm.database_sync()

            self.app.create_backup(context, backup_info,
                                   volumes_mapping=volumes_mapping,
                                   need_dbuser=False,
                                   extra_params=extra_params)

    def attach_replica(self, context, replica_info, slave_config,
                       restart=False):
        LOG.debug("attach_replica")
        self.replication.enable_as_slave(
            self.app,
            replica_info, None)  # type: ignore

        if "cert_container" in replica_info:
            self.enable_ssl_certificate(
                replica_info["ssl_mode"], replica_info["cert_container"],
                apply_overrides=True, is_startup=True)

        if restart:
            self.app.restart()

    def make_read_only(self, context, read_only):
        # there is no way to mark redis instance
        # readonly except making it slave
        pass

    def get_last_txn(self, context):
        """The primary this replica replicates from and how far it has
        replicated, for the task manager to pick the most current replica
        when it ejects a primary that is gone.
        """
        primary, offset = self.app.replication_position()
        return [primary, offset]

    def get_latest_txn_id(self, context):
        """How far the server is in the replication stream: what a
        replica being promoted waits for.
        """
        return self.app.replication_position()[1]

    def wait_for_txn(self, context, txn):
        self.app.wait_for_offset(txn, CONF.state_change_wait_time)

    def upgrade(self, context, upgrade_info):
        """Upgrade the database."""
        LOG.info("Starting to upgrade database, upgrade_info: %s",
                 upgrade_info)
        self.app.upgrade(upgrade_info)

    def rebuild(self, context, ds_version, config_contents=None,
                config_overrides=None):
        """Restore datastore service after instance rebuild."""
        LOG.info("Starting to restore database service")
        self.status.begin_install()

        operating_system.ensure_directory(self.app.datadir,
                                          user=self.app.database_service_uid,
                                          group=self.app.database_service_gid,
                                          force=True, as_root=True)
        try:
            # Prepare configuration
            LOG.debug("Preparing database configuration")
            self.app.configuration_manager.reset_configuration(config_contents)

            self.app.update_overrides(config_overrides)

            # Enable SSL, if necessary
            if self.ssl_mode_at_least(CONF.ssl_mode, ssl.MODE_BASIC):
                cert_container = self._read_ssl_files()
                self.enable_ssl_certificate(
                    CONF.ssl_mode, cert_container,
                    apply_overrides=True, is_startup=True)

            self.app.enable_aclfile()

            # Start database service.
            self.app.start_db(ds_version=ds_version)
        except Exception as e:
            LOG.error("Failed to restore database service after rebuild, "
                      "error: %s", e)
            self.prepare_error = True
            raise
        finally:
            self.status.end_install(error_occurred=self.prepare_error)

    def pre_create_backup(self, context, **kwargs):
        LOG.info("Running pre_create_backup")
        status = {}
        try:
            self.adm.database_sync()
            mount_point = CONF.get(CONF.datastore_manager).mount_point
            # Sync Disk
            operating_system.sync(mount_point)
            # Freeze FS
            operating_system.fsfreeze(mount_point)
        except Exception as e:
            LOG.error("Run pre_create_backup failed, error: %s", e)
            raise exception.BackupCreationError(str(e))

        return status

    def _get_ssl_files(self):
        return {
            "private_key": f"{self.app.datadir}/server.key",
            "certificate": f"{self.app.datadir}/server.crt",
            "ca": f"{self.app.datadir}/ca.crt"
        }

    def _enable_ssl_certificate_impl(self, mode, apply_overrides=True):
        LOG.debug("Enable SSL mode: %s", mode)

        overrides = {
            "tls-ca-cert-file": "ca.crt",
            "tls-cert-file": "server.crt",
            "tls-key-file": "server.key"
        }
        if self.ssl_mode_at_least(mode, ssl.MODE_MTLS):
            overrides["port"] = 0
            overrides["tls-port"] = 6379
            overrides["tls-auth-clients"] = "yes"
            overrides["tls-replication"] = "yes"
        elif self.ssl_mode_at_least(mode, ssl.MODE_ENFORCED):
            overrides["port"] = 0
            overrides["tls-port"] = 6379
            overrides["tls-auth-clients"] = "no"
            overrides["tls-replication"] = "yes"
        elif self.ssl_mode_at_least(mode, ssl.MODE_BASIC):
            overrides["port"] = 6379
            overrides["tls-port"] = 6380
            overrides["tls-auth-clients"] = "no"

        if apply_overrides:
            self.app.update_overrides(overrides)
        return True

    def _disable_ssl_certificate_impl(self, apply_overrides=True):
        LOG.debug("Disable SSL")

        overrides = {
            "port": 6379,
            "tls-port": 0,
            "tls-auth-clients": "no"
        }

        if apply_overrides:
            self.app.update_overrides(overrides)
        return True

    def show_ssl_status(self):
        tls_port = self.configuration_manager.get_value("tls-port")
        if tls_port and tls_port[0] and tls_port[0][0] > 0:
            certificate = operating_system.read_file(
                f"{self.app.datadir}/server.crt", as_root=True)
            return {"certificate": certificate, "status": "on"}
        else:
            return {"status": "off"}
