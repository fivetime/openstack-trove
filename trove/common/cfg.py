# copyright 2011 OpenStack Foundation
# Copyright 2014 Rackspace Hosting
# All Rights Reserved.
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
"""Routines for configuring Trove."""

import os.path

from keystoneauth1 import loading
from keystonemiddleware import auth_token
from oslo_config import cfg
from oslo_config.cfg import NoSuchOptError
from oslo_config import types
from oslo_db import options as db_options
from oslo_log import log as logging
from oslo_log import versionutils
from oslo_middleware import cors
from osprofiler import opts as profiler

from trove.common import cache
from trove.common import constants
from trove.common import coordination
from trove.common.i18n import _
from trove.version import version_info as version

ListOfPortsType = types.Range(1, 65535)

LOG = logging.getLogger(__name__)
UNKNOWN_SERVICE_ID = 'unknown-service-id-error'

path_opts = [
    cfg.StrOpt('pybasedir',
               default=os.path.abspath(os.path.join(os.path.dirname(__file__),
                                                    '../')),
               help='Directory where the Trove python module is installed.'),
]

versions_opts = [
    cfg.StrOpt('public_endpoint', default=None,
               help='Public URL to use for versions endpoint. The default '
                    'is None, which will use the request\'s host_url '
                    'attribute to populate the URL base. If Trove is '
                    'operating behind a proxy, you will want to change '
                    'this to represent the proxy\'s URL.')
]

common_opts = [
    cfg.IPOpt('bind_host', default='0.0.0.0',
              help='IP address the API server will listen on.'),
    cfg.PortOpt('bind_port', default=8779,
                help='Port the API server will listen on.'),
    cfg.StrOpt('api_paste_config', default="api-paste.ini",
               help='File name for the paste.deploy config for trove-api.'),
    cfg.BoolOpt('trove_volume_support', default=False,
                help='Whether to provision a Cinder volume for datadir.'),
    cfg.BoolOpt('volume_rootdisk_support', default=False,
                help='Whether to provision a Cinder volume for rootdisk.'),
    cfg.IntOpt('volume_rootdisk_size', default=10,
               help='Size of volume rootdisk for Database instance'),
    cfg.BoolOpt('data_volume_delete_on_termination', default=True,
                help='Whether Nova deletes the data volume of an instance '
                     'with its compute server. Off, the volume outlives a '
                     'server deleted from under the instance, which can '
                     'then be brought back on it (instance_repair_rebuild); '
                     'deleting the instance deletes it all the same.'),
    cfg.ListOpt('admin_roles', default=[],
                deprecated_for_removal=True,
                deprecated_reason=_('Use the context_is_admin policy rule'),
                help='Roles to add to an admin user.'),
    cfg.BoolOpt('update_status_on_fail', default=True,
                help='Set the service and instance task statuses to ERROR '
                     'when an instance fails to become active within the '
                     'configured usage_timeout.'),
    cfg.URIOpt('nova_compute_url', help='URL without the tenant segment.'),
    cfg.StrOpt('nova_compute_service_type', default='compute',
               help='Service type to use when searching catalog.'),
    cfg.StrOpt('nova_compute_endpoint_type', default='publicURL',
               help='Service endpoint type to use when searching catalog.'),
    cfg.StrOpt('nova_client_version', default='2.57',
               help="The version of the compute service client."
                    "Look at 'Nova microversions' docs section for more info"),
    cfg.StrOpt('glance_client_version', default='2',
               help="The version of the image service client."),
    cfg.BoolOpt('nova_api_insecure', default=False,
                help="Allow to perform insecure SSL requests to nova."),
    cfg.StrOpt('nova_keypair', default=None,
               help="Name of a Nova keypair to inject into a database "
                    "instance to enable SSH access. The keypair should be "
                    "prior created by the cloud operator."),
    cfg.URIOpt('neutron_url', help='URL without the tenant segment.'),
    cfg.StrOpt('neutron_service_type', default='network',
               help='Service type to use when searching catalog.'),
    cfg.StrOpt('neutron_endpoint_type', default='publicURL',
               help='Service endpoint type to use when searching catalog.'),
    cfg.BoolOpt('neutron_api_insecure', default=False,
                help="Allow to perform insecure SSL requests to neutron."),
    cfg.StrOpt('cinder_client_version', default='3',
               help="The version of the volume service client."),
    cfg.URIOpt('cinder_url', help='URL without the tenant segment.'),
    cfg.StrOpt('cinder_service_type', default='volumev3',
               help='Service type to use when searching catalog.'),
    cfg.StrOpt('cinder_endpoint_type', default='publicURL',
               help='Service endpoint type to use when searching catalog.'),
    cfg.BoolOpt('cinder_api_insecure', default=False,
                help="Allow to perform insecure SSL requests to cinder."),
    cfg.URIOpt('swift_url', help='URL ending in ``AUTH_``.'),
    cfg.StrOpt('swift_service_type', default='object-store',
               help='Service type to use when searching catalog.'),
    cfg.StrOpt('swift_endpoint_type', default='publicURL',
               help='Service endpoint type to use when searching catalog.'),
    cfg.BoolOpt('swift_api_insecure', default=False,
                help="Allow to perform insecure SSL requests to swift."),
    cfg.URIOpt('s3_endpoint_url',
               help='URL of the S3 service that takes Keystone EC2 '
                    'credentials, where datastores keep data in buckets of '
                    'the tenant\'s project (the communal storage of Vertica '
                    'Eon Mode clusters). Taken from the service catalog '
                    '(s3_service_type) if not set.'),
    cfg.StrOpt('s3_service_type', default='s3',
               help='Service type of the S3 service in the service '
                    'catalog.'),
    cfg.StrOpt('s3_endpoint_type', default='public',
               help='Interface of the S3 service endpoint in the service '
                    'catalog.'),
    cfg.StrOpt('s3_region', default='us-east-1',
               help='Region S3 requests are signed for.'),
    cfg.StrOpt('s3_credential_role',
               help='Role Trove gives the users it creates in the projects '
                    'of tenants for their object storage, whose EC2 '
                    'credential a database reaches its bucket with. The S3 '
                    'service must accept it (for Ceph RGW, '
                    'rgw_keystone_accepted_roles), and no other service '
                    'should: the database\'s administrator can read the '
                    'credential, and a Keystone token got with it carries '
                    'this role alone. Needed for the communal storage of '
                    'Vertica Eon Mode clusters.'),
    cfg.URIOpt('glance_url', help='URL ending in ``AUTH_``.'),
    cfg.StrOpt('glance_service_type', default='image',
               help='Service type to use when searching catalog.'),
    cfg.StrOpt('glance_endpoint_type', default='publicURL',
               help='Service endpoint type to use when searching catalog.'),
    cfg.StrOpt('taskmanager_manager',
               default='trove.taskmanager.manager.Manager',
               help='Driver for taskmanager'),
    cfg.StrOpt('trove_url', help='URL without the tenant segment.'),
    cfg.StrOpt('trove_service_type', default='database',
               help='Service type to use when searching catalog.'),
    cfg.StrOpt('trove_endpoint_type', default='publicURL',
               help='Service endpoint type to use when searching catalog.'),
    cfg.URIOpt('barbican_url', help='URL ending in ``AUTH_``.'),
    cfg.StrOpt('barbican_service_type', default='key-manager',
               help='Service type to use when fetching keys.'),
    cfg.StrOpt('barbican_endpoint_type', default='publicURL',
               help='Service endpoint type to use when fetching keys.'),
    cfg.IPOpt('host', default='0.0.0.0',
              help='Host to listen for RPC messages.'),
    cfg.IntOpt('report_interval', default=30,
               help='The interval (in seconds) which periodic tasks are run.'),
    cfg.BoolOpt('trove_dns_support', default=False,
                help='Whether Trove should add DNS entries on create '
                     '(using Designate DNSaaS).'),
    cfg.StrOpt('db_api_implementation', default='trove.db.sqlalchemy.api',
               help='API Implementation for Trove database access.'),
    cfg.StrOpt('dns_driver', default='trove.dns.driver.DnsDriver',
               help='Driver for DNSaaS.'),
    cfg.StrOpt('dns_instance_entry_factory',
               default='trove.dns.driver.DnsInstanceEntryFactory',
               help='Factory for adding DNS entries.'),
    cfg.HostnameOpt('dns_hostname', default="localhost",
                    help='Hostname used for adding DNS entries.'),
    cfg.StrOpt('dns_account_id', default="",
               help='Tenant ID for DNSaaS.'),
    cfg.URIOpt('dns_endpoint_url', default="http://0.0.0.0",
               help='Endpoint URL for DNSaaS.'),
    cfg.StrOpt('dns_service_type', default="",
               help='Service Type for DNSaaS.'),
    cfg.StrOpt('dns_region', default="",
               help='Region name for DNSaaS.'),
    cfg.URIOpt('dns_auth_url', default="http://0.0.0.0",
               help='Authentication URL for DNSaaS.'),
    cfg.StrOpt('dns_user_domain_id', default="default",
               help='Keystone user domain ID used for auth'),
    cfg.StrOpt('dns_project_domain_id', default="default",
               help='Keystone project domain ID used for auth'),
    cfg.StrOpt('dns_domain_name', default="",
               help='Domain name used for adding DNS entries.'),
    cfg.StrOpt('dns_username', default="", secret=True,
               help='Username for DNSaaS.'),
    cfg.StrOpt('dns_passkey', default="", secret=True,
               help='Passkey for DNSaaS.'),
    cfg.URIOpt('dns_management_base_url', default="http://0.0.0.0",
               help='Management URL for DNSaaS.'),
    cfg.IntOpt('dns_ttl', default=300,
               help='Time (in seconds) before a refresh of DNS information '
                    'occurs.'),
    cfg.StrOpt('dns_domain_id', default="",
               help='Domain ID used for adding DNS entries.'),
    cfg.IntOpt('users_page_size', default=20,
               help='Page size for listing users.'),
    cfg.IntOpt('databases_page_size', default=20,
               help='Page size for listing databases.'),
    cfg.IntOpt('instances_page_size', default=20,
               help='Page size for listing instances.'),
    cfg.IntOpt('clusters_page_size', default=20,
               help='Page size for listing clusters.'),
    cfg.IntOpt('backups_page_size', default=20,
               help='Page size for listing backups.'),
    cfg.IntOpt('running_backups_expires', default=3,
               help='Number of days after hanging backups can be deleted.'),
    cfg.IntOpt('configurations_page_size', default=20,
               help='Page size for listing configurations.'),
    cfg.IntOpt('modules_page_size', default=20,
               help='Page size for listing modules.'),
    cfg.IntOpt('agent_call_low_timeout', default=15,
               help="Maximum time (in seconds) to wait for Guest Agent "
                    "'quick' requests (such as retrieving a list of "
                    "users or databases)."),
    cfg.IntOpt('agent_call_high_timeout', default=60 * 3,
               help="Maximum time (in seconds) to wait for Guest Agent 'slow' "
                    "requests (such as restarting the database)."),
    cfg.IntOpt('agent_replication_snapshot_timeout', default=60 * 30,
               help='Maximum time (in seconds) to wait for taking a Guest '
                    'Agent replication snapshot.'),
    cfg.IntOpt('command_process_timeout', default=30,
               help='Maximum time (in seconds) to wait for out of process '
                    'commands to complete.'),
    # The guest_id opt definition must match the one in cmd/guest.py
    cfg.StrOpt('guest_id', default=None, help="ID of the Guest Instance."),
    cfg.StrOpt('controller_address',
               help='The address used to download Trove code by guest agent '
                    'in developer mode. This address is inserted into the '
                    'file /etc/trove/controller.conf inside the guest.'),
    cfg.IntOpt('state_change_wait_time', default=180,
               help='Maximum time (in seconds) to wait for database state '
                    'change.'),
    cfg.IntOpt('state_change_poll_time', default=3,
               help='Interval between state change poll requests (seconds).'),
    cfg.IntOpt('state_healthy_counts', default=5,
               help='consecutive success db connections for status HEALTHY'),
    cfg.IntOpt('agent_heartbeat_time', default=10,
               help='Maximum time (in seconds) for the Guest Agent to reply '
                    'to a heartbeat request.'),
    cfg.IntOpt('agent_heartbeat_expiry', default=90,
               help='Time (in seconds) after which a guest is considered '
                    'unreachable'),
    cfg.IntOpt('num_tries', default=3,
               help='Number of times to check if a volume exists.'),
    cfg.StrOpt('volume_fstype', default='ext4',
               choices=['ext3', 'ext4', 'xfs'],
               help='File system type used to format a volume.'),
    cfg.StrOpt('cinder_volume_type', default=None,
               help='Volume type to use when provisioning a Cinder volume.'),
    cfg.StrOpt('format_options', default='-m 5',
               help='Options to use when formatting a volume.'),
    cfg.IntOpt('volume_format_timeout', default=120,
               help='Maximum time (in seconds) to wait for a volume format.'),
    cfg.StrOpt('mount_options', default='defaults,noatime',
               help='Options to use when mounting a volume.'),
    cfg.IntOpt('max_instances_per_tenant',
               default=10,
               help='Default maximum number of instances per tenant.',
               deprecated_name='max_instances_per_user'),
    cfg.IntOpt('max_ram_per_tenant',
               default=-1,
               help='Default maximum total amount of RAM in MB per tenant.'),
    cfg.IntOpt('max_accepted_volume_size', default=10,
               help='Default maximum volume size (in GB) for an instance.'),
    cfg.IntOpt('max_volumes_per_tenant', default=40,
               help='Default maximum volume capacity (in GB) spanning across '
                    'all Trove volumes per tenant.',
               deprecated_name='max_volumes_per_user'),
    cfg.IntOpt('max_backups_per_tenant', default=50,
               help='Default maximum number of backups created by a tenant.',
               deprecated_name='max_backups_per_user'),
    cfg.StrOpt('quota_driver', default='trove.quota.quota.DbQuotaDriver',
               help='Default driver to use for quota checks.'),
    cfg.StrOpt('taskmanager_queue', default='taskmanager',
               help='Message queue name the Taskmanager will listen to.'),
    cfg.StrOpt('conductor_queue', default='trove-conductor',
               help='Message queue name the Conductor will listen on.'),
    cfg.IntOpt('trove_conductor_workers',
               help='Number of workers for the Conductor service. The default '
               'will be the number of CPUs available.'),
    cfg.IntOpt('conductor_heartbeat_flush_interval', default=5, min=0,
               help='Seconds between the batches in which the conductor '
                    'writes the time of the heartbeats that repeat a '
                    'guest\'s status (one statement per status instead '
                    'of four per heartbeat). 0 writes every heartbeat '
                    'as it comes.'),
    cfg.BoolOpt('use_nova_server_config_drive', default=False,
                help='Use config drive for file injection when booting '
                'instance.'),
    cfg.StrOpt('device_path', default='/dev/vdb',
               help='Device path for volume if volume support is enabled.'),
    cfg.StrOpt('default_datastore', default=None,
               help='The default datastore id or name to use if one is not '
               'provided by the user. If the default value is None, the field '
               'becomes required in the instance create request.'),
    cfg.StrOpt('default_locality', default=None,
               choices=constants.VALID_LOCALITIES,
               help='Default Nova server group policy for new database '
                    'instances. If None, no server group is created unless '
                    'locality is specified in the request.'),
    cfg.URIOpt('octavia_url',
               help='URL of the load balancer API, instead of the one in '
                    'the service catalog.'),
    cfg.StrOpt('octavia_service_type', default='load-balancer',
               help='Service type of the load balancer API in the catalog.'),
    cfg.StrOpt('octavia_endpoint_type', default='publicURL',
               help='Service endpoint type to use when searching catalog.'),
    cfg.StrOpt('load_balancer_provider', default='ovn',
               help='Octavia provider of the load balancers Trove puts in '
                    'front of clusters.'),
    cfg.IntOpt('load_balancer_timeout', default=600,
               help='Seconds to wait for a load balancer to be ACTIVE, or '
                    'gone, after a change.'),
    cfg.IntOpt('cluster_recovery_check_interval', default=0,
               help='Seconds between two looks of the task manager at every '
                    'cluster it watches, asking every member where it '
                    'stands: the sweep the members\' own reports '
                    '(cluster_events) and the scan of their heartbeats '
                    '(cluster_recovery_scan_interval) make unnecessary, '
                    'kept for clusters whose members do not report (guest '
                    'images from before the reports). 0 turns it off.'),
    cfg.IntOpt('abandoned_task_check_interval', default=60, min=0,
               help='Seconds between two looks of a task manager for the '
                    'tasks of instances and clusters whose task manager '
                    'died before it finished them (a task manager that '
                    'stops on purpose finishes them first, within '
                    'graceful_shutdown_timeout). A build of them ends in '
                    'error, a delete is carried on (delete_retry_interval), '
                    'any other task is cleared; the instance gets a fault '
                    'that says so. With a [coordination] backend_url any task '
                    'manager can tell; without one only a task manager '
                    'started after the dead one on the same host. 0 turns '
                    'it off.'),
    cfg.StrOpt('freeze_security_group_name_prefix', default='trove-frozen',
               help='Prefix of the name of the security group the ports of '
                    'a frozen instance or cluster carry: '
                    '<prefix>-<the id of the cluster or of the replication '
                    'source>.'),
    cfg.IntOpt('freeze_reconcile_interval', default=300, min=0,
               help='Seconds between two looks of a task manager at the '
                    'frozen instances and clusters: a frozen port whose '
                    'owner changed its security groups is put right, a '
                    'freeze or an unfreeze that stopped half way is carried '
                    'on, and the security group of a freeze whose instances '
                    'are all deleted is removed. 0 turns it off.'),
    cfg.IntOpt('freeze_retry_after', default=120, min=0,
               help='Seconds a freeze or an unfreeze may stay unfinished '
                    'before the periodic look (freeze_reconcile_interval) '
                    'carries it on.'),
    cfg.IntOpt('cluster_recovery_scan_interval', default=300,
               help='Seconds between two scans of the database for the '
                    'clusters that may need the task manager: a member '
                    'whose heartbeat is older than agent_heartbeat_expiry, '
                    'or a recovery under way. The scan asks no member; the '
                    'clusters it finds are looked at. 0 turns it off.'),
    cfg.IntOpt('cluster_stale_scan_interval', default=30, min=0,
               help='Seconds between two scans of the database for the '
                    'clusters recorded healthy that have a member whose '
                    'heartbeat is older than agent_heartbeat_expiry: a '
                    'cluster whose every member went down at once has none '
                    'left to report it, and the full scan '
                    '(cluster_recovery_scan_interval) may come after it is '
                    'back. The scan asks no member. 0 turns it off.'),
    cfg.BoolOpt('cluster_repair_start', default=True,
                help='Start the server of a cluster member that Nova shut '
                     'off by itself (its domain went away: powered off, '
                     'killed), on a host whose compute service is up. A '
                     'server stopped through the API stays stopped. A '
                     'cluster can keep it off with the extended property '
                     'auto_repair=off.'),
    cfg.IntOpt('cluster_repair_start_attempts', default=3, min=1,
               help='Starts of a member\'s server since Nova shut it off '
                    'after which the repair gives up on it.'),
    cfg.IntOpt('cluster_repair_start_interval', default=300, min=30,
               help='Seconds after a start of a member\'s server before it '
                    'is started again if it is still off.'),
    cfg.IntOpt('cluster_repair_database_down', default=600, min=0,
               help='Seconds a cluster member\'s database may stay down '
                    '(stopped, crashed, failed or unknown) while its guest '
                    'agent is heard and another member is healthy, before '
                    'the repair restarts it; as long again after the '
                    'restart, it is lost and replaced as cluster_repair_'
                    'replace lets. 0 turns it off.'),
    cfg.BoolOpt('cluster_repair_replace', default=False,
                help='Replace a cluster member that is lost for good: its '
                     'server gone, in ERROR, or off and given up on, on a '
                     'host whose compute service is up, and held out by '
                     'every other member. The member is removed (the '
                     'cluster\'s shrink) and one like it added (its grow). '
                     'Only for a datastore with a plugin in the namespace '
                     'trove.cluster.repair. A cluster keeps it off with the '
                     'extended property auto_repair=off or start.'),
    cfg.BoolOpt('cluster_placement_per_shard', default=False,
                help='Give each group of the members of a cluster that must '
                     'not share a host a server group of its own, instead '
                     'of one for the whole cluster: of a Redis family '
                     'cluster of the topology cluster, a master with its '
                     'replicas; of a MongoDB cluster, each replica set, the '
                     'config servers and the query routers. Such clusters '
                     'have more members than hosts often, so their '
                     'locality is soft-anti-affinity, which keeps a master '
                     'and its replicas apart no better than any other two '
                     'members. Only for a cluster created with a locality; '
                     'a cluster created before keeps its one group.'),
    cfg.StrOpt('cluster_placement_shard_policy', default='follow',
               choices=[('follow', 'The policy of each group is the '
                                   'locality the cluster was created with.'),
                        ('strict', 'Each group is anti-affinity, whatever '
                                   'the locality: a group is small enough '
                                   'for one host each, and a placement '
                                   'that cannot keep it apart fails rather '
                                   'than put two of its members together.')],
               help='The policy of the server groups that '
                    'cluster_placement_per_shard makes.'),
    cfg.BoolOpt('cluster_redis_spread_masters', default=False,
                help='Keep the masters of a Redis family cluster of the '
                     'topology cluster on hosts of their own: when a host '
                     'has more than one, a replica of one of them on a '
                     'host without a master takes its place (CLUSTER '
                     'FAILOVER, which loses no acknowledged write). A '
                     'failover needs most masters to vote, so a host with '
                     'most of them takes the whole cluster down; '
                     'failovers move the masters about, which no server '
                     'group follows. Once at a time, by the cluster '
                     'repair, while the cluster is healthy.'),
    cfg.IntOpt('cluster_redis_spread_interval', default=600, min=0,
               help='Seconds between two looks at every healthy Redis '
                    'family cluster for cluster_redis_spread_masters: a '
                    'healthy cluster is looked at only when something '
                    'happens to it, and the masters can be crowded on a '
                    'host after an evacuation, which Trove hears nothing '
                    'of. The scan asks the database alone. 0 turns it '
                    'off.'),
    cfg.BoolOpt('instance_repair_start', default=True,
                help='Start the server of a standalone instance that Nova '
                     'shut off by itself (its domain went away: powered '
                     'off, killed), on a host whose compute service is up, '
                     'as cluster_repair_start does for a cluster member; '
                     'the starts are tried cluster_repair_start_attempts '
                     'times, cluster_repair_start_interval apart. A server '
                     'stopped through the API stays stopped.'),
    cfg.BoolOpt('instance_repair_rebuild', default=False,
                help='Bring back a standalone instance that is quiet to the '
                     'control plane (its heartbeat older than '
                     'agent_heartbeat_expiry) on its data volume: a server '
                     'Nova has in ERROR, on a host whose compute service is '
                     'up, is rebuilt by Nova on the image of the datastore '
                     'version; a server Nova no longer has is replaced by a '
                     'new one on the data volume and the ports of the '
                     'instance, which needs data_volume_delete_on_termination '
                     'off. The guest then rebuilds the database on the data '
                     'volume, as for a rebuild asked through the API.'),
    cfg.IntOpt('instance_repair_rebuild_attempts', default=2, min=1,
               help='How many times a task manager tries '
                    'instance_repair_rebuild on an instance (counted from '
                    'its start).'),
    cfg.IntOpt('instance_repair_rebuild_interval', default=900, min=60,
               help='Seconds between two tries of instance_repair_rebuild '
                    'on an instance.'),
    cfg.IntOpt('instance_repair_scan_interval', default=120, min=0,
               help='Seconds between two scans of the database for the '
                    'standalone instances whose heartbeat is older than '
                    'agent_heartbeat_expiry, whose servers are looked at '
                    'for a start (instance_repair_start). 0 turns it off.'),
    cfg.BoolOpt('cluster_repair_evacuate', default=False,
                help='Have Nova evacuate the server of a cluster member that '
                     'is quiet to the control plane from a host that is off: '
                     'its compute service is down, forced_down in Nova, and '
                     'silent for repair_evacuate_silence seconds. Turn it on '
                     'only where forced_down is set by a fencing that made '
                     'sure the host is off: a server that still runs there '
                     'would write to its volumes beside the new one. Needs '
                     'disks that outlive the host (shared storage, '
                     'volumes). A member that stays there after '
                     'repair_evacuate_attempts is lost, and replaced as '
                     'cluster_repair_replace lets. A cluster keeps it off '
                     'with the extended property auto_repair=off.'),
    cfg.BoolOpt('instance_repair_evacuate', default=False,
                help='Have Nova evacuate the server of a standalone instance '
                     'from a host that is off, as cluster_repair_evacuate '
                     'does for a cluster member, under the same conditions.'),
    cfg.IntOpt('repair_evacuate_silence', default=120, min=0,
               help='Seconds the compute service of a host that is '
                    'forced_down must not have reported before its servers '
                    'are evacuated: one that still reports runs on a host '
                    'that is not off. Longer than the report_interval of '
                    'nova-compute.'),
    cfg.ListOpt('repair_evacuate_disabled_reasons', default=[],
                help='Regular expressions, one of which the reason a compute '
                     'service is disabled for must match for its host to '
                     'count as off; none (the default) takes any reason. '
                     'A host that was fenced and is back may be forced_down '
                     'for a while yet, silent, with the servers left to it '
                     'started again: list the reason the handling of host '
                     'failures disables with, so that a host disabled by '
                     'what lets it back in, or by an operator, is waited '
                     'for. A service that is not disabled is not judged by '
                     'this.'),
    cfg.IntOpt('repair_evacuate_attempts', default=2, min=1,
               help='Evacuations of a server since its host was last heard '
                    'from after which the repair gives up on it.'),
    cfg.IntOpt('repair_evacuate_interval', default=600, min=60,
               help='Seconds after an evacuation of a server before it is '
                    'evacuated again if it is still on the host.'),
    cfg.IntOpt('cluster_repair_replace_timeout', default=3600, min=60,
               help='Seconds a replacement has to remove the lost member '
                    'and add the new one before it is given up and told '
                    'as an error.'),
    cfg.IntOpt('cluster_repair_breaker', default=3, min=0,
               help='More clusters than this with a lost member within '
                    'cluster_repair_window seconds is an outage of the '
                    'platform, not of members: no member is replaced '
                    'until fewer are. Counted by each task manager for the '
                    'clusters it watches.'),
    cfg.IntOpt('cluster_repair_window', default=900, min=60,
               help='Seconds over which cluster_repair_breaker counts.'),
    cfg.IntOpt('cluster_recovery_workers', default=16, min=1,
               help='Clusters the task manager looks at at a time: a look '
                    'waits on the members of the cluster, up to their '
                    'timeout when one is gone.'),
    cfg.IntOpt('cluster_recovery_coverage', default=2, min=1,
               help='Task manager replicas that watch each cluster at once, '
                    'chosen by rendezvous hashing among the replicas '
                    'registered on the [coordination] backend; all of them '
                    'act, and the cluster\'s recovery task keeps them from '
                    'acting twice. With that many replicas or fewer, every '
                    'replica watches every cluster.'),
    cfg.IntOpt('cluster_recovery_slots', default=0, min=0,
               help='Named slots the task manager replicas hold on the '
                    '[coordination] backend, one each: a replica is a '
                    'member of the recovery group under its slot\'s name '
                    'and serves that name over RPC, so trove-conductor '
                    'sends each cluster event only to the '
                    'cluster_recovery_coverage replicas that watch the '
                    'cluster instead of to every replica. At most this '
                    'many replicas take part in recovery; one beyond waits '
                    'for a free slot. 0: every event goes to every task '
                    'manager, as before.'),
    cfg.IntOpt('cluster_event_forward_interval', default=30, min=0,
               help='Seconds during which trove-conductor forwards one '
                    'report of a kind per cluster to the task managers: '
                    'the same kind for the same cluster from any member is '
                    'dropped until then (a task manager looks at every '
                    'member on any report). A different kind and a write '
                    'lease request always pass. 0 forwards every report.'),
    cfg.IntOpt('cluster_event_coalesce', default=5, min=0,
               help='Seconds between two looks of the task manager at one '
                    'cluster: the reports of its members within that time '
                    'make one look.'),
    cfg.StrOpt('cluster_default_locality', default='anti-affinity',
               choices=constants.VALID_LOCALITIES + ('',),
               help='Default Nova server group policy for the members of a '
                    'new cluster, when the request gives no locality. The '
                    'strict policies need one host per member, and one more '
                    'for each member a cluster grows by; on a small cloud '
                    'soft-anti-affinity places members as far apart as the '
                    'hosts allow. Empty: no server group unless the request '
                    'asks for one.'),
    cfg.StrOpt('datastore_manager', default=None,
               help='Manager class in the Guest Agent, set up by the '
                    'Taskmanager on instance provision.'),
    cfg.StrOpt('datastore_version', default=None,
               help='The guest datastore version that is set by the '
                    'Taskmanager during instance provision.'),
    cfg.StrOpt('block_device_mapping', default='vdb',
               help='Block device to map onto the created instance.'),
    cfg.IntOpt('server_delete_time_out', default=60,
               help='Maximum time (in seconds) to wait for a server delete. '
                    'An instance whose server takes longer is finished by '
                    'the look every delete_retry_interval.'),
    cfg.IntOpt('delete_retry_interval', default=60, min=0,
               help='Seconds between two looks of a task manager for the '
                    'instances and clusters whose delete was begun and is '
                    'not finished: what is left of them (the server, the '
                    'volumes, the message queues) is deleted again, and '
                    'they are deleted once it is gone. 0 turns it off: such '
                    'an instance has to be deleted again.'),
    cfg.IntOpt('delete_stuck_after', default=60 * 30, min=0,
               help='Seconds after which a delete that is not finished is '
                    'logged as an error at every look, and recorded as the '
                    'fault of the instance. It is still tried again.'),
    cfg.IntOpt('volume_time_out', default=60,
               help='Maximum time (in seconds) to wait for a volume attach.'),
    cfg.IntOpt('reboot_time_out', default=60 * 2,
               help='Maximum time (in seconds) to wait for a server reboot.'),
    cfg.IntOpt('dns_time_out', default=60 * 2,
               help='Maximum time (in seconds) to wait for a DNS entry add.'),
    cfg.IntOpt('resize_time_out', default=60 * 15,
               help='Maximum time (in seconds) to wait for a server resize.'),
    cfg.IntOpt('revert_time_out', default=60 * 10,
               help='Maximum time (in seconds) to wait for a server resize '
                    'revert.'),
    cfg.IntOpt('cluster_delete_time_out', default=60 * 3,
               help='Maximum time (in seconds) to wait for a cluster delete.'),
    cfg.ListOpt('root_grant', default=['ALL'],
                help="Permissions to grant to the 'root' user."),
    cfg.BoolOpt('root_grant_option', default=True,
                help="Assign the 'root' user GRANT permissions."),
    cfg.IntOpt('http_get_rate', default=200,
               help="Maximum number of HTTP 'GET' requests (per minute)."),
    cfg.IntOpt('http_post_rate', default=200,
               help="Maximum number of HTTP 'POST' requests (per minute)."),
    cfg.IntOpt('http_delete_rate', default=200,
               help="Maximum number of HTTP 'DELETE' requests (per minute)."),
    cfg.IntOpt('http_put_rate', default=200,
               help="Maximum number of HTTP 'PUT' requests (per minute)."),
    cfg.IntOpt('http_mgmt_post_rate', default=200,
               help="Maximum number of management HTTP 'POST' requests "
                    "(per minute)."),
    cfg.BoolOpt('hostname_require_valid_ip', default=True,
                help='Require user hostnames to be valid IP addresses.',
                deprecated_name='hostname_require_ipv4'),
    cfg.BoolOpt('trove_security_groups_support', default=True,
                help='Whether Trove should add Security Groups on create.'),
    cfg.StrOpt('trove_security_group_name_prefix', default='trove_sg',
               help='Prefix to use when creating Security Groups.'),
    cfg.StrOpt('trove_security_group_rule_cidr', default='0.0.0.0/0',
               help='CIDR to use when creating Security Group Rules.'),
    cfg.StrOpt('trove_security_group_rule_cidr_v6', default='::/0',
               help='IPv6 CIDR to use, next to '
                    'trove_security_group_rule_cidr, when creating the '
                    'Security Group Rules of an instance created without '
                    'allowed CIDRs. Empty for none: the database is then '
                    'not reachable over IPv6 by default.'),
    cfg.BoolOpt('trove_security_group_rule_cidr_v6_public_only',
                default=False,
                help='Give the rules of trove_security_group_rule_cidr_v6 '
                     'only to a public instance (access is_public). A '
                     'private one is let in over IPv6 from the IPv6 subnets '
                     'of its user network instead: on a cloud whose tenant '
                     'IPv6 subnets are globally routed, ::/0 would put '
                     'every database on the Internet, where IPv4 needs a '
                     'floating IP for that.'),
    cfg.IntOpt('trove_api_workers',
               help='Number of workers for the API service. The default will '
               'be the number of CPUs available.'),
    cfg.IntOpt('usage_sleep_time', default=5,
               help='Time to sleep during the check for an active Guest.'),
    cfg.StrOpt('region', default='LOCAL_DEV',
               help='The region this service is located.'),
    cfg.StrOpt('backup_runner',
               default='trove.guestagent.backup.backup_types.InnoBackupEx',
               help='Runner to use for backups.',
               deprecated_for_removal=True),
    cfg.DictOpt('backup_runner_options', default={},
                help='Additional options to be passed to the backup runner.',
                deprecated_for_removal=True),
    cfg.BoolOpt('verify_swift_checksum_on_restore', default=True,
                help='Enable verification of Swift checksum before starting '
                'restore. Makes sure the checksum of original backup matches '
                'the checksum of the Swift backup file.'),
    cfg.BoolOpt('verify_replica_volume_size', default=True,
                help='Require the replica volume size to be greater than '
                'or equal to the size of the master volume '
                'during replica creation.'),
    cfg.StrOpt('storage_strategy', default='swift',
               help="Default strategy to store backups."),
    cfg.StrOpt('storage_namespace',
               default='trove.common.strategies.storage.swift',
               help='Namespace to load the default storage strategy from.',
               deprecated_for_removal=True),
    cfg.StrOpt('backup_swift_container', default='database_backups',
               help='Swift container to put backups in.'),
    cfg.BoolOpt('backup_use_gzip_compression', default=True,
                help='Compress backups using gzip.',
                deprecated_for_removal=True,
                deprecated_since=versionutils.deprecated.VICTORIA,
                deprecated_reason='Backup data compression is enabled by '
                                  'default. This option is ignored.'),
    cfg.BoolOpt(
        'backup_use_openssl_encryption', default=True,
        help='Encrypt backups using OpenSSL.',
        deprecated_for_removal=True,
        deprecated_since=versionutils.deprecated.VICTORIA,
        deprecated_reason='Trove should not encrypt backup data on '
                          'behalf of the user. This option is ignored.'
    ),
    cfg.StrOpt(
        'backup_aes_cbc_key', default='', secret=True,
        help='Default OpenSSL aes_cbc key for decrypting backup data created '
             'prior to Victoria.',
        deprecated_for_removal=True,
        deprecated_since=versionutils.deprecated.VICTORIA,
        deprecated_reason='This option is only for backward compatibility. '
                          'Backups created after Victoria are not encrypted '
                          'any more.'
    ),
    cfg.IntOpt('backup_chunk_size', default=2 ** 16,
               help='Chunk size (in bytes) to stream to the Swift container. '
               'This should be in multiples of 128 bytes, since this is the '
               'size of an md5 digest block allowing the process to update '
               'the file checksum during streaming. '
               'See: http://stackoverflow.com/questions/1131220/'),
    cfg.IntOpt('backup_segment_max_size', default=2 * (1024 ** 3),
               help='Maximum size (in bytes) of each segment of the backup '
               'file.'),
    cfg.StrOpt('remote_dns_client',
               default='trove.common.clients.dns_client',
               help='Client to send DNS calls to.'),
    cfg.StrOpt('remote_guest_client',
               default='trove.common.clients.guest_client',
               help='Client to send Guest Agent calls to.'),
    cfg.StrOpt('remote_nova_client',
               default='trove.common.clients_admin.nova_client_trove_admin',
               help='Client to send Nova calls to.'),
    cfg.StrOpt('remote_neutron_client',
               default='trove.common.clients_admin.neutron_client_trove_admin',
               help='Client to send Neutron calls to.'),
    cfg.StrOpt('remote_cinder_client',
               default='trove.common.clients_admin.cinder_client_trove_admin',
               help='Client to send Cinder calls to.'),
    cfg.StrOpt('remote_swift_client',
               default='trove.common.clients.swift_client',
               help='Client to send Swift calls to.'),
    cfg.StrOpt('remote_trove_client',
               default='trove.common.trove_remote.trove_client',
               help='Client to send Trove calls to.'),
    cfg.StrOpt('remote_glance_client',
               default='trove.common.clients_admin.glance_client_trove_admin',
               help='Client to send Glance calls to.'),
    cfg.StrOpt('exists_notification_transformer',
               help='Transformer for exists notifications.'),
    cfg.IntOpt('exists_notification_interval', default=3600,
               help='Seconds to wait between pushing events.'),
    cfg.IntOpt('quota_notification_interval',
               help='Seconds to wait between pushing events.'),
    cfg.DictOpt('notification_service_id',
                default={'mysql': '2f3ff068-2bfb-4f70-9a9d-a6bb65bc084b',
                         'percona': 'fd1723f5-68d2-409c-994f-a4a197892a17',
                         'pxc': '75a628c3-f81b-4ffb-b10a-4087c26bc854',
                         'redis': 'b216ffc5-1947-456c-a4cf-70f94c05f7d0',
                         'keydb': '660f837d-ae0b-4eae-aa78-8ab80a64b0b8',
                         'valkey': '6108c745-b3bf-4d70-bdbb-4c31128da66a',
                         'cassandra': '459a230d-4e97-4344-9067-2a54a310b0ed',
                         'couchbase': 'fa62fe68-74d9-4779-a24e-36f19602c415',
                         'mongodb': 'c8c907af-7375-456f-b929-b637ff9209ee',
                         'postgresql': 'ac277e0d-4f21-40aa-b347-1ea31e571720',
                         'couchdb': 'f0a9ab7b-66f7-4352-93d7-071521d44c7c',
                         'vertica': 'a8d805ae-a3b2-c4fd-gb23-b62cee5201ae',
                         'db2': 'e040cd37-263d-4869-aaa6-c62aa97523b5',
                         'mariadb': '7a4f82cc-10d2-4bc6-aadc-d9aacc2a3cb5'},
                help='Unique ID to tag notification events.'),
    cfg.StrOpt('network_label_regex', default='^private$',
               help='Regular expression to match Trove network labels.',
               deprecated_for_removal=True),
    cfg.StrOpt('ip_regex', default=None,
               help='List IP addresses that match this regular expression.'),
    cfg.StrOpt('black_list_regex', default=None,
               help='Exclude IP addresses that match this regular '
                    'expression.'),
    cfg.StrOpt('cloudinit_location', default='/etc/trove/cloudinit',
               help='Path to folder with cloudinit scripts.'),
    cfg.StrOpt('injected_config_location', default='/etc/trove/conf.d',
               help='Path to folder on the Guest where config files will be '
                    'injected during instance creation.'),
    cfg.StrOpt('injected_config_owner', default='ubuntu',
               help='Owner of the Guest Agent directory and files to be '
                    'injected during instance creation.'),
    cfg.StrOpt('injected_config_group', default='root',
               help='Group of the Guest Agent directory and files to be '
                    'injected during instance creation.'),
    cfg.StrOpt('guest_config',
               default='/etc/trove/trove-guestagent.conf',
               help='Path to the Guest Agent config file to be injected '
                    'during instance creation.'),
    cfg.ListOpt('guest_message_partitions', default=[],
                help='Names of the guest message partitions besides the '
                     'default one. A partition is a RabbitMQ broker of its '
                     'own for guest agents: new instances are placed on the '
                     'least used partition that serves their availability '
                     'zone and is not full, the control plane reaches each '
                     'guest through its partition and trove-conductor '
                     'listens on every partition. Each name has a group '
                     '[guest_message_partition_<name>] with transport_url '
                     '(how the control plane reaches the broker), '
                     'guest_transport_url (written into the guest agent '
                     'config), availability_zones, max_instances and '
                     'accepts_new. The default partition is the broker of '
                     '[DEFAULT] transport_url with the guest agent config '
                     'file as it is. Empty: one broker, as before.'),
    cfg.IntOpt('default_partition_max_instances', default=None, min=0,
               help='Most instances (cluster members and replicas included) '
                    'placed on the default guest message partition; unset '
                    'is no limit, 0 takes no new instance. How many guest '
                    'agents one broker carries depends on the broker '
                    '(nodes, storage, queue type) and on how long a node '
                    'restart may take, so it is the operator\'s to measure '
                    'and set. Only used when guest_message_partitions is '
                    'set.'),
    cfg.ListOpt('default_partition_availability_zones', default=[],
                help='Availability zones the default guest message partition '
                     'serves; empty serves any zone no other partition is '
                     'named for.'),
    cfg.BoolOpt('default_partition_accepts_new', default=True,
                help='Whether new instances may be placed on the default '
                     'guest message partition (False drains it).'),
    cfg.StrOpt('guest_info',
               default='guest_info.conf',
               help='The guest info filename found in the injected config '
                    'location.  If a full path is specified then it will '
                    'be used as the path to the guest info file'),
    cfg.DictOpt('datastore_registry_ext', default=dict(),
                help='Extension for default datastore managers. '
                     'Allows the use of custom managers for each of '
                     'the datastores supported by Trove.'),
    cfg.StrOpt('docker_bridge_network_ip', default=None,
               help='Docker bridge network IP.'),
    cfg.ListOpt('docker_insecure_registries', default=[],
                help='Docker insecure registries for image development.'),
    cfg.StrOpt('docker_log_max_size', default=None,
               help="The size at which Docker rotates the file it keeps of "
                    "a container's output on the guest's root disk (its "
                    "json-file driver's max-size, as 100m), for the "
                    "daemon.json Trove gives the guest. Without it Docker "
                    "keeps the output without a limit: a database server "
                    "that logs to its container's stderr, as PostgreSQL "
                    "does, fills the root disk in time."),
    cfg.IntOpt('docker_log_max_file', default=5, min=1,
               help="How many rotated files Docker keeps of a container's "
                    "output, when docker_log_max_size is set."),
    cfg.StrOpt('template_path', default='/etc/trove/templates/',
               help='Path which leads to datastore templates.'),
    cfg.BoolOpt('sql_query_logging', default=False,
                help='Allow insecure logging while '
                     'executing queries through SQLAlchemy.'),
    cfg.ListOpt('expected_filetype_suffixes', default=['json'],
                help='Filetype endings not to be reattached to an ID '
                     'by the utils method correct_id_with_req.'),
    cfg.ListOpt('management_networks', default=[],
                deprecated_name='default_neutron_networks',
                help='List of IDs for management networks which should be '
                     'attached to the instance regardless of what NICs '
                     'are specified in the create API call. Currently only '
                     'one management network is allowed.'),
    cfg.ListOpt('management_security_groups', default=[],
                help='List of the security group IDs that are applied on the '
                     'management port of the database instance.'),
    cfg.IntOpt('max_header_line', default=16384,
               help='Maximum line size of message headers to be accepted. '
                    'max_header_line may need to be increased when using '
                    'large tokens (typically those generated by the '
                    'Keystone v3 API with big service catalogs).'),
    cfg.StrOpt('conductor_manager', default='trove.conductor.manager.Manager',
               help='Qualified class name to use for conductor manager.'),
    cfg.StrOpt('network_driver', default='trove.network.neutron.NeutronDriver',
               help="Describes the actual network manager used for "
                    "the management of network attributes "
                    "(security groups, floating IPs, etc.)."),
    cfg.IntOpt('usage_timeout', default=60 * 30,
               help='Maximum time (in seconds) to wait for a Guest to become '
                    'active.'),
    cfg.IntOpt('restore_usage_timeout', default=60 * 60,
               help='Maximum time (in seconds) to wait for a Guest instance '
                    'restored from a backup to become active.'),
    cfg.IntOpt('cluster_usage_timeout', default=36000,
               help='Maximum time (in seconds) to wait for a cluster to '
                    'become active.'),
    cfg.StrOpt('module_aes_cbc_key', default='module_aes_cbc_key',
               help='OpenSSL aes_cbc key for module encryption.'),
    cfg.ListOpt('module_types', default=['ping', 'new_relic_license',
                                         'vertica_license', 'db2_license'],
                help='A list of module types supported. A module type '
                     'corresponds to the name of a ModuleDriver.'),
    cfg.IntOpt('module_reapply_max_batch_size', default=50,
               help='The maximum number of instances to reapply a module to '
                    'at the same time.'),
    cfg.IntOpt('module_reapply_min_batch_delay', default=2,
               help='The minimum delay (in seconds) between subsequent '
                    'module batch reapply executions.'),
    cfg.StrOpt('guest_log_container_name',
               default='database_logs',
               help='Name of container that stores guest log components.'),
    cfg.IntOpt('guest_log_limit', default=1000000,
               help='Maximum size of a chunk saved in guest log container.'),
    cfg.IntOpt('guest_log_expiry', default=2592000,
               help='Expiry (in seconds) of objects in guest log container.'),
    cfg.IntOpt('instance_cache_size', default=10000, min=1,
               help='Instances whose RPC encryption key and guest message '
                    'partition each control plane process keeps in memory '
                    '(neither changes once the instance exists). A guest '
                    'client is made for every instance the process talks '
                    'to, and each needs both.'),
    cfg.BoolOpt('enable_secure_rpc_messaging', default=True,
                help='Should RPC messaging traffic be secured by encryption.'),
    cfg.StrOpt('taskmanager_rpc_encr_key',
               default='bzH6y0SGmjuoY0FNSTptrhgieGXNDX6PIhvz',
               help='Key (OpenSSL aes_cbc) for taskmanager RPC encryption.'),
    cfg.StrOpt('inst_rpc_key_encr_key',
               default='emYjgHFqfXNB1NGehAFIUeoyw4V4XwWHEaKP',
               help='Key (OpenSSL aes_cbc) to encrypt instance keys in DB.'),
    cfg.StrOpt('instance_rpc_encr_key',
               help='Key (OpenSSL aes_cbc) for instance RPC encryption.'),
    cfg.StrOpt('database_service_uid', default='1001',
               help='The UID(GID) of database service user.'),
    cfg.ListOpt('reserved_network_cidrs', default=[],
                help='Network CIDRs reserved for Trove guest instance '
                     'management.'),
    cfg.BoolOpt(
        'online_volume_resize', default=True,
        help='If online volume resize is supported.'),
    cfg.BoolOpt(
        'enable_volume_az', default=False,
        help='If true create the volume in the same availability-zone as the '
             'instance'),
    cfg.StrOpt(
        'replica_snapshot_driver',
        choices=['cinder', 'swift'],
        help='by default, this is the same as storage_strategy. it may be '
             'useful to set to different driver to avoid the limitation of '
             'backup drivers. for example, we can set to cinder when '
             'storage_strate is swift to increase the backup speed, and '
             'set to swift when storage_strate is cinder to support backup '
             'cross az or region'),
]

# Mysql
mysql_group = cfg.OptGroup(
    'mysql', title='MySQL options',
    help="Oslo option group designed for MySQL datastore")


def _backup_tool_image_opt(sample):
    """Where the backup container finds the datastore's own backup tools.

    The backup image then carries no tool of the datastore (one image
    serves every version), and runs the tools in containers of this image.
    """
    return cfg.StrOpt(
        'backup_tool_image',
        sample_default=sample,
        help='The docker image the backup and restore tools of the '
             'datastore (mariadb-backup, xtrabackup, pg_basebackup, '
             'mongodump) run in, a container per command started by the '
             'backup container, which then needs no tool of the datastore. '
             'Without a tag the datastore version is the tag, or failing '
             'that its major version, as for backup_docker_image. The '
             'database image itself serves where it has the tools. Unset, '
             'the tools run in the backup container, from '
             'backup_docker_image.')


mysql_opts = [
    cfg.StrOpt('database_service_uname', default='database',
               help='The name of database service user.'),
    cfg.StrOpt('database_service_uid',
               help='The UID of database service user.'),
    cfg.StrOpt('database_service_gid',
               help='The GID of database service user.'),
    cfg.BoolOpt('icmp', default=False,
                help='Whether to permit ICMP.',
                deprecated_for_removal=True),
    cfg.ListOpt('tcp_ports', default=["3306"], item_type=ListOfPortsType,
                help='List of TCP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.ListOpt('udp_ports', default=[], item_type=ListOfPortsType,
                help='List of UDP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.StrOpt('backup_strategy', default='innobackupex',
               help='Default strategy to perform backups.',
               deprecated_name='backup_strategy',
               deprecated_group='DEFAULT'),
    cfg.StrOpt('replication_strategy', default='MysqlGTIDReplication',
               help='Default strategy for replication.'),
    cfg.StrOpt('replication_namespace',
               default='trove.guestagent.strategies.replication.mysql_gtid',
               help='Namespace to load replication strategies from.'),
    cfg.StrOpt('mount_point', default='/var/lib/mysql',
               help="Filesystem path for mounting "
                    "volumes if volume support is enabled."),
    cfg.BoolOpt('root_on_create', default=False,
                help='Enable the automatic creation of the root user for the '
                'service during instance-create. The generated password for '
                'the root user is immediately returned in the response of '
                "instance-create as the 'password' field."),
    cfg.IntOpt('usage_timeout', default=400,
               help='Maximum time (in seconds) to wait for a Guest to become '
                    'active.'),
    cfg.BoolOpt('volume_support', default=True,
                help='Whether to provision a Cinder volume for datadir.'),
    cfg.StrOpt('device_path', default='/dev/vdb',
               help='Device path for volume if volume support is enabled.'),
    cfg.StrOpt('root_controller',
               default='trove.extensions.common.service.DefaultRootController',
               help='Root controller implementation for mysql.'),
    cfg.ListOpt('ignore_users', default=['os_admin', 'root'],
                help='Users to exclude when listing users.',
                deprecated_name='ignore_users',
                deprecated_group='DEFAULT'),
    cfg.ListOpt('ignore_dbs',
                default=['mysql', 'information_schema', 'performance_schema',
                         'sys'],
                help='Databases to exclude when listing databases.',
                deprecated_name='ignore_dbs',
                deprecated_group='DEFAULT'),
    cfg.ListOpt('guest_log_exposed_logs', default=['general', 'slow_query'],
                item_type=types.String(ignore_case=True),
                help='List of Guest Logs to expose for publishing.'),
    cfg.IntOpt('guest_log_long_query_time', default=1000,
               help='The time in milliseconds that a statement must take in '
                    'in order to be logged in the slow_query log.',
               deprecated_for_removal=True,
               deprecated_reason='Will be replaced by a configuration group '
               'option: long_query_time'),
    cfg.IntOpt('default_password_length', default=36,
               help='Character length of generated passwords.'),
    cfg.StrOpt(
        'docker_image', default='mysql',
        help='Database docker image.'
    ),
    cfg.StrOpt(
        'backup_docker_image',
        sample_default='your-registry/your-repo/db-backup-mysql',
        help='The docker image used for backup and restore. Trove will uses'
             'datastore version as the image tag, for example: '
             'your-registry/your-repo/db-backup-mysql:5.7 is used for mysql'
             'datastore with version 5.7'
    ),
    _backup_tool_image_opt('your-registry/your-repo/percona-xtrabackup'),
]

# Percona
percona_group = cfg.OptGroup(
    'percona', title='Percona options',
    help="Oslo option group designed for Percona datastore")


def _build_mysql_family_datastore_opts(datastore_name, docker_image,
                                       replace=()):
    """The MySQL options, for a datastore that runs on the MySQL manager.

    The MySQL guest agent code reads its options from the group named after
    the datastore manager, so such a datastore needs every MySQL option.
    Where the images come from differs, and what ``replace`` names.
    """
    replaced = {'docker_image', 'backup_docker_image'}
    replaced.update(opt.name for opt in replace)
    opts = [opt for opt in mysql_opts if opt.name not in replaced]
    opts += list(replace)
    opts += [
        cfg.StrOpt(
            'docker_image', default=docker_image,
            help='Database docker image.'
        ),
        cfg.StrOpt(
            'backup_docker_image',
            sample_default=(
                'your-registry/your-repo/db-backup-%s' % datastore_name),
            help='The docker image used for backup and restore.'
        ),
    ]
    return opts


percona_opts = _build_mysql_family_datastore_opts(
    datastore_name='percona',
    docker_image='percona/percona-server',
)

# Percona XtraDB Cluster
pxc_group = cfg.OptGroup(
    'pxc', title='Percona XtraDB Cluster options',
    help="Oslo option group designed for Percona XtraDB Cluster datastore")
pxc_opts = _build_mysql_family_datastore_opts(
    datastore_name='pxc',
    docker_image='percona/percona-xtradb-cluster',
    replace=[
        cfg.ListOpt('tcp_ports', default=["3306", "4444", "4567", "4568"],
                    item_type=ListOfPortsType,
                    help='List of TCP ports and/or port ranges to open '
                         'in the security group (only applicable '
                         'if trove_security_groups_support is True).'),
        # clusterrepuser is the account cluster members are given by the
        # task manager; the others are created by the image.
        cfg.ListOpt('ignore_users',
                    default=['os_admin', 'root', 'clusterrepuser',
                             'clustercheck', 'monitor', 'xtrabackup'],
                    help='Users to exclude when listing users.'),
    ],
) + [
    cfg.BoolOpt('cluster_support', default=True,
                help='Enable clusters to be created and managed.'),
    cfg.IntOpt('min_cluster_member_count', default=3,
               help='Minimum number of members in PXC cluster.'),
    cfg.StrOpt('api_strategy',
               default='trove.common.strategies.cluster.experimental.'
               'galera_common.api.GaleraCommonAPIStrategy',
               help='Class that implements datastore-specific API logic.'),
    cfg.StrOpt('taskmanager_strategy',
               default='trove.common.strategies.cluster.experimental.'
               'galera_common.taskmanager.GaleraCommonTaskManagerStrategy',
               help='Class that implements datastore-specific task manager '
                    'logic.'),
    cfg.StrOpt('guestagent_strategy',
               default='trove.common.strategies.cluster.experimental.'
               'galera_common.guestagent.GaleraCommonGuestAgentStrategy',
               help='Class that implements datastore-specific Guest Agent API '
                    'logic.'),
]


# A cluster with a probe on each member and a load balancer in front: the
# guest agent watches where the member stands, keeps a ready port open on a
# member that takes writes, which the load balancer checks, and brings a
# member that fell out of the cluster back. Shared by the clusters built on
# the MySQL guest agent; a datastore names the options its earlier releases
# used with a prefix, so that a configuration with those still works.
def _cluster_option(deprecated_prefix):
    """How a cluster option of a datastore is made: under its name, and
    under the name it had (``<prefix><name without cluster_>``) when the
    datastore had another.
    """
    def deprecated(name):
        if not deprecated_prefix:
            return None
        return deprecated_prefix + name[len('cluster_'):]

    def opt(cls, name, **kwargs):
        return cls(name, deprecated_name=deprecated(name), **kwargs)
    return opt


def _with_cluster_entry(opts, deprecated_prefix=None, ready_port=3307,
                        read_port=0, load_balancer_port=3306,
                        read_load_balancer_port=0,
                        extra_load_balancer_ports=None):
    """The options of a cluster whose endpoint is a load balancer in front
    of the members that take writes (and of those that serve reads):
    the guest agent of each member watches it and opens the member's
    ready port while it does (``cluster_probe.ClusterEntry``); a
    datastore gives its ports.
    """
    opt = _cluster_option(deprecated_prefix)
    cluster = [
        opt(cfg.IntOpt, 'cluster_probe_interval', default=3,
            help='Seconds between two checks of where the member stands '
                 'in the cluster by the guest agent, which keeps the '
                 'ready port open on a member that takes writes. '
                 '0 turns the probe off.'),
        opt(cfg.IntOpt, 'cluster_probe_timeout', default=5,
            help='Seconds a check may take before the member\'s state '
                 'counts as unknown.'),
        opt(cfg.PortOpt, 'cluster_ready_port', default=ready_port,
            help='Port a member that takes writes answers on, redirected '
                 'to the database port in the database container; a load '
                 'balancer checks it.'),
        cfg.IntOpt('cluster_read_port', default=read_port, min=0, max=65535,
                   help='Port a member that serves reads (a standby that '
                        'keeps up) answers on, redirected to the database '
                        'port; the read endpoint\'s load balancer checks '
                        'it. 0: no read port.'),
        opt(cfg.IntOpt, 'cluster_ready_port_reconcile', default=20,
            help='Checks of the member between two unconditional checks '
                 'that the ready port is as it should be.'),
        cfg.BoolOpt('cluster_load_balancer', default=True,
                    help='Put a load balancer in front of the members of a '
                         'cluster, on their subnet: the cluster\'s endpoint, '
                         'sending to the members that take writes.'),
        cfg.PortOpt('cluster_load_balancer_port', default=load_balancer_port,
                    help='Port the load balancer of a cluster listens on.'),
        cfg.IntOpt('cluster_read_load_balancer_port',
                   default=read_load_balancer_port, min=0, max=65535,
                   help='Port the load balancer of a cluster listens on for '
                        'reads, sending to the members that serve them. '
                        '0: no read endpoint.'),
        cfg.DictOpt('cluster_load_balancer_extra_ports',
                    default=extra_load_balancer_ports or {},
                    help='More endpoints of a cluster, by name: the load '
                         'balancer listens on the port and sends to every '
                         'member on the same port (a service each member '
                         'runs, such as a Redis sentinel), shown in the '
                         'cluster as <name>.'),
        cfg.BoolOpt('cluster_events', default=True,
                    help='Tell the control plane, through the conductor, of '
                         'every change of the member\'s cluster state, and '
                         'again every cluster_event_interval seconds while '
                         'the member is not where it should be; a '
                         'PostgreSQL primary without a standby asks for its '
                         'write lease the same way. Off: the task manager '
                         'only finds out by its scan.'),
        cfg.IntOpt('cluster_event_interval', default=60, min=1,
                   help='Seconds between two reports of a member that stays '
                        'in an abnormal state, so that a lost report heals '
                        'itself.'),
        cfg.IntOpt('cluster_event_min_interval', default=5, min=0,
                   help='At most one report per this many seconds: a member '
                        'whose state flaps reports its latest state once '
                        'the gap has passed.'),
    ]
    names = {opt.name for opt in cluster}
    return [opt for opt in opts if opt.name not in names] + cluster


def _with_cluster_probe_and_entry(opts, deprecated_prefix=None,
                                  needs_all=False, ready_port=3307,
                                  read_port=0, load_balancer_port=3306,
                                  read_load_balancer_port=0,
                                  recovery_grace=60):
    """The options of a cluster whose members run the cluster probe and
    whose endpoint is a load balancer: the entry's, and those of bringing
    a member back; a datastore gives its ports and the grace its recovery
    waits.
    """
    opts = _with_cluster_entry(
        opts, deprecated_prefix=deprecated_prefix, ready_port=ready_port,
        read_port=read_port, load_balancer_port=load_balancer_port,
        read_load_balancer_port=read_load_balancer_port)
    opt = _cluster_option(deprecated_prefix)
    cluster = [
        opt(cfg.IntOpt, 'cluster_recovery_grace', default=recovery_grace,
            help='Seconds a member of a complete cluster stays out of the '
                 'cluster before the guest agent tries to bring it back.'),
        opt(cfg.IntOpt, 'cluster_recovery_interval', default=30,
            help='Seconds between two tries to bring a member back into '
                 'the cluster.'),
        opt(cfg.IntOpt, 'cluster_peer_timeout', default=3,
            help='Seconds to wait for a peer when asking where it '
                 'stands.'),
        opt(cfg.BoolOpt, 'cluster_auto_bootstrap', default=True,
            help='Form the cluster again by itself after every member '
                 'went down, from the member that holds every transaction '
                 'a majority holds. Off: a member only rejoins a cluster '
                 'that is up.'),
        opt(cfg.BoolOpt, 'cluster_bootstrap_needs_all_members',
            default=needs_all,
            help='Form the cluster again only when every member answers, '
                 'instead of a majority. A cluster goes on committing '
                 'after members leave it on purpose, so a majority may '
                 'lack what the last member to leave holds: every member '
                 'is needed, unless one of them was the last to leave '
                 '(Galera marks it with safe_to_bootstrap).'),
        opt(cfg.IntOpt, 'cluster_bootstrap_jitter', default=5,
            help='Up to this many seconds of waiting before forming the '
                 'cluster again, against two members doing it at once.'),
        opt(cfg.IntOpt, 'cluster_recovery_timeout', default=3600,
            help='Seconds the member told to form the cluster again has '
                 'to bring a primary component up before the task manager '
                 'looks at the cluster anew.'),
        cfg.IntOpt('cluster_fence_grace', default=15,
                   help='Seconds a member that takes writes goes on without '
                        'any member following it before it closes its '
                        'ready port, for a datastore whose members fence '
                        'themselves.'),
        cfg.IntOpt('cluster_failover_force_after', default=0,
                   help='Seconds after which the task manager fails a '
                        'cluster over to the best member here although not '
                        'every member needed has answered. 0: never.'),
    ]
    names = {opt.name for opt in cluster}
    return [opt for opt in opts if opt.name not in names] + cluster


# A cluster that heals itself (the datastore fails over and catches up on
# its own) with a watch on each member: the guest agent tells the control
# plane what the member sees of its cluster, and the task manager records
# the cluster's health (HEALTHY, DEGRADED, DOWN) for the API to show.
def _cluster_health_opts():
    """How the task manager asks the members of a datastore's clusters
    what they see of them (``common.health.HealthWatch``).
    """
    return [
        cfg.IntOpt('cluster_health_timeout', default=30, min=1,
                   help='Seconds the task manager waits for a member to '
                        'tell what it sees of its cluster.'),
        cfg.IntOpt('cluster_health_interval', default=120, min=10,
                   help='Seconds between two looks of the task manager at '
                        'a cluster that is not healthy, until it is.'),
    ]


def _with_cluster_watch(opts, probe_timeout=20, probe_interval=30):
    """The options of the watch on each member of a datastore's clusters
    (``trove.guestagent.common.cluster_probe.ClusterWatch``).
    """
    watch = [
        cfg.IntOpt('cluster_probe_interval', default=probe_interval, min=0,
                   help='Seconds between two looks of the guest agent at '
                        'what the member sees of its cluster. 0 turns the '
                        'watch off.'),
        cfg.IntOpt('cluster_probe_timeout', default=probe_timeout, min=1,
                   help='Seconds a look may take before the member\'s '
                        'state counts as unknown.'),
        cfg.BoolOpt('cluster_events', default=True,
                    help='Tell the control plane, through the conductor, '
                         'when the member sees its cluster short of '
                         'members or not serving, and again every '
                         'cluster_event_interval seconds while it lasts, '
                         'and when it is whole again. Off: the task manager '
                         'only finds out by its scan.'),
        cfg.IntOpt('cluster_event_interval', default=300, min=1,
                   help='Seconds between two reports while the member sees '
                        'its cluster not whole, so that a lost report heals '
                        'itself.'),
        cfg.IntOpt('cluster_event_min_interval', default=5, min=0,
                   help='At most one report per this many seconds.'),
    ] + _cluster_health_opts()
    names = {opt.name for opt in watch}
    return [opt for opt in opts if opt.name not in names] + watch


def _with_cluster_strategy(opts, package, class_prefix, min_members=3,
                           tcp_ports=(), root_controller=None):
    """The options that make a datastore's clusters available: the
    strategy classes of ``trove.common.strategies.cluster.experimental.
    <package>`` named ``<class_prefix>{API,TaskManager,GuestAgent}Strategy``,
    the member count a cluster needs, the ports its members talk to each
    other on, and the root controller.
    """
    base = 'trove.common.strategies.cluster.experimental.%s.' % package
    strategy = [
        cfg.BoolOpt('cluster_support', default=True,
                    help='Enable clusters to be created and managed.'),
        cfg.IntOpt('min_cluster_member_count', default=min_members,
                   help='Minimum number of members in a cluster.'),
        cfg.ListOpt('cluster_tcp_ports', default=list(tcp_ports),
                    item_type=ListOfPortsType,
                    help='TCP ports the members of a cluster talk to each '
                         'other on, opened in their security group as '
                         'well, besides tcp_ports: the ready ports a member '
                         'answers on.'),
        cfg.StrOpt('api_strategy',
                   default=base + 'api.%sAPIStrategy' % class_prefix,
                   help='Class that implements datastore-specific API '
                        'logic.'),
        cfg.StrOpt('taskmanager_strategy',
                   default=base + 'taskmanager.%sTaskManagerStrategy'
                   % class_prefix,
                   help='Class that implements datastore-specific task '
                        'manager logic.'),
        cfg.StrOpt('guestagent_strategy',
                   default=base + 'guestagent.%sGuestAgentStrategy'
                   % class_prefix,
                   help='Class that implements datastore-specific Guest '
                        'Agent API logic.'),
    ]
    if root_controller:
        strategy.append(
            cfg.StrOpt('root_controller', default=root_controller,
                       help='Root controller implementation.'))
    names = {opt.name for opt in strategy}
    return [opt for opt in opts if opt.name not in names] + strategy


# MySQL Group Replication, for MySQL and Percona Server: a group of three or
# more members, one of them writable (single-primary) or all of them
# (multi-primary), as the tenant chooses when creating the cluster. Added
# after the Percona XtraDB Cluster options are built from the MySQL ones,
# so that PXC keeps its Galera clusters.
def _with_group_replication(opts):
    # Every member too: a group goes on committing after members leave it
    # on purpose, so a majority may lack what the last member held.
    opts = _with_cluster_probe_and_entry(
        opts, deprecated_prefix='group_replication_', needs_all=True)
    # Root of a cluster is enabled on a writable member; a single
    # instance is served as before.
    opts = _with_cluster_strategy(
        opts, 'group_replication', 'GroupReplication', min_members=3,
        # The group communication port, and the ready port a member that
        # takes writes answers on.
        tcp_ports=["33061", "3307"],
        root_controller='trove.extensions.mysql.service.'
                        'ClusterWriterRootController')
    group_replication = [
        # clusterrepuser is the account the members recover with.
        cfg.ListOpt('ignore_users',
                    default=['os_admin', 'root', 'clusterrepuser'],
                    help='Users to exclude when listing users.'),
    ] + _cluster_health_opts()
    names = {opt.name for opt in group_replication}
    return [opt for opt in opts if opt.name not in names] + group_replication


mysql_opts = _with_group_replication(mysql_opts)
percona_opts = _with_group_replication(percona_opts)


# A Galera cluster (Percona XtraDB Cluster, MariaDB): the probe, the ready
# port and the load balancer of the shared layer, with the ready port open
# in the security group of the members. The writer mode is the tenant's,
# with the extended property writer_mode.
def _with_galera_cluster(opts):
    galera = [
        cfg.ListOpt('cluster_tcp_ports', default=["3307"],
                    item_type=ListOfPortsType,
                    help='TCP ports opened in the security group of the '
                         'members of a cluster, besides tcp_ports: the '
                         'ready port a member that takes writes answers '
                         'on.'),
        # Root of a cluster is enabled on a member that takes writes and
        # replicated; the default controller refuses clusters.
        cfg.StrOpt('root_controller',
                   default='trove.extensions.mysql.service.'
                   'ClusterWriterRootController',
                   help='Root controller implementation.'),
    ] + _cluster_health_opts()
    names = {opt.name for opt in galera}
    return _with_cluster_probe_and_entry(
        [opt for opt in opts if opt.name not in names],
        needs_all=True) + galera


pxc_opts = _with_galera_cluster(pxc_opts)


# KeyDB / Valkey / Redis
def _build_redis_family_datastore_opts(
    datastore_name,
    backup_strategy,
    replication_strategy,
    replication_namespace,
    docker_image,
):
    group = cfg.OptGroup(
        datastore_name,
        title=f'{datastore_name.capitalize()} options',
        help=f"Oslo option group designed for "
             f"{datastore_name.capitalize()} datastore",
    )

    opts = [
        cfg.StrOpt(
            'database_service_uname',
            default='database',
            help='The name of database service user.',
        ),
        cfg.StrOpt(
            'database_service_uid',
            help='The UID of database service user.',
        ),
        cfg.StrOpt(
            'database_service_gid',
            help='The GID of database service user.',
        ),
        cfg.BoolOpt(
            'icmp',
            default=False,
            help='Whether to permit ICMP.',
            deprecated_for_removal=True,
        ),
        cfg.ListOpt(
            'tcp_ports',
            default=["6379", "6380"],
            item_type=ListOfPortsType,
            help='List of TCP ports and/or port ranges to open '
                 'in the security group (only applicable '
                 'if trove_security_groups_support is True).',
        ),
        cfg.ListOpt(
            'udp_ports',
            default=[],
            item_type=ListOfPortsType,
            help='List of UDP ports and/or port ranges to open '
                 'in the security group (only applicable '
                 'if trove_security_groups_support is True).',
        ),
        cfg.ListOpt(
            'cluster_tcp_ports',
            default=["16379", "26379", "6380", "6381"],
            item_type=ListOfPortsType,
            help='TCP ports the members of a cluster talk to each other on, '
                 'opened in their security group as well: the cluster bus '
                 '(client port + 10000) of a Redis Cluster; the sentinel and '
                 'the ready and read ports the load balancer checks, of a '
                 'cluster of the sentinel topology.',
        ),
        cfg.StrOpt(
            'backup_strategy',
            default=backup_strategy,
            help='Default strategy to perform backups.',
            deprecated_name='backup_strategy',
            deprecated_group='DEFAULT',
        ),
        cfg.StrOpt(
            'replication_strategy',
            default=replication_strategy,
            help='Default strategy for replication.',
        ),
        cfg.StrOpt(
            'replication_namespace',
            default=replication_namespace,
            help='Namespace to load replication strategies from.',
        ),
        cfg.StrOpt(
            'mount_point',
            default=('/var/lib/%s' % datastore_name),
            help='Filesystem path for mounting '
                 'volumes if volume support is enabled.',
        ),
        cfg.BoolOpt(
            'volume_support',
            default=True,
            help='Whether to provision a Cinder volume for datadir.',
        ),
        cfg.StrOpt(
            'device_path',
            default='/dev/vdb',
            help='Device path for volume if volume support is enabled.',
        ),
        cfg.StrOpt(
            'root_controller',
            # Redis' own: it enables root on an instance's replicas too and
            # on every member of a cluster, whose ACL users are their own.
            default='trove.extensions.redis.service.RedisRootController',
            help='Root controller implementation for redis.'
        ),
        cfg.ListOpt(
            'ignore_users',
            default=['os_admin', 'default', 'replicator', 'clusteradmin']
        ),
        cfg.StrOpt(
            'guest_log_exposed_logs',
            default='',
            help='List of Guest Logs to expose for publishing.',
        ),
        cfg.IntOpt(
            'default_password_length',
            default=36,
            help='Character length of generated passwords.',
        ),
        cfg.ListOpt(
            'user_acl_categories',
            default=["+@read", "+@write", "+@keyspace", "+@connection"],
            help='ACL groups list applied for non-root users'
        ),
        cfg.StrOpt(
            'docker_image',
            default=docker_image,
            help='Database docker image.',
        ),
        cfg.StrOpt(
            'backup_docker_image',
            sample_default=(
                'your-registry/your-repo/db-backup-'
                f'{datastore_name}'
            ),
            help='The docker image used for backup and restore.',
        ),
    ]

    return group, opts


keydb_group, keydb_opts = _build_redis_family_datastore_opts(
    datastore_name='keydb',
    backup_strategy='keydbbackup',
    replication_strategy='KeyDBSyncReplication',
    replication_namespace=(
        'trove.guestagent.strategies.replication.keydb'
    ),
    docker_image='eqalpha/keydb',
)


valkey_group, valkey_opts = _build_redis_family_datastore_opts(
    datastore_name='valkey',
    backup_strategy='valkeybackup',
    replication_strategy='ValKeySyncReplication',
    replication_namespace=(
        'trove.guestagent.strategies.replication.valkey'
    ),
    docker_image='valkey/valkey',
)

redis_group, redis_opts = _build_redis_family_datastore_opts(
    datastore_name='redis',
    backup_strategy='redisbackup',
    replication_strategy='RedisSyncReplication',
    replication_namespace=(
        'trove.guestagent.strategies.replication.redis'
    ),
    docker_image='redis',
)


# Redis Cluster: every member is a master holding a share of the 16384
# hash slots; growing rebalances slots onto the new members, shrinking
# moves them off the leaving ones first. Valkey and KeyDB speak the same
# cluster protocol, and their CLIs' --cluster works as redis-cli's does,
# so they run on the same strategies. KeyDB 6.3 is Redis 6.2: it has no
# CLUSTER ADDSLOTSRANGE, which the guest does not use.
def _redis_cluster_opts():
    return [
        cfg.BoolOpt('cluster_support', default=True,
                    help='Enable clusters to be created and managed.'),
        cfg.StrOpt('api_strategy',
                   default='trove.common.strategies.cluster.experimental.'
                   'redis.api.RedisAPIStrategy',
                   help='Class that implements datastore-specific API '
                        'logic.'),
        cfg.StrOpt('taskmanager_strategy',
                   default='trove.common.strategies.cluster.experimental.'
                   'redis.taskmanager.RedisTaskManagerStrategy',
                   help='Class that implements datastore-specific task '
                        'manager logic.'),
        cfg.StrOpt('guestagent_strategy',
                   default='trove.common.strategies.cluster.experimental.'
                   'redis.guestagent.RedisGuestAgentStrategy',
                   help='Class that implements datastore-specific Guest '
                        'Agent API logic.'),
        # A Redis Cluster counts its members by its masters and replicas
        # (replica_groups); a cluster of the sentinel topology needs a
        # majority of its sentinels to agree on a primary.
        cfg.IntOpt('min_cluster_member_count', default=3,
                   help='Minimum number of members in a cluster of the '
                        'sentinel topology.'),
    ]


redis_opts += _redis_cluster_opts()
valkey_opts += _redis_cluster_opts()
keydb_opts += _redis_cluster_opts()


# A cluster of the sentinel topology has an endpoint, a load balancer in
# front of the primary's ready port, a read endpoint in front of the
# replicas that keep up, and the sentinels'; its members watch it every
# few seconds, as its primary may change any moment.
def _with_redis_family_clusters(opts):
    opts = _with_cluster_entry(
        opts, ready_port=6380, read_port=6381, load_balancer_port=6379,
        read_load_balancer_port=6380,
        extra_load_balancer_ports={'sentinel_endpoint': 26379})
    return _with_cluster_watch(opts, probe_timeout=10, probe_interval=3)


redis_opts = _with_redis_family_clusters(redis_opts)
valkey_opts = _with_redis_family_clusters(valkey_opts)
keydb_opts = _with_redis_family_clusters(keydb_opts)

# Cassandra
cassandra_group = cfg.OptGroup(
    'cassandra', title='Cassandra options',
    help="Oslo option group designed for Cassandra datastore")
cassandra_opts = [
    cfg.StrOpt('database_service_uname', default='database',
               help='The name of database service user.'),
    cfg.StrOpt('database_service_uid', default='999',
               help='The UID of database service user.'),
    cfg.StrOpt('database_service_gid', default='999',
               help='The GID of database service user.'),
    cfg.BoolOpt('icmp', default=False,
                help='Whether to permit ICMP.',
                deprecated_for_removal=True),
    cfg.ListOpt('tcp_ports', default=["7000", "7001", "9042"],
                item_type=ListOfPortsType,
                help='List of TCP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.ListOpt('udp_ports', default=[], item_type=ListOfPortsType,
                help='List of UDP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.StrOpt('backup_strategy', default="nodetoolsnapshot",
               help='Default strategy to perform backups.',
               deprecated_name='backup_strategy',
               deprecated_group='DEFAULT'),
    cfg.StrOpt('replication_strategy', default=None,
               help='Default strategy for replication.'),
    cfg.StrOpt('mount_point', default='/var/lib/cassandra',
               help="Filesystem path for mounting "
               "volumes if volume support is enabled."),
    cfg.BoolOpt('volume_support', default=True,
                help='Whether to provision a Cinder volume for datadir.'),
    cfg.StrOpt('device_path', default='/dev/vdb',
               help='Device path for volume if volume support is enabled.'),
    cfg.StrOpt('root_controller',
               default='trove.extensions.common.service.DefaultRootController',
               help='Root controller implementation for Cassandra.'),
    cfg.ListOpt('ignore_users', default=['os_admin'],
                help='Users to exclude when listing users.'),
    cfg.ListOpt('ignore_dbs', default=['system', 'system_auth',
                                       'system_schema', 'system_traces',
                                       'system_distributed', 'system_views',
                                       'system_virtual_schema'],
                help='Databases to exclude when listing databases.'),
    cfg.ListOpt('guest_log_exposed_logs', default=[],
                item_type=types.String(ignore_case=True),
                help='List of Guest Logs to expose for publishing.'),
    cfg.StrOpt('system_log_level',
               choices=['ALL', 'TRACE', 'DEBUG', 'INFO', 'WARN', 'ERROR'],
               default='INFO',
               help='Cassandra log verbosity.'),
    cfg.BoolOpt('cluster_support', default=True,
                help='Enable clusters to be created and managed.'),
    cfg.StrOpt('api_strategy',
               default='trove.common.strategies.cluster.experimental.'
               'cassandra.api.CassandraAPIStrategy',
               help='Class that implements datastore-specific API logic.'),
    cfg.StrOpt('taskmanager_strategy',
               default='trove.common.strategies.cluster.experimental'
               '.cassandra.taskmanager.CassandraTaskManagerStrategy',
               help='Class that implements datastore-specific task manager '
                    'logic.'),
    cfg.StrOpt('guestagent_strategy',
               default='trove.common.strategies.cluster.experimental'
               '.cassandra.guestagent.CassandraGuestAgentStrategy',
               help='Class that implements datastore-specific Guest Agent API '
                    'logic.'),
    cfg.IntOpt('default_password_length', default=36,
               help='Character length of generated passwords.'),
    cfg.BoolOpt('enable_cluster_instance_backup',
                default=False,
                help='Allows backup of single instance in the cluster.'),
    cfg.BoolOpt('enable_saslauthd', default=False,
                help='Enable the saslauth daemon.'),
    cfg.IntOpt('node_sync_time', default=60,
               help='Time (in seconds) given to a node after a state change '
               'to finish rejoining the cluster.'),
    cfg.IntOpt('node_join_timeout', default=3600, min=180,
               help='Seconds the task manager waits for a node that joins '
                    'the ring to start and bootstrap its share of the data '
                    '(the restart of a member a grow adds).'),
    cfg.IntOpt('node_remove_timeout', default=1800, min=60,
               help='Seconds the task manager waits for the ring to forget '
                    'a member that is gone for good (nodetool removenode: '
                    'the nodes that stay stream its replicas among them).'),
    cfg.BoolOpt('auto_repair', default=True,
                help='Whether the members of a cluster repair it '
                     'themselves, with the repair scheduler of Cassandra '
                     '5.0.8 and later (auto_repair in cassandra.yaml): '
                     'without repairs a node that was down for longer than '
                     'the hint window keeps stale data, and deleted data '
                     'can come back after gc_grace_seconds. Older servers '
                     'have no scheduler and are left as they are.'),
    cfg.IntOpt('auto_repair_interval', default=86400, min=3600,
               help='Seconds between two full repairs of a node by the '
                    'repair scheduler (its min_repair_interval). Keep it '
                    'well below gc_grace_seconds of the tables, 10 days '
                    'unless changed.'),
    cfg.StrOpt(
        'docker_image', default='cassandra',
        help='Database docker image.'
    ),
    cfg.StrOpt(
        'backup_docker_image',
        sample_default='your-registry/your-repo/db-backup-cassandra',
        help='The docker image used for backup and restore. Trove will uses'
             'datastore version as the image tag, for example: '
             'your-registry/your-repo/db-backup-cassandra:5.0 is used for '
             'cassandra datastore with version 5.0'
    ),
]
cassandra_opts = _with_cluster_watch(cassandra_opts, probe_timeout=30)

# Couchbase
couchbase_group = cfg.OptGroup(
    'couchbase', title='Couchbase options',
    help="Oslo option group designed for Couchbase datastore")
couchbase_opts = [
    cfg.StrOpt('database_service_uname', default='database',
               help='The name of database service user.'),
    cfg.StrOpt('database_service_uid', default='1000',
               help='The UID of database service user.'),
    cfg.StrOpt('database_service_gid', default='1000',
               help='The GID of database service user.'),
    cfg.BoolOpt('icmp', default=False,
                help='Whether to permit ICMP.',
                deprecated_for_removal=True),
    cfg.ListOpt('tcp_ports', item_type=ListOfPortsType,
                default=["8091-8093", "11207", "11210", "18091-18093"],
                help='List of TCP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.ListOpt('udp_ports', default=[], item_type=ListOfPortsType,
                help='List of UDP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.StrOpt('backup_strategy', default='couchbasebackup',
               help='Default strategy to perform backups.',
               deprecated_name='backup_strategy',
               deprecated_group='DEFAULT'),
    cfg.StrOpt('replication_strategy', default=None,
               help='Default strategy for replication.'),
    cfg.StrOpt('mount_point', default='/var/lib/couchbase',
               help="Filesystem path for mounting "
               "volumes if volume support is enabled."),
    cfg.BoolOpt('root_on_create', default=False,
                help='Enable the automatic creation of the root user for the '
                'service during instance-create. The generated password for '
                'the root user is immediately returned in the response of '
                "instance-create as the 'password' field."),
    cfg.BoolOpt('volume_support', default=True,
                help='Whether to provision a Cinder volume for datadir.'),
    cfg.StrOpt('device_path', default='/dev/vdb',
               help='Device path for volume if volume support is enabled.'),
    cfg.StrOpt('root_controller',
               default='trove.extensions.common.service.DefaultRootController',
               help='Root controller implementation for couchbase.'),
    cfg.ListOpt('guest_log_exposed_logs', default=[],
                item_type=types.String(ignore_case=True),
                help='List of Guest Logs to expose for publishing.'),
    cfg.ListOpt('ignore_users', default=['os_admin', 'root'],
                help='Users to exclude when listing users.'),
    cfg.ListOpt('ignore_dbs', default=[],
                help='Databases to exclude when listing databases.'),
    cfg.IntOpt('default_password_length', default=24, min=6, max=24,
               help='Character length of generated passwords.'),
    cfg.StrOpt(
        'docker_image', default='couchbase',
        help='Database docker image.'
    ),
    cfg.StrOpt(
        'backup_docker_image',
        sample_default='your-registry/your-repo/db-backup-couchbase',
        help='The docker image used for backup and restore. Trove will uses'
             'datastore version as the image tag, for example: '
             'your-registry/your-repo/db-backup-couchbase:community-7.6.2 '
             'is used for couchbase datastore with version community-7.6.2'
    ),
]

# MongoDB
mongodb_group = cfg.OptGroup(
    'mongodb', title='MongoDB options',
    help="Oslo option group designed for MongoDB datastore")
mongodb_opts = [
    cfg.StrOpt('database_service_uname', default='database',
               help='The name of database service user.'),
    cfg.StrOpt('database_service_uid', default='999',
               help='The UID of database service user.'),
    cfg.StrOpt('database_service_gid', default='999',
               help='The GID of database service user.'),
    cfg.BoolOpt('icmp', default=False,
                help='Whether to permit ICMP.',
                deprecated_for_removal=True),
    cfg.ListOpt('tcp_ports', default=["27017", "27019"],
                item_type=ListOfPortsType,
                help='List of TCP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.ListOpt('udp_ports', default=[], item_type=ListOfPortsType,
                help='List of UDP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.StrOpt('backup_strategy', default='mongodump',
               help='Default strategy to perform backups.',
               deprecated_name='backup_strategy',
               deprecated_group='DEFAULT'),
    cfg.StrOpt('replication_strategy', default=None,
               help='Default strategy for replication.'),
    cfg.StrOpt('mount_point', default='/var/lib/mongodb',
               help="Filesystem path for mounting "
               "volumes if volume support is enabled."),
    cfg.BoolOpt('volume_support', default=True,
                help='Whether to provision a Cinder volume for datadir.'),
    cfg.StrOpt('device_path', default='/dev/vdb',
               help='Device path for volume if volume support is enabled.'),
    cfg.IntOpt('num_config_servers_per_cluster', default=3,
               help='The number of config servers to create per cluster.'),
    cfg.IntOpt('num_query_routers_per_cluster', default=1,
               help='The number of query routers (mongos) to create '
                    'per cluster.'),
    cfg.IntOpt('query_routers_volume_size', default=10,
               help='Default volume_size (in GB) for query routers (mongos).'),
    cfg.IntOpt('config_servers_volume_size', default=10,
               help='Default volume_size (in GB) for config_servers.'),
    cfg.BoolOpt('cluster_support', default=True,
                help='Enable clusters to be created and managed.'),
    cfg.BoolOpt('cluster_secure', default=True,
                help='Create secure clusters. If False then the '
                     'Role-Based Access Control will be disabled.'),
    cfg.StrOpt('api_strategy',
               default='trove.common.strategies.cluster.experimental.'
               'mongodb.api.MongoDbAPIStrategy',
               help='Class that implements datastore-specific API logic.'),
    cfg.StrOpt('taskmanager_strategy',
               default='trove.common.strategies.cluster.experimental.mongodb.'
               'taskmanager.MongoDbTaskManagerStrategy',
               help='Class that implements datastore-specific task manager '
                    'logic.'),
    cfg.StrOpt('guestagent_strategy',
               default='trove.common.strategies.cluster.experimental.'
               'mongodb.guestagent.MongoDbGuestAgentStrategy',
               help='Class that implements datastore-specific Guest Agent API '
                    'logic.'),
    cfg.PortOpt('mongodb_port', default=27017,
                help='Port for mongod and mongos instances.'),
    cfg.PortOpt('configsvr_port', default=27019,
                help='Port for instances running as config servers.'),
    cfg.FloatOpt('oplog_min_retention_hours', default=0, min=0,
                 help='Hours of writes the oplog of a replica set member '
                      '(a shard or config server) keeps at least, growing '
                      'past its size when it has to '
                      '(storage.oplogMinRetentionHours): a member down for '
                      'less than that catches up by itself. 0 keeps '
                      'MongoDB\'s own behaviour, an oplog of a fixed size. '
                      'The oplog takes room on the data volume of each '
                      'member while it keeps the writes.'),
    cfg.BoolOpt('resync_stale_members', default=True,
                help='Whether a replica set member that fell behind the '
                     'oplog of every other member, and so can never catch '
                     'up (RECOVERING, too stale), empties its data '
                     'directory and syncs again from the others, the way '
                     'MongoDB documents to resync a stale member. Only '
                     'done while the set has a primary.'),
    cfg.IntOpt('resync_stale_after', default=300, min=60,
               help='Seconds a member has been found too stale before it '
                    'resyncs (resync_stale_members).'),
    cfg.ListOpt('ignore_dbs', default=['admin', 'local', 'config'],
                help='Databases to exclude when listing databases.'),
    cfg.ListOpt('ignore_users', default=['admin.os_admin', 'admin.root'],
                help='Users to exclude when listing users.'),
    cfg.IntOpt('add_members_timeout', default=300,
               help='Maximum time to wait (in seconds) for a replica set '
                    'initialization process to complete.'),
    cfg.StrOpt('root_controller',
               default='trove.extensions.mongodb.service.'
                       'MongoDBRootController',
               help='Root controller implementation for mongodb.'),
    cfg.ListOpt('guest_log_exposed_logs', default=[],
                item_type=types.String(ignore_case=True),
                help='List of Guest Logs to expose for publishing.'),
    cfg.IntOpt('default_password_length', default=36,
               help='Character length of generated passwords.'),
    cfg.StrOpt(
        'docker_image', default='mongo',
        help='Database docker image.'
    ),
    cfg.StrOpt(
        'backup_docker_image',
        sample_default='your-registry/your-repo/db-backup-mongodb',
        help='The docker image used for backup and restore. Trove will uses'
             'datastore version as the image tag, for example: '
             'your-registry/your-repo/db-backup-mongodb:8.2 is used for '
             'mongodb datastore with version 8.2'
    ),
    _backup_tool_image_opt('your-registry/your-repo/mongo'),
]
mongodb_opts = _with_cluster_watch(mongodb_opts, probe_timeout=10)

# PostgreSQL
postgresql_group = cfg.OptGroup(
    'postgresql', title='PostgreSQL options',
    help="Oslo option group for the PostgreSQL datastore.")
postgresql_opts = [
    cfg.StrOpt('database_service_uname', default='database',
               help='The name of database service user.'),
    cfg.StrOpt('database_service_uid',
               help='The UID of database service user.'),
    cfg.StrOpt('database_service_gid',
               help='The GID of database service user.'),
    cfg.BoolOpt(
        'enable_clean_wal_archives',
        default=True,
        help='Enable the periodic job to clean up WAL archive folder.'
    ),
    cfg.StrOpt(
        'docker_image', default='postgres',
        help='Database docker image.'
    ),
    cfg.StrOpt(
        'backup_docker_image',
        sample_default='your-registry/your-repo/db-backup-postgresql',
        help='The docker image used for backup and restore. Trove will uses'
             'datastore version as the image tag, for example: '
             'your-registry/your-repo/db-backup-postgresql:12 is used for'
             'postgresql datastore with version 12'
    ),
    _backup_tool_image_opt('your-registry/your-repo/postgres'),
    cfg.BoolOpt('icmp', default=False,
                help='Whether to permit ICMP.',
                deprecated_for_removal=True),
    cfg.ListOpt('tcp_ports', default=["5432"], item_type=ListOfPortsType,
                help='List of TCP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.ListOpt('udp_ports', default=[], item_type=ListOfPortsType,
                help='List of UDP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.PortOpt('postgresql_port', default=5432,
                help='The TCP port the server listens on.'),
    cfg.StrOpt('backup_strategy', default='pg_basebackup',
               help='Default strategy to perform backups.'),
    cfg.StrOpt(
        'replication_strategy',
        default='PostgresqlReplicationStreaming',
        help='Default strategy for replication.'
    ),
    cfg.StrOpt(
        'replication_namespace',
        default='trove.guestagent.strategies.replication.postgresql',
        help='Namespace to load replication strategies from.'
    ),
    cfg.StrOpt('mount_point', default='/var/lib/postgresql',
               help="Filesystem path for mounting "
               "volumes if volume support is enabled."),
    cfg.StrOpt('wal_archive_location', default='/mnt/wal_archive',
               help="Filesystem path storing WAL archive files when "
                    "WAL-shipping based backups or replication "
                    "is enabled.",
               deprecated_for_removal=True,
               deprecated_reason='Option is not used any more, will be '
                                 'removed in future release.'
               ),
    cfg.BoolOpt('root_on_create', default=False,
                help='Enable the automatic creation of the root user for the '
                'service during instance-create. The generated password for '
                'the root user is immediately returned in the response of '
                "instance-create as the 'password' field."),
    cfg.BoolOpt('volume_support', default=True,
                help='Whether to provision a Cinder volume for datadir.'),
    cfg.StrOpt('device_path', default='/dev/vdb'),
    cfg.ListOpt('ignore_users', default=['os_admin', 'postgres']),
    cfg.ListOpt('ignore_dbs', default=['os_admin', 'postgres']),
    cfg.StrOpt('root_controller',
               default='trove.extensions.common.service.DefaultRootController',
               help='Root controller implementation for postgresql.'),
    cfg.ListOpt('guest_log_exposed_logs', default=['general', 'slow_query'],
                item_type=types.String(ignore_case=True),
                help='List of Guest Logs to expose for publishing.'),
    cfg.IntOpt('guest_log_slow_query_time', default=1000, min=0,
               help="The time in milliseconds that a statement must take "
                    "in order to be logged in the 'slow_query' log. A "
                    "configuration group that sets "
                    "log_min_duration_statement has the last word."),
    cfg.BoolOpt('stat_statements', default=False,
                help='Preload pg_stat_statements in the instances made '
                     'from now on, and create its extension in their '
                     'postgres and template1 databases: every database '
                     'created afterwards has the pg_stat_statements view. '
                     'An instance restored from a backup has the '
                     'extension where the backup has it.'),
    cfg.IntOpt('guest_log_long_query_time', default=0,
               help="The time in milliseconds that a statement must take in "
                    "in order to be logged in the 'general' log.  A value of "
                    "'0' logs all statements, while '-1' turns off "
                    "statement logging.",
               deprecated_for_removal=True,
               deprecated_reason='Will be replaced by configuration group '
                                 'option: log_min_duration_statement'),
    cfg.IntOpt('default_password_length', default=36,
               help='Character length of generated passwords.')
]


# PostgreSQL clusters: a primary and its streaming standbys, with the probe,
# the ready ports and the load balancer of the shared layer. The endpoint
# sends writes to the primary (ready port 5433) and the read endpoint to
# the standbys that keep up (read port 5434). The tenant chooses the
# replication mode with the extended property replication_mode: async,
# sync (the default: a commit waits for one standby, none when no standby
# is there) or strict (a commit waits for one standby, always).
def _with_postgresql_cluster(opts):
    opts = _with_cluster_probe_and_entry(
        opts, ready_port=5433, read_port=5434, load_balancer_port=5432,
        read_load_balancer_port=5433, recovery_grace=30)
    # Root of a cluster is enabled on the primary, and replicated.
    opts = _with_cluster_strategy(
        opts, 'postgresql', 'Postgresql', min_members=3,
        # The ready port of the primary and the read port of a standby.
        tcp_ports=["5433", "5434"],
        root_controller='trove.extensions.common.service.'
                        'ClusterWriterRootController')
    postgresql_cluster = [
        cfg.IntOpt('cluster_sync_fallback_grace', default=15,
                   help='Seconds a primary in sync mode goes on without '
                        'any standby streaming from it before it lets '
                        'commits through without a standby; at least the '
                        'WAL timeout.'),
        cfg.IntOpt('cluster_failover_max_lag_bytes', default=1024 * 1024,
                   help='Bytes of WAL a standby may lack, behind what the '
                        'primary last reported, and still be made the '
                        'primary of an async cluster when the primary '
                        'fails. 0: any.'),
        cfg.IntOpt('cluster_lease_ttl', default=60, min=5,
                   help='Seconds the write lease the task manager grants a '
                        'primary without a standby lasts; the primary asks '
                        'for it again when a third of it is left, and '
                        'closes its write port cluster_fence_grace seconds '
                        'after it ran out.'),
        cfg.IntOpt('cluster_wal_timeout', default=10,
                   help='Seconds without a message after which a primary '
                        'and a standby give each other up '
                        '(wal_sender_timeout, wal_receiver_timeout).'),
        cfg.IntOpt('cluster_read_max_lag_bytes', default=16 * 1024 * 1024,
                   help='Bytes of received WAL a standby may have yet to '
                        'replay and still serve reads through the read '
                        'endpoint.'),
        cfg.StrOpt('cluster_max_slot_wal_keep_size', default='1GB',
                   help='WAL a primary keeps for a standby that is not '
                        'streaming (max_slot_wal_keep_size): a standby '
                        'that is away longer is made again from a base '
                        'backup.'),
        cfg.IntOpt('cluster_standby_rebuild_after', default=600,
                   help='Seconds a standby that answers may go without '
                        'streaming from a healthy primary before the task '
                        'manager has it rejoin (a rewind, or a base '
                        'backup).'),
    ]
    names = {opt.name for opt in postgresql_cluster}
    return [opt for opt in opts if opt.name not in names] + postgresql_cluster


postgresql_opts = _with_postgresql_cluster(postgresql_opts)

# Apache CouchDB
couchdb_group = cfg.OptGroup(
    'couchdb', title='CouchDB options',
    help="Oslo option group designed for CouchDB datastore")
couchdb_opts = [
    cfg.StrOpt('database_service_uname', default='database',
               help='The name of database service user.'),
    cfg.StrOpt('database_service_uid', default='5984',
               help='The UID of database service user.'),
    cfg.StrOpt('database_service_gid', default='5984',
               help='The GID of database service user.'),
    cfg.BoolOpt('icmp', default=False,
                help='Whether to permit ICMP.',
                deprecated_for_removal=True),
    cfg.ListOpt('tcp_ports',
                default=["5984"], item_type=ListOfPortsType,
                help='List of TCP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.ListOpt('udp_ports', default=[], item_type=ListOfPortsType,
                help='List of UDP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.StrOpt('mount_point', default='/var/lib/couchdb',
               help="Filesystem path for mounting "
               "volumes if volume support is enabled."),
    cfg.BoolOpt('volume_support', default=True,
                help='Whether to provision a Cinder volume for datadir.'),
    cfg.StrOpt('device_path', default='/dev/vdb',
               help='Device path for volume if volume support is enabled.'),
    cfg.StrOpt('backup_strategy', default='couchdbbackup',
               help='Default strategy to perform backups.'),
    cfg.StrOpt('replication_strategy', default=None,
               help='Default strategy for replication.'),
    cfg.BoolOpt('root_on_create', default=False,
                help='Enable the automatic creation of the root user for the '
                'service during instance-create. The generated password for '
                'the root user is immediately returned in the response of '
                'instance-create as the "password" field.'),
    cfg.StrOpt('root_controller',
               default='trove.extensions.common.service.DefaultRootController',
               help='Root controller implementation for couchdb.'),
    cfg.ListOpt('guest_log_exposed_logs', default=[],
                item_type=types.String(ignore_case=True),
                help='List of Guest Logs to expose for publishing.'),
    cfg.ListOpt('ignore_users', default=['os_admin', 'root'],
                help='Users to exclude when listing users.',
                deprecated_name='ignore_users',
                deprecated_group='DEFAULT'),
    cfg.ListOpt('ignore_dbs',
                default=['_users', '_replicator', '_global_changes'],
                help='Databases to exclude when listing databases.',
                deprecated_name='ignore_dbs',
                deprecated_group='DEFAULT'),
    cfg.IntOpt('default_password_length', default=36,
               help='Character length of generated passwords.'),
    cfg.StrOpt(
        'docker_image', default='couchdb',
        help='Database docker image.'
    ),
    cfg.StrOpt(
        'backup_docker_image',
        sample_default='your-registry/your-repo/db-backup-couchdb',
        help='The docker image used for backup and restore. Trove will uses'
             'datastore version as the image tag, for example: '
             'your-registry/your-repo/db-backup-couchdb:3.5 is used for '
             'couchdb datastore with version 3.5'
    ),
]

# Vertica
vertica_group = cfg.OptGroup(
    'vertica', title='Vertica options',
    help="Oslo option group designed for Vertica datastore")
vertica_opts = [
    cfg.StrOpt('database_service_uname', default='database',
               help='The name of database service user.'),
    cfg.StrOpt('database_service_uid', default='997',
               help='The UID of database service user.'),
    cfg.StrOpt('database_service_gid', default='995',
               help='The GID of database service user.'),
    cfg.BoolOpt('icmp', default=False,
                help='Whether to permit ICMP.',
                deprecated_for_removal=True),
    cfg.ListOpt('tcp_ports', item_type=ListOfPortsType,
                default=["5433"],
                help='List of TCP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.ListOpt('udp_ports', item_type=ListOfPortsType,
                default=[],
                help='List of UDP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.StrOpt('backup_strategy', default='verticabackup',
               help='Default strategy to perform backups.'),
    cfg.StrOpt('replication_strategy', default=None,
               help='Default strategy for replication.'),
    cfg.StrOpt('mount_point', default='/var/lib/vertica',
               help="Filesystem path for mounting "
               "volumes if volume support is enabled."),
    cfg.BoolOpt('volume_support', default=True,
                help='Whether to provision a Cinder volume for datadir.'),
    cfg.StrOpt('device_path', default='/dev/vdb',
               help='Device path for volume if volume support is enabled.'),
    cfg.StrOpt('backup_namespace', default=None,
               help='Namespace to load backup strategies from.',
               deprecated_for_removal=True),
    cfg.StrOpt('restore_namespace', default=None,
               help='Namespace to load restore strategies from.',
               deprecated_for_removal=True),
    cfg.IntOpt('readahead_size', default=2048,
               help='Size(MB) to be set as readahead_size for data volume'),
    # The nodes of a cluster talk on 5434 (data), 4803 (spread), 5554 (the
    # node management agent vcluster calls) and 8443 (the HTTPS service);
    # a single instance keeps them closed.
    cfg.ListOpt('cluster_tcp_ports', item_type=ListOfPortsType,
                default=["5434", "4803", "5554", "8443"],
                help='TCP ports opened between the members of a cluster as '
                     'well.'),
    cfg.ListOpt('cluster_udp_ports', item_type=ListOfPortsType,
                default=["4803", "4804", "5433"],
                help='UDP ports opened between the members of a cluster as '
                     'well (spread).'),
    cfg.BoolOpt('cluster_support', default=True,
                help='Enable clusters to be created and managed.'),
    cfg.IntOpt('cluster_member_count', default=3,
               help='Number of members in Vertica cluster.'),
    cfg.StrOpt('api_strategy',
               default='trove.common.strategies.cluster.experimental.vertica.'
                       'api.VerticaAPIStrategy',
               help='Class that implements datastore-specific API logic.'),
    cfg.StrOpt('taskmanager_strategy',
               default='trove.common.strategies.cluster.experimental.vertica.'
                       'taskmanager.VerticaTaskManagerStrategy',
               help='Class that implements datastore-specific task manager '
                    'logic.'),
    cfg.StrOpt('guestagent_strategy',
               default='trove.common.strategies.cluster.experimental.vertica.'
                       'guestagent.VerticaGuestAgentStrategy',
               help='Class that implements datastore-specific Guest Agent API '
                    'logic.'),
    cfg.StrOpt('root_controller',
               default='trove.extensions.vertica.service.'
                       'VerticaRootController',
               help='Root controller implementation for Vertica.'),
    cfg.ListOpt('guest_log_exposed_logs', default=[],
                item_type=types.String(ignore_case=True),
                help='List of Guest Logs to expose for publishing.'),
    cfg.IntOpt('min_ksafety', default=0,
               help='Minimum k-safety setting permitted for vertica clusters'),
    cfg.IntOpt('default_password_length', default=36,
               help='Character length of generated passwords.'),
    cfg.ListOpt('ignore_users', default=['dbadmin', 'root'],
                help='Users to exclude when listing users.'),
    cfg.ListOpt('ignore_dbs', default=['public', 'v_func', 'v_txtindex'],
                help='Schemas to exclude when listing databases.'),
    cfg.StrOpt(
        'docker_image', default='opentext/vertica-k8s',
        help='Database docker image.'
    ),
    cfg.StrOpt(
        'backup_docker_image',
        sample_default='your-registry/your-repo/db-backup-vertica',
        help='The docker image used for backup and restore. Trove will uses'
             'datastore version as the image tag, for example: '
             'your-registry/your-repo/db-backup-vertica:25.4.0-0-minimal '
             'is used for vertica datastore with version 25.4.0-0-minimal'
    ),
    cfg.BoolOpt(
        'eon_enabled', default=False,
        help='Whether clusters can be created in Eon Mode (the extended '
             'property storage_mode=eon). Their communal storage is a '
             'bucket of the project of the cluster on the S3 service '
             '(s3_endpoint_url or the service catalog), made with an EC2 '
             'credential the task manager creates for the user who '
             'creates the cluster, and removed with the cluster.'),
    cfg.StrOpt(
        'eon_communal_endpoint',
        help='host:port of the S3 service as the database instances reach '
             'it. The host and port of the S3 service URL if not set.'),
    cfg.BoolOpt(
        'eon_communal_https',
        help='Whether the database instances reach the S3 service over '
             'HTTPS. As the S3 service URL says if not set.'),
]
vertica_opts = _with_cluster_watch(vertica_opts, probe_timeout=20)

# DB2
db2_group = cfg.OptGroup(
    'db2', title='DB2 options',
    help="Oslo option group designed for DB2 datastore")
db2_opts = [
    cfg.StrOpt('database_service_uname', default='database',
               help='The name of database service user.'),
    cfg.StrOpt('database_service_uid', default='1000',
               help='The UID of database service user.'),
    cfg.StrOpt('database_service_gid', default='1000',
               help='The GID of database service user.'),
    cfg.BoolOpt('icmp', default=False,
                help='Whether to permit ICMP.',
                deprecated_for_removal=True),
    cfg.ListOpt('tcp_ports',
                default=["50000"], item_type=ListOfPortsType,
                help='List of TCP ports and/or port ranges to open '
                'in the security group (only applicable '
                'if trove_security_groups_support is True).'),
    cfg.ListOpt('udp_ports', default=[], item_type=ListOfPortsType,
                help='List of UDP ports and/or port ranges to open '
                'in the security group (only applicable '
                'if trove_security_groups_support is True).'),
    cfg.StrOpt('mount_point', default="/var/lib/db2",
               help="Filesystem path for mounting "
               "volumes if volume support is enabled."),
    cfg.BoolOpt('volume_support', default=True,
                help='Whether to provision a Cinder volume for datadir.'),
    cfg.StrOpt('device_path', default='/dev/vdb',
               help='Device path for volume if volume support is enabled.'),
    cfg.StrOpt('backup_strategy', default='db2backup',
               help='Default strategy to perform backups.'),
    cfg.StrOpt('replication_strategy', default=None,
               help='Default strategy for replication.'),
    cfg.BoolOpt('root_on_create', default=False,
                help='Enable the automatic creation of the root user for the '
                'service during instance-create. The generated password for '
                'the root user is immediately returned in the response of '
                "instance-create as the 'password' field."),
    cfg.ListOpt('ignore_users', default=['db2inst1', 'db2fenc1', 'db2root'],
                help='Users to exclude when listing users.'),
    cfg.ListOpt('ignore_dbs', default=[],
                help='Databases to exclude when listing databases.'),
    cfg.StrOpt('root_controller',
               default='trove.extensions.common.service.DefaultRootController',
               help='Root controller implementation for db2.'),
    cfg.ListOpt('guest_log_exposed_logs', default=[],
                item_type=types.String(ignore_case=True),
                help='List of Guest Logs to expose for publishing.'),
    cfg.IntOpt('default_password_length', default=36,
               help='Character length of generated passwords.'),
    cfg.StrOpt(
        'docker_image', default='icr.io/db2_community/db2',
        help='Database docker image.'
    ),
    cfg.StrOpt(
        'backup_docker_image',
        sample_default='your-registry/your-repo/db-backup-db2',
        help='The docker image used for backup and restore. Trove will uses'
             'datastore version as the image tag, for example: '
             'your-registry/your-repo/db-backup-db2:12.1.5.0 is used for '
             'db2 datastore with version 12.1.5.0'
    ),
]

# MariaDB
mariadb_group = cfg.OptGroup(
    'mariadb', title='MariaDB options',
    help="Oslo option group designed for MariaDB datastore")
mariadb_opts = [
    cfg.StrOpt('database_service_uname', default='database',
               help='The name of database service user.'),
    cfg.StrOpt('database_service_uid',
               help='The UID of database service user.'),
    cfg.StrOpt('database_service_gid',
               help='The GID of database service user.'),
    cfg.BoolOpt('icmp', default=False,
                help='Whether to permit ICMP.',
                deprecated_for_removal=True),
    cfg.ListOpt('tcp_ports', default=["3306", "4444", "4567", "4568"],
                item_type=ListOfPortsType,
                help='List of TCP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.ListOpt('udp_ports', default=[], item_type=ListOfPortsType,
                help='List of UDP ports and/or port ranges to open '
                     'in the security group (only applicable '
                     'if trove_security_groups_support is True).'),
    cfg.StrOpt('backup_strategy', default='mariabackup',
               help='Default strategy to perform backups.',
               deprecated_name='backup_strategy',
               deprecated_group='DEFAULT'),
    cfg.StrOpt('replication_strategy', default='MariaDBGTIDReplication',
               help='Default strategy for replication.'),
    cfg.StrOpt('replication_namespace',
               default='trove.guestagent.strategies.replication.mariadb_gtid',
               help='Namespace to load replication strategies from.'),
    cfg.StrOpt('mount_point', default='/var/lib/mysql',
               help="Filesystem path for mounting "
                    "volumes if volume support is enabled."),
    cfg.BoolOpt('root_on_create', default=False,
                help='Enable the automatic creation of the root user for the '
                'service during instance-create. The generated password for '
                'the root user is immediately returned in the response of '
                "instance-create as the 'password' field."),
    cfg.IntOpt('usage_timeout', default=400,
               help='Maximum time (in seconds) to wait for a Guest to become '
                    'active.'),
    cfg.BoolOpt('volume_support', default=True,
                help='Whether to provision a Cinder volume for datadir.'),
    cfg.StrOpt('device_path', default='/dev/vdb',
               help='Device path for volume if volume support is enabled.'),
    cfg.StrOpt('root_controller',
               default='trove.extensions.common.service.DefaultRootController',
               help='Root controller implementation for mysql.'),
    # clusterrepuser is the account Galera cluster members are given by the
    # task manager; their health check logs in with it.
    # healthcheck: the account the MariaDB image makes for its
    # healthcheck.sh, which the container's health check runs. Without it
    # the container is unhealthy and the instance is shown as crashed.
    cfg.ListOpt('ignore_users',
                default=['os_admin', 'root', 'clusterrepuser',
                         'healthcheck'],
                help='Users to exclude when listing users.',
                deprecated_name='ignore_users',
                deprecated_group='DEFAULT'),
    cfg.ListOpt('ignore_dbs',
                default=['mysql', 'information_schema', 'performance_schema',
                         'sys'],
                help='Databases to exclude when listing databases.',
                deprecated_name='ignore_dbs',
                deprecated_group='DEFAULT'),
    cfg.ListOpt('guest_log_exposed_logs', default=['general', 'slow_query'],
                item_type=types.String(ignore_case=True),
                help='List of Guest Logs to expose for publishing.'),
    cfg.IntOpt('guest_log_long_query_time', default=1000,
               help='The time in milliseconds that a statement must take in '
                    'in order to be logged in the slow_query log.',
               deprecated_for_removal=True,
               deprecated_reason='Will be replaced by a configuration group '
               'option: long_query_time'),
    cfg.BoolOpt('cluster_support', default=True,
                help='Enable clusters to be created and managed.'),
    cfg.IntOpt('min_cluster_member_count', default=3,
               help='Minimum number of members in MariaDB cluster.'),
    cfg.StrOpt('api_strategy',
               default='trove.common.strategies.cluster.experimental.'
               'galera_common.api.GaleraCommonAPIStrategy',
               help='Class that implements datastore-specific API logic.'),
    cfg.StrOpt('taskmanager_strategy',
               default='trove.common.strategies.cluster.experimental.'
               'galera_common.taskmanager.GaleraCommonTaskManagerStrategy',
               help='Class that implements datastore-specific task manager '
                    'logic.'),
    cfg.StrOpt('guestagent_strategy',
               default='trove.common.strategies.cluster.experimental.'
               'galera_common.guestagent.GaleraCommonGuestAgentStrategy',
               help='Class that implements datastore-specific Guest Agent API '
                    'logic.'),
    cfg.IntOpt('default_password_length',
               default='${mysql.default_password_length}',
               help='Character length of generated passwords.'),
    cfg.StrOpt(
        'docker_image', default='mariadb',
        help='Database docker image.'
    ),
    cfg.StrOpt(
        'backup_docker_image',
        sample_default='your-registry/your-repo/db-backup-mariadb',
        help='The docker image used for backup and restore. Trove will uses'
             'datastore version as the image tag, for example: '
             'your-registry/your-repo/db-backup-mariadb:10.3 is used for '
             'mariadb datastore with version 10.3'
    ),
    _backup_tool_image_opt('your-registry/your-repo/mariadb'),
    cfg.BoolOpt(
        'docker_privileged', default=False,
        help='Whether the database server runs in a privileged container. '
             'Docker\'s default seccomp profile refuses io_uring, so an '
             'unprivileged server falls back to libaio (Linux native '
             'AIO). Enable this only when a MariaDB version needs '
             'io_uring: a privileged container gives the server every '
             'device of the guest and none of the seccomp, AppArmor and '
             'capability limits of Docker.'
    ),
]

# RPC version groups
upgrade_levels = cfg.OptGroup(
    'upgrade_levels',
    title='RPC upgrade levels group for handling versions',
    help='Contains the support version caps (Openstack Release) for '
    'each RPC API')

rpcapi_cap_opts = [
    cfg.StrOpt(
        'taskmanager', default='latest',
        help='Set a version cap for messages sent to taskmanager services'),
    cfg.StrOpt(
        'guestagent', default='latest',
        help='Set a version cap for messages sent to guestagent services'),
    cfg.StrOpt(
        'conductor', default='latest',
        help='Set Openstack Release compatibility for conductor services'),
]

network_group = cfg.OptGroup(
    'network',
    title='Networking options',
    help="Options related to the trove instance networking."
)
network_opts = [
    cfg.StrOpt(
        'public_network_id',
        default=None,
        help='ID of the Neutron public network to create floating IP for the '
             'public trove instance. If not given, Trove will try to query '
             'all the public networks and use the first one in the list.'
    ),
    cfg.BoolOpt(
        'enable_access_check', default=True,
        help='Check if the user provided network is associated with router. '
             'This is needed for the instance initialization. The check is '
             'also necessary when creating public facing instance. A scenario '
             'to set this option False is when using Neutron provider '
             'network.'
    ),
    cfg.BoolOpt(
        'network_isolation', default=True,
        help='whether to plug user defined port to database container.'
             'This would be useful to isolate user traffic from management'
             'traffic and to avoid network address conflicts.'
    )
]

service_credentials_group = cfg.OptGroup(
    'service_credentials',
    help="Options related to Trove service credentials."
)
service_credentials_opts = [
    cfg.URIOpt('auth_url', default='https://0.0.0.0/identity/v3',
               deprecated_name='trove_auth_url',
               deprecated_group='DEFAULT',
               deprecated_for_removal=True,
               deprecated_reason='Guest agent no longer requires service '
                                 'credentials in trove-guestagent.conf. Note '
                                 'that credentials are still required in '
                                 'trove.conf. Will be deprecated in 2026.2',
               help='Keystone authentication URL.'),
    cfg.StrOpt('username', default='',
               help="Trove service user name.",
               deprecated_name='nova_proxy_admin_user',
               deprecated_group='DEFAULT',
               deprecated_for_removal=True,
               deprecated_reason='Guest agent no longer requires service '
                                 'credentials in trove-guestagent.conf. Note '
                                 'that credentials are still required in '
                                 'trove.conf. Will be deprecated in 2026.2'),
    cfg.StrOpt('password', default='', secret=True,
               help="Trove service user password.",
               deprecated_name='nova_proxy_admin_pass',
               deprecated_group='DEFAULT',
               deprecated_for_removal=True,
               deprecated_reason='Guest agent no longer requires service '
                                 'credentials in trove-guestagent.conf. Note '
                                 'that credentials are still required in '
                                 'trove.conf. Will be deprecated in 2026.2'),
    cfg.StrOpt('project_id', default='',
               deprecated_name='nova_proxy_admin_tenant_id',
               deprecated_group='DEFAULT',
               help="Trove service project ID.",
               deprecated_for_removal=True,
               deprecated_reason='Guest agent no longer requires service '
                                 'credentials in trove-guestagent.conf. Note '
                                 'that credentials are still required in '
                                 'trove.conf. Will be deprecated in 2026.2'),
    cfg.StrOpt('project_name', default='',
               deprecated_name='nova_proxy_admin_tenant_name',
               deprecated_group='DEFAULT',
               help="Trove service project name.",
               deprecated_for_removal=True,
               deprecated_reason='Guest agent no longer requires service '
                                 'credentials in trove-guestagent.conf. Note '
                                 'that credentials are still required in '
                                 'trove.conf. Will be deprecated in 2026.2'),
    cfg.StrOpt('user_domain_name', default='Default',
               deprecated_name='nova_proxy_admin_user_domain_name',
               deprecated_group='DEFAULT',
               help="Keystone domain name of the Trove service user.",
               deprecated_for_removal=True,
               deprecated_reason='Guest agent no longer requires service '
                                 'credentials in trove-guestagent.conf. Note '
                                 'that credentials are still required in '
                                 'trove.conf. Will be deprecated in 2026.2'),
    cfg.StrOpt('project_domain_name', default='Default',
               deprecated_name='nova_proxy_admin_project_domain_name',
               deprecated_group='DEFAULT',
               help="Keystone domain name of the Trove service project.",
               deprecated_for_removal=True,
               deprecated_reason='Guest agent no longer requires service '
                                 'credentials in trove-guestagent.conf. Note '
                                 'that credentials are still required in '
                                 'trove.conf. Will be deprecated in 2026.2'),
    cfg.StrOpt('region_name', default='RegionOne',
               deprecated_name='os_region_name',
               deprecated_group='DEFAULT',
               help="Keystone region name of the Trove service project.",
               deprecated_for_removal=True,
               deprecated_reason='Guest agent no longer requires service '
                                 'credentials in trove-guestagent.conf. Note '
                                 'that credentials are still required in '
                                 'trove.conf. Will be deprecated in 2026.2'),
]

guest_agent_group = cfg.OptGroup(
    'guest_agent', title='Guest Agent options',
    help="Config options used by guest agent.")
guest_agent_opts = [
    cfg.StrOpt(
        'container_registry',
        help='URL to the registry. E.g. https://index.docker.io/v1/'
    ),
    cfg.StrOpt(
        'container_registry_username',
        help='The registry username.'
    ),
    cfg.StrOpt(
        'container_registry_password',
        help='The plaintext registry password.',
        secret=True,
    ),
]

CONF = cfg.CONF

CONF.register_opts(path_opts)
CONF.register_opts(versions_opts)
CONF.register_opts(common_opts)
CONF.register_group(mysql_group)
CONF.register_group(percona_group)
CONF.register_group(pxc_group)
CONF.register_group(redis_group)
CONF.register_group(keydb_group)
CONF.register_group(valkey_group)
CONF.register_group(cassandra_group)
CONF.register_group(couchbase_group)
CONF.register_group(mongodb_group)
CONF.register_group(postgresql_group)
CONF.register_group(couchdb_group)
CONF.register_group(vertica_group)
CONF.register_group(db2_group)
CONF.register_group(mariadb_group)
CONF.register_group(network_group)
CONF.register_group(service_credentials_group)
CONF.register_group(guest_agent_group)
CONF.register_group(coordination.coordination_group)

CONF.register_opts(coordination.coordination_opts,
                   coordination.coordination_group)
CONF.register_opts(mysql_opts, mysql_group)
CONF.register_opts(percona_opts, percona_group)
CONF.register_opts(pxc_opts, pxc_group)
CONF.register_opts(redis_opts, redis_group)
CONF.register_opts(keydb_opts, keydb_group)
CONF.register_opts(valkey_opts, valkey_group)
CONF.register_opts(cassandra_opts, cassandra_group)
CONF.register_opts(couchbase_opts, couchbase_group)
CONF.register_opts(mongodb_opts, mongodb_group)
CONF.register_opts(postgresql_opts, postgresql_group)
CONF.register_opts(couchdb_opts, couchdb_group)
CONF.register_opts(vertica_opts, vertica_group)
CONF.register_opts(db2_opts, db2_group)
mariadb_opts = _with_galera_cluster(mariadb_opts)
CONF.register_opts(mariadb_opts, mariadb_group)
CONF.register_opts(network_opts, network_group)
CONF.register_opts(service_credentials_opts, service_credentials_group)
CONF.register_opts(guest_agent_opts, guest_agent_group)

CONF.register_opts(rpcapi_cap_opts, upgrade_levels)
db_options.set_defaults(CONF, connection='sqlite://')

profiler.set_defaults(CONF)
logging.register_options(CONF)


def list_opts():
    keystone_middleware_opts = auth_token.list_opts()
    keystone_loading_opts = [(
        'keystone_authtoken', loading.get_auth_plugin_conf_options('password')
    )]

    trove_opts = [
        (None, path_opts + versions_opts + common_opts),
        (mysql_group, mysql_opts),
        (postgresql_group, postgresql_opts),
        (mariadb_group, mariadb_opts),
        (network_group, network_opts),
        (service_credentials_group, service_credentials_opts),
        (guest_agent_group, guest_agent_opts),
        (cache.PORTS_CACHE_GROUP, cache.PORTS_CACHE_OPTS)
    ]

    return keystone_middleware_opts + keystone_loading_opts + trove_opts


def custom_parser(parsername, parser):
    CONF.register_cli_opt(cfg.SubCommandOpt(parsername, handler=parser))


def parse_args(argv, default_config_files=None):
    cfg.CONF(args=argv[1:],
             project='trove',
             version=version.cached_version_string(),
             default_config_files=default_config_files)


def get_ignored_dbs(datastore_manager=None):
    try:
        return get_configuration_property(
            'ignore_dbs', datastore_manager=datastore_manager)
    except NoSuchOptError:
        return []


def get_ignored_users(datastore_manager=None):
    try:
        return get_configuration_property(
            'ignore_users', datastore_manager=datastore_manager)
    except NoSuchOptError:
        return []


def get_configuration_property(property_name, datastore_manager=None):
    """
    Get a configuration property.
    Try to get it from the datastore-specific section first.
    If it is not available, retrieve it from the DEFAULT section.
    """

    # Fake-integration tests do not define 'CONF.datastore_manager'.
    # *MySQL* options will
    # be loaded. This should never occur in a production environment.
    datastore_manager = datastore_manager or CONF.datastore_manager
    if not datastore_manager:
        datastore_manager = 'mysql'
        LOG.warning("Manager name ('datastore_manager') not defined, "
                    "using '%s' options instead.", datastore_manager)

    try:
        return CONF.get(datastore_manager).get(property_name)
    except NoSuchOptError:
        return CONF.get(property_name)


def set_api_config_defaults():
    """This method updates all configuration default values."""

    cors.set_defaults(
        allow_headers=['X-Auth-Token',
                       'X-Identity-Status',
                       'X-Roles',
                       'X-Service-Catalog',
                       'X-User-Id',
                       'X-Tenant-Id',
                       'X-OpenStack-Request-ID'],
        expose_headers=['X-Auth-Token',
                        'X-Subject-Token',
                        'X-Service-Token',
                        'X-OpenStack-Request-ID'],
        allow_methods=['GET',
                       'PUT',
                       'POST',
                       'DELETE',
                       'PATCH']
    )
