# Copyright 2021 Catalyst Cloud Ltd.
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

BACKUP_TYPE_FULL = 'full'
BACKUP_TYPE_INC = 'incremental'
ETH1_CONFIG_PATH = "/etc/trove/eth1.json"
# Written by the guest agent once the user-defined port is as it stays;
# trove-image-loader.path starts the image loader then.
USER_PORT_SETTLED_PATH = "/run/trove/user-port-settled"
DOCKER_NETWORK_NAME = "database-network"
DOCKER_HOST_NIC_MODE = "docker-hostnic"
# Docker's per-endpoint interface sysctls ("net.X.Y.IFNAME.Z=value", comma
# separated), applied before the interface is brought up.
DOCKER_ENDPOINT_SYSCTLS = "com.docker.network.endpoint.sysctls"
DOCKER_BRIDGE_MODE = "bridge"
MYSQL_HOST_SOCKET_PATH = "/var/lib/mysqld"
POSTGRESQL_HOST_SOCKET_PATH = "/var/lib/postgresql-socket"

VALID_LOCALITIES = (
    'affinity', 'soft-affinity', 'anti-affinity', 'soft-anti-affinity')

REGISTRY_EXT_DEFAULTS = {
    'mysql':
        'trove.guestagent.datastore.mysql.manager.Manager',
    'mariadb':
        'trove.guestagent.datastore.mariadb.manager.Manager',
    'percona':
        'trove.guestagent.datastore.percona.manager.Manager',
    'pxc':
        'trove.guestagent.datastore.pxc.manager.Manager',
    'postgresql':
        'trove.guestagent.datastore.postgres.manager.PostgresManager',
    'keydb':
        'trove.guestagent.datastore.keydb.manager.Manager',
    'valkey':
        'trove.guestagent.datastore.valkey.manager.Manager',
    'redis':
        'trove.guestagent.datastore.redis.manager.Manager',
    'mongodb':
        'trove.guestagent.datastore.mongodb.manager.Manager',
    'cassandra':
        'trove.guestagent.datastore.cassandra.manager.Manager',
    'couchdb':
        'trove.guestagent.datastore.couchdb.manager.Manager',
    'couchbase':
        'trove.guestagent.datastore.couchbase.manager.Manager',
    'vertica':
        'trove.guestagent.datastore.vertica.manager.Manager',
    'db2':
        'trove.guestagent.datastore.db2.manager.Manager',
}

# Nova refuses server tags longer than this (nova.objects.tag.MAX_TAG_LENGTH).
NOVA_MAX_TAG_LENGTH = 60
