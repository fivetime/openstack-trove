=================================
Freezing an instance or a cluster
=================================

An administrator can freeze an instance or a cluster, for instance when
its owner's subscription ran out, and unfreeze it once it is renewed.
While it is frozen its owner can neither reach nor change it; it keeps
running, replicating and being looked after, and nothing of it is lost.

The API
-------

The management API's actions of an instance and of a cluster, for
administrators only::

    POST /v1.0/{project_id}/mgmt/instances/{instance_id}/action
    POST /v1.0/{project_id}/mgmt/clusters/{cluster_id}/action

    {"freeze": {"reason": "expired"}}
    {"unfreeze": {}}

Both answer 202 and are carried out by the task manager. ``reason`` is
free text of 255 characters at most, shown with the instance.

What is frozen is a group:

* a cluster with all its members. A member cannot be frozen by itself
  (400): its cluster is;
* an instance with its replicas, whichever of them is named.

Asking again is safe. Freezing what is frozen and unfreezing what is not
do nothing and are told as done. A freeze or an unfreeze that failed is
carried on where it stopped when it is asked again, and by the task
manager itself after ``freeze_retry_after`` seconds.

A freeze is refused with 409 and nothing is changed when

* a task is under way on the cluster or on one of the instances (a
  build, a resize, a grow or a shrink, an upgrade): ask again once it
  ended. A backup under way does not prevent it;
* a port of one of the instances has port security off: security groups
  do not apply to it.

What a freeze does
------------------

* The ports of the members on the user's network carry one security
  group, made for the group in the project of the service and named
  ``<freeze_security_group_name_prefix>-<id of the cluster or of the
  replication source>``. It lets in what comes from the ports that carry
  it, IPv4 and IPv6, and nothing else: the members talk to each other as
  before, and nothing from outside the group reaches the databases.
  Connections under way from outside stop with the next packet. The
  management ports are not touched: heartbeats, repairs and the
  administrator's backups go on.
* The security groups are changed in two passes so that the members can
  talk to each other at every moment. Freezing adds the group's security
  group to every port, then takes the others off; unfreezing gives every
  port its former security groups back, then takes the group's off and
  deletes it.
* The API refuses the owner, with 409 and ``Instance <id> is frozen.``
  or ``Cluster <id> is frozen.``, everything that changes the instance or
  the cluster: its actions (restart, resize, promote, eject, grow,
  shrink, upgrade), its updates (name, configuration group, access,
  detaching a replica), its users, databases and root, its logs and
  modules, a backup of it, a replica of it, a new instance from one of
  its backups, and a change of a configuration group attached to it.
  Showing, listing and deleting stay, and an administrator is refused
  nothing.
* The instance is shown with ``frozen``, ``frozen_at`` and
  ``frozen_reason``, and the status ``FROZEN`` unless a task is under way
  on it or failed. A cluster shows the same three, and its members
  ``FROZEN``. The owner is refused from the moment the freeze is asked
  until the unfreeze ended.
* A lost member of a frozen cluster is not replaced, since a replacement
  makes ports: ``trove.cluster.repair.error`` says so once, and the
  member is replaced once the cluster is unfrozen. Repairs in place go
  on: a server shut off is started, a cluster whose members all went down
  is formed again, an instance whose server is gone gets a new one on its
  ports and its volume.
* An instance that joins a frozen group, a replica or a member an
  administrator adds, is frozen with it from its first moment.
* A frozen instance or cluster can be deleted without being unfrozen.
  With the last instance of the group go the freeze and its security
  group.

The port of an instance on the user's network belongs to the user, who
can change its security groups. Every ``freeze_reconcile_interval``
seconds the task manager looks at the frozen ports and puts right those
that were changed, port security included.

Notifications
-------------

``dbaas.instance_freeze.start``, ``.end`` and ``.error``, and the same
of ``dbaas.instance_unfreeze``, ``dbaas.cluster_freeze`` and
``dbaas.cluster_unfreeze``. Their payload has ``instance_id`` (the
instance named) or ``cluster_id``, ``instance_ids`` (every instance of
the group), ``reason`` and ``tenant_id`` (the owner's, not the
administrator's); ``.error`` adds ``message`` and ``exception``, and a
fault on each instance says the same. After ``.error`` the group stays
frozen for its owner: ask again.

Configuration
-------------

``freeze_security_group_name_prefix`` (``trove-frozen``)
  Prefix of the name of a frozen group's security group.
``freeze_reconcile_interval`` (300)
  Seconds between two looks of a task manager at the frozen instances
  and clusters. 0 turns them off.
``freeze_retry_after`` (120)
  Seconds a freeze or an unfreeze may stay unfinished before a look
  carries it on.
